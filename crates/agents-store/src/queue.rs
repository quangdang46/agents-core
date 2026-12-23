//! The `MessageQueueStore` trait `agents-core` programs against.
//!
//! Implemented by [`crate::SqliteStore`] by delegating to the kernel
//! `SqliteAgentMessageQueueStore`. One ordered queue per recipient
//! (`recipient_id` is the agent id), max 100 messages, duplicate detection
//! by fingerprint, `insertBeforeId` sequence shifting — all semantics live
//! in the kernel crate; this trait is the seam `agents-core` depends on.

use crate::error::StoreError;
use crate::queue_store::{
    EnqueueStoreInput, EnqueueStoreResult, PersistedQueuedMessage, PromoteStoreResult,
    QueuedMessageUrgency, WithdrawStoreResult,
};
use crate::SqliteStore;

/// Durable per-recipient message queue (the "queue track" in
/// `docs/agent-lifecycle.md`).
pub trait MessageQueueStore {
    /// All queued messages for a recipient, in `seq` order.
    fn list_by_recipient(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, StoreError>;

    /// Every queued message, ordered by recipient then `seq`.
    ///
    /// Deprecated: unbounded all-recipients materialization
    /// with no production caller. Stream via
    /// `list_recipients` + [`Self::list_by_recipient`] (one
    /// recipient at a time) instead. Removal (or a cfg gate)
    /// is an owner decision; the helper stays available,
    /// warning only.
    #[deprecated(
        note = "unbounded all-queues load with no production caller; stream list_recipients + list_by_recipient instead"
    )]
    fn list_all(&self) -> Result<Vec<PersistedQueuedMessage>, StoreError>;

    /// Admit a message: `Inserted`, `Duplicate` (same id + fingerprint),
    /// `Conflict` (same id, different fingerprint), or `Full { limit }`.
    fn enqueue(&self, input: EnqueueStoreInput) -> Result<EnqueueStoreResult, StoreError>;

    /// Move messages to `dispatching`, stamping `attempted_at`. Returns the
    /// messages that actually transitioned, in `seq` order.
    fn mark_dispatching(
        &self,
        recipient_id: &str,
        ids: &[String],
        attempted_at: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, StoreError>;

    /// Move `dispatching` messages back to `queued` (failed dispatch).
    fn revert_dispatching(&self, recipient_id: &str, ids: &[String]) -> Result<(), StoreError>;

    /// Steer/interrupt: unhold and set urgency on the target message and
    /// everything ahead of it.
    fn promote(
        &self,
        recipient_id: &str,
        target_id: &str,
        urgency: QueuedMessageUrgency,
    ) -> Result<PromoteStoreResult, StoreError>;

    /// Withdraw one queued message (edit/cancel from the queue track).
    fn withdraw(&self, recipient_id: &str, id: &str) -> Result<WithdrawStoreResult, StoreError>;

    /// Delete messages by id.
    fn remove(&self, recipient_id: &str, ids: &[String]) -> Result<(), StoreError>;

    /// Delete the recipient's whole queue, returning the removed messages.
    fn clear_recipient(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, StoreError>;

    /// Hold the queue (Stop): messages stay, urgency is cleared.
    fn mark_held(&self, recipient_id: &str) -> Result<Vec<PersistedQueuedMessage>, StoreError>;

    /// Reopen a held queue.
    fn clear_held(&self, recipient_id: &str) -> Result<(), StoreError>;

    /// Clear urgency on the given messages.
    fn clear_urgency(&self, recipient_id: &str, ids: &[String]) -> Result<(), StoreError>;
}

impl MessageQueueStore for SqliteStore {
    fn list_by_recipient(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, StoreError> {
        Ok(self.queue_store().list_by_recipient(recipient_id)?)
    }

    #[allow(deprecated)] // delegates to the deprecated concrete list_all
    fn list_all(&self) -> Result<Vec<PersistedQueuedMessage>, StoreError> {
        Ok(self.queue_store().list_all()?)
    }

    fn enqueue(&self, input: EnqueueStoreInput) -> Result<EnqueueStoreResult, StoreError> {
        Ok(self.queue_store().enqueue(input)?)
    }

    fn mark_dispatching(
        &self,
        recipient_id: &str,
        ids: &[String],
        attempted_at: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, StoreError> {
        Ok(self
            .queue_store()
            .mark_dispatching(recipient_id, ids, attempted_at)?)
    }

    fn revert_dispatching(&self, recipient_id: &str, ids: &[String]) -> Result<(), StoreError> {
        Ok(self.queue_store().revert_dispatching(recipient_id, ids)?)
    }

    fn promote(
        &self,
        recipient_id: &str,
        target_id: &str,
        urgency: QueuedMessageUrgency,
    ) -> Result<PromoteStoreResult, StoreError> {
        Ok(self
            .queue_store()
            .promote(recipient_id, target_id, urgency)?)
    }

    fn withdraw(&self, recipient_id: &str, id: &str) -> Result<WithdrawStoreResult, StoreError> {
        Ok(self.queue_store().withdraw(recipient_id, id)?)
    }

    fn remove(&self, recipient_id: &str, ids: &[String]) -> Result<(), StoreError> {
        Ok(self.queue_store().remove(recipient_id, ids)?)
    }

    fn clear_recipient(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, StoreError> {
        Ok(self.queue_store().clear_recipient(recipient_id)?)
    }

    fn mark_held(&self, recipient_id: &str) -> Result<Vec<PersistedQueuedMessage>, StoreError> {
        Ok(self.queue_store().mark_held(recipient_id)?)
    }

    fn clear_held(&self, recipient_id: &str) -> Result<(), StoreError> {
        Ok(self.queue_store().clear_held(recipient_id)?)
    }

    fn clear_urgency(&self, recipient_id: &str, ids: &[String]) -> Result<(), StoreError> {
        Ok(self.queue_store().clear_urgency(recipient_id, ids)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue_store::QueuedMessageState;
    use serde_json::json;

    fn input(id: &str, recipient: &str, text: &str) -> EnqueueStoreInput {
        EnqueueStoreInput {
            id: id.into(),
            recipient_id: recipient.into(),
            enqueued_at: "2026-12-11T10:00:00.000Z".into(),
            text: text.into(),
            attachments: json!([]),
            source: None,
            session_mode: None,
            provider_switch: None,
            unarchive: false,
            clear_pending_permissions: false,
            urgency: None,
            held: false,
            fingerprint: Some(format!("fp-{id}")),
            insert_before_id: None,
        }
    }

    #[test]
    fn enqueue_dequeue_ordering() {
        let store = SqliteStore::open_in_memory().unwrap();
        for (id, text) in [("m1", "one"), ("m2", "two"), ("m3", "three")] {
            match store.enqueue(input(id, "agent-1", text)).unwrap() {
                EnqueueStoreResult::Inserted(m) => assert_eq!(m.text, text),
                other => panic!("expected Inserted, got {other:?}"),
            }
        }
        let items = store.list_by_recipient("agent-1").unwrap();
        assert_eq!(
            items.iter().map(|m| m.seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            items.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["m1", "m2", "m3"]
        );

        // Dispatch takes the front in order; withdrawing the middle keeps order.
        let dispatched = store
            .mark_dispatching("agent-1", &["m1".to_string()], "2026-12-11T10:01:00.000Z")
            .unwrap();
        assert_eq!(dispatched.len(), 1);
        assert_eq!(dispatched[0].id, "m1");
        match store.withdraw("agent-1", "m2").unwrap() {
            WithdrawStoreResult::Withdrawn(m) => assert_eq!(m.id, "m2"),
            other => panic!("expected Withdrawn, got {other:?}"),
        }
        let items = store.list_by_recipient("agent-1").unwrap();
        assert_eq!(
            items.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["m1", "m3"]
        );
        // Failed dispatch returns the batch to the queue.
        store
            .revert_dispatching("agent-1", &["m1".to_string()])
            .unwrap();
        let items = store.list_by_recipient("agent-1").unwrap();
        assert!(items.iter().all(|m| m.state == QueuedMessageState::Queued));
    }

    #[test]
    fn replace_recipient_is_atomic_on_conflict() {
        let store = SqliteStore::open_in_memory().unwrap();
        store.enqueue(input("old", "a", "keep me")).unwrap();
        let mut conflicting = input("m1", "a", "changed");
        conflicting.fingerprint = Some("fp-other".into());
        let result = store
            .queue_store()
            .replace_recipient("a", &[input("m1", "a", "one"), conflicting])
            .unwrap();
        assert!(matches!(result, Some(EnqueueStoreResult::Conflict)));
        let items = store.list_by_recipient("a").unwrap();
        assert_eq!(
            items.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["old"],
            "failed replace must leave the old queue intact"
        );
        // Successful replace swaps the whole set.
        let result = store
            .queue_store()
            .replace_recipient("a", &[input("n1", "a", "new")])
            .unwrap();
        assert!(result.is_none());
        let items = store.list_by_recipient("a").unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, "n1");
    }

    #[test]
    fn enqueue_duplicate_and_insert_before() {
        let store = SqliteStore::open_in_memory().unwrap();
        store.enqueue(input("m1", "a", "one")).unwrap();
        store.enqueue(input("m2", "a", "two")).unwrap();
        // Same id + fingerprint: duplicate, acknowledged again.
        match store.enqueue(input("m1", "a", "one")).unwrap() {
            EnqueueStoreResult::Duplicate(m) => assert_eq!(m.seq, 1),
            other => panic!("expected Duplicate, got {other:?}"),
        }
        // Same id, different fingerprint: conflict.
        let mut conflict = input("m1", "a", "one");
        conflict.fingerprint = Some("other".into());
        assert!(matches!(
            store.enqueue(conflict).unwrap(),
            EnqueueStoreResult::Conflict
        ));
        // Insert before m2: m3 takes seq 2, m2 shifts to 3.
        let mut before = input("m3", "a", "inserted");
        before.insert_before_id = Some("m2".into());
        match store.enqueue(before).unwrap() {
            EnqueueStoreResult::Inserted(m) => assert_eq!(m.seq, 2),
            other => panic!("expected Inserted, got {other:?}"),
        }
        let items = store.list_by_recipient("a").unwrap();
        assert_eq!(
            items.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["m1", "m3", "m2"]
        );
    }

    #[test]
    fn queue_seq_counter_at_max_fails_closed_without_wrapping() {
        let store = SqliteStore::open_in_memory().unwrap();
        store.enqueue(input("m1", "a", "one")).unwrap();
        store
            .queue_store()
            .connection()
            .execute(
                "UPDATE agent_message_queue_recipients SET next_seq = ?1 WHERE recipient_id = 'a'",
                rusqlite::params![i64::MAX],
            )
            .unwrap();
        let err = store.enqueue(input("m2", "a", "two")).unwrap_err();
        assert!(err.to_string().contains("exhausted"), "{err}");
        assert_eq!(store.list_by_recipient("a").unwrap().len(), 1);
    }

    #[test]
    fn enqueue_caps_at_100() {
        let store = SqliteStore::open_in_memory().unwrap();
        for i in 0..100 {
            let r = store.enqueue(input(&format!("m{i}"), "a", "x")).unwrap();
            assert!(matches!(r, EnqueueStoreResult::Inserted(_)), "i={i}: {r:?}");
        }
        match store.enqueue(input("m100", "a", "x")).unwrap() {
            EnqueueStoreResult::Full { limit } => assert_eq!(limit, 100),
            other => panic!("expected Full, got {other:?}"),
        }
    }

    #[test]
    fn hold_and_promote() {
        let store = SqliteStore::open_in_memory().unwrap();
        store.enqueue(input("m1", "a", "one")).unwrap();
        store.enqueue(input("m2", "a", "two")).unwrap();
        let held = store.mark_held("a").unwrap();
        assert!(held.iter().all(|m| m.held));
        match store
            .promote("a", "m2", QueuedMessageUrgency::Interrupt)
            .unwrap()
        {
            PromoteStoreResult::Promoted { promoted, .. } => {
                assert_eq!(promoted.len(), 2);
                assert!(promoted.iter().all(|m| !m.held));
                assert!(promoted
                    .iter()
                    .all(|m| m.urgency == Some(QueuedMessageUrgency::Interrupt)));
            }
            other => panic!("expected Promoted, got {other:?}"),
        }
    }
}
