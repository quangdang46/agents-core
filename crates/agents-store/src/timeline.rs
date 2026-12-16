//! The `TimelineStore` trait `agents-core` programs against.
//!
//! The trait works on the kernel's `TimelineEntry` (an opaque JSON item
//! plus turn/timestamp metadata) and is implemented by [`crate::SqliteStore`]
//! by delegating to the kernel `SqliteTimelineBackend`. Scopes are root
//! agent timelines here; subagent scopes go through
//! [`crate::SqliteStore::timeline_backend`] directly.

use crate::error::StoreError;
use crate::timeline_backend::{
    AppendResult, CommitProviderSwitchResult, RetireResult, TimelineChild, TimelineEntry,
    TimelineHead, TimelineScope, TimelineSeed,
};
use crate::SqliteStore;
use serde_json::Value;

/// Durable, append-only timeline storage for one agent's history.
///
/// Sequence numbers are the client dedup key (`docs/timeline-sync.md`):
/// `append` assigns the next sequence, `fetch` pages authoritatively.
pub trait TimelineStore {
    /// Create (or replace) the timeline scope for `agent_id`, seeding it
    /// with `seed` rows/entries. Replacing is how JSONL migration works.
    fn create_timeline(
        &self,
        agent_id: &str,
        seed: TimelineSeed,
    ) -> Result<TimelineHead, StoreError>;

    /// Append entries, assigning sequences from the scope's `next_seq`.
    fn append(&self, agent_id: &str, entries: &[TimelineEntry])
        -> Result<AppendResult, StoreError>;

    /// Commit a provider switch: append the `provider_switch` marker
    /// entry and replace the scope's staged switch intent with
    /// `next_intent` (`None` clears it) in one transaction, so the
    /// marker and the intent can never disagree after a crash.
    fn commit_provider_switch(
        &self,
        agent_id: &str,
        marker_entry: &TimelineEntry,
        next_intent: Option<Value>,
    ) -> Result<CommitProviderSwitchResult, StoreError>;

    /// The scope head (`epoch`, last `seq`, active `size`, …), if the
    /// timeline exists.
    fn head(&self, agent_id: &str) -> Result<Option<TimelineHead>, StoreError>;

    /// All active (non-retired) rows, oldest first, as projected rows
    /// (`seqStart`/`seqEnd`/`timestamp`/`turnId`/`item`).
    fn read_rows(&self, agent_id: &str) -> Result<Vec<Value>, StoreError>;

    /// Paged authoritative fetch. `options` is the kernel fetch object
    /// (`direction` `"tail"`/`"after"`, `cursor`, `limit`, `wholeTurns`);
    /// the result carries `rows`, `hasOlder`/`hasNewer`, `reset`,
    /// `staleCursor`, `gap` and the `window`, exactly like the TS fetch.
    fn fetch(&self, agent_id: &str, options: Value) -> Result<Value, StoreError>;

    /// Retire every row from `retire_from_seq` on (rewind): rows are
    /// marked retired, never deleted, and `retired_child_ids` subagent
    /// scopes are flagged retired.
    fn retire(
        &self,
        agent_id: &str,
        retire_from_seq: i64,
        retired_child_ids: &[String],
    ) -> Result<RetireResult, StoreError>;

    /// Delete the agent's timeline scope and all its rows.
    fn delete_timeline(&self, agent_id: &str) -> Result<(), StoreError>;

    /// The last assistant message text, if any.
    fn last_assistant_message(&self, agent_id: &str) -> Result<Option<String>, StoreError>;

    /// The agent's subagent timeline scopes.
    fn children(&self, agent_id: &str) -> Result<Vec<TimelineChild>, StoreError>;
}

impl TimelineStore for SqliteStore {
    fn create_timeline(
        &self,
        agent_id: &str,
        seed: TimelineSeed,
    ) -> Result<TimelineHead, StoreError> {
        Ok(self
            .timeline_backend()
            .create(&TimelineScope::root(agent_id), seed)?)
    }

    fn append(
        &self,
        agent_id: &str,
        entries: &[TimelineEntry],
    ) -> Result<AppendResult, StoreError> {
        Ok(self
            .timeline_backend()
            .append(&TimelineScope::root(agent_id), entries)?)
    }

    fn commit_provider_switch(
        &self,
        agent_id: &str,
        marker_entry: &TimelineEntry,
        next_intent: Option<Value>,
    ) -> Result<CommitProviderSwitchResult, StoreError> {
        Ok(self.timeline_backend().commit_provider_switch(
            &TimelineScope::root(agent_id),
            marker_entry,
            next_intent,
        )?)
    }

    fn head(&self, agent_id: &str) -> Result<Option<TimelineHead>, StoreError> {
        Ok(self
            .timeline_backend()
            .head(&TimelineScope::root(agent_id))?)
    }

    fn read_rows(&self, agent_id: &str) -> Result<Vec<Value>, StoreError> {
        Ok(self
            .timeline_backend()
            .read_rows(&TimelineScope::root(agent_id))?)
    }

    fn fetch(&self, agent_id: &str, options: Value) -> Result<Value, StoreError> {
        Ok(self
            .timeline_backend()
            .fetch(&TimelineScope::root(agent_id), options)?)
    }

    fn retire(
        &self,
        agent_id: &str,
        retire_from_seq: i64,
        retired_child_ids: &[String],
    ) -> Result<RetireResult, StoreError> {
        Ok(self.timeline_backend().retire(
            &TimelineScope::root(agent_id),
            retire_from_seq,
            retired_child_ids,
        )?)
    }

    fn delete_timeline(&self, agent_id: &str) -> Result<(), StoreError> {
        Ok(self
            .timeline_backend()
            .delete(&TimelineScope::root(agent_id))?)
    }

    fn last_assistant_message(&self, agent_id: &str) -> Result<Option<String>, StoreError> {
        Ok(self
            .timeline_backend()
            .last_assistant_message(&TimelineScope::root(agent_id))?)
    }

    fn children(&self, agent_id: &str) -> Result<Vec<TimelineChild>, StoreError> {
        Ok(self.timeline_backend().children(agent_id)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn user(text: &str, id: &str) -> TimelineEntry {
        TimelineEntry::with_turn(
            json!({"type":"user_message","text":text,"messageId":id,"clientMessageId":id}),
            "t1",
            "2026-12-11T10:00:00.000Z",
        )
    }

    fn assistant(text: &str) -> TimelineEntry {
        TimelineEntry::with_turn(
            json!({"type":"assistant_message","text":text}),
            "t1",
            "2026-12-11T10:00:00.000Z",
        )
    }

    #[test]
    fn round_trip_write_read_and_fold() {
        let store = SqliteStore::open_in_memory().unwrap();
        store
            .create_timeline(
                "a1",
                TimelineSeed {
                    epoch: Some("e".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let appended = store
            .append(
                "a1",
                &[user("first", "m1"), assistant("Hel"), assistant("lo")],
            )
            .unwrap();
        // Assistant chunks fold into one row.
        assert_eq!(appended.head.seq, 3);
        assert_eq!(appended.head.size, 2);

        let rows = store.read_rows("a1").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["item"]["type"], "user_message");
        assert_eq!(rows[0]["item"]["text"], "first");
        assert_eq!(rows[1]["item"]["text"], "Hello");
        assert_eq!(rows[1]["seqStart"], 2);

        assert_eq!(
            store.last_assistant_message("a1").unwrap().as_deref(),
            Some("Hello")
        );

        let head = store.head("a1").unwrap().unwrap();
        assert_eq!(head.epoch, "e");
        assert_eq!(head.seq, 3);
        assert_eq!(head.size, 2);

        // Paged fetch: tail page of 1 returns the newest row.
        let page = store
            .fetch("a1", json!({"direction": "tail", "limit": 1}))
            .unwrap();
        assert_eq!(page["rows"].as_array().unwrap().len(), 1);
        assert_eq!(page["hasOlder"], true);
        assert_eq!(page["hasNewer"], false);
    }

    #[test]
    fn seq_counter_at_max_fails_closed_without_wrapping() {
        let store = SqliteStore::open_in_memory().unwrap();
        store
            .create_timeline("a1", TimelineSeed::default())
            .unwrap();
        store.append("a1", &[user("one", "m1")]).unwrap();
        store
            .timeline_backend()
            .connection()
            .execute(
                "UPDATE timeline_scopes SET next_seq = ?1 WHERE agent_id = 'a1'",
                rusqlite::params![i64::MAX],
            )
            .unwrap();
        let err = store.append("a1", &[user("two", "m2")]).unwrap_err();
        assert!(err.to_string().contains("exhausted"), "{err}");
        // Rolled back: still one row, counter untouched.
        assert_eq!(store.read_rows("a1").unwrap().len(), 1);
        assert_eq!(store.head("a1").unwrap().unwrap().next_seq, i64::MAX);
        // Retire likewise refuses instead of wrapping.
        assert!(store.retire("a1", 1, &[]).is_err());
        assert_eq!(store.read_rows("a1").unwrap().len(), 1);
    }

    #[test]
    fn retire_marks_rows_retired() {
        let store = SqliteStore::open_in_memory().unwrap();
        store
            .create_timeline("a1", TimelineSeed::default())
            .unwrap();
        store
            .append("a1", &[user("one", "m1"), user("two", "m2")])
            .unwrap();
        let retired = store.retire("a1", 2, &[]).unwrap();
        assert_eq!(retired.retired_rows.len(), 1);
        assert_eq!(retired.retired_rows[0]["item"]["text"], "two");
        // Only rows from seq 2 on retire; the seq 1 row stays active.
        let rows = store.read_rows("a1").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["item"]["text"], "one");
        let head = store.head("a1").unwrap().unwrap();
        assert_eq!(head.retirement_count, 1);
    }

    #[test]
    fn commit_provider_switch_appends_marker_and_clears_intent() {
        let store = SqliteStore::open_in_memory().unwrap();
        store
            .create_timeline("a1", TimelineSeed::default())
            .unwrap();
        store.append("a1", &[user("hi", "m1")]).unwrap();
        let marker = TimelineEntry::with_turn(
            json!({
                "type": "provider_switch",
                "fromProvider": "mock-a",
                "toProvider": "mock-b",
                "fromModel": "a-1",
                "toModel": "b-1",
                "context": {"includedItems": 1, "truncated": false, "charCount": 10, "budgetChars": 100000},
            }),
            "t2",
            "2026-12-13T00:00:00.000Z",
        );
        let committed = store.commit_provider_switch("a1", &marker, None).unwrap();
        assert_eq!(committed.head.seq, 2);
        assert_eq!(committed.head.provider_switch, None);
        // The marker opens the new provider segment.
        assert_eq!(committed.head.active_segment_start_seq, 2);
        let rows = store.read_rows("a1").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1]["item"]["type"], "provider_switch");
        assert_eq!(rows[1]["item"]["fromProvider"], "mock-a");
        assert_eq!(rows[1]["item"]["toProvider"], "mock-b");
        assert_eq!(rows[1]["item"]["context"]["includedItems"], 1);
    }

    #[test]
    fn unknown_timeline_errors() {
        let store = SqliteStore::open_in_memory().unwrap();
        assert!(store.head("missing").unwrap().is_none());
        let err = store.append("missing", &[user("x", "m1")]).unwrap_err();
        assert!(matches!(err, StoreError::Timeline(_)));
    }
}
