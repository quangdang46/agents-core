//! The `TimelineStore` trait `agents-core` programs against.
//!
//! The trait works on the kernel's `TimelineEntry` (an opaque JSON item
//! plus turn/timestamp metadata) and is implemented by [`crate::SqliteStore`]
//! by delegating to the kernel `SqliteTimelineBackend`. Scopes are root
//! agent timelines here; subagent scopes go through
//! [`crate::SqliteStore::timeline_backend`] directly.

use crate::error::StoreError;
use crate::timeline_backend::{
    AppendResult, CommitProviderSwitchResult, RetireResult, RewindCut, TimelineChild,
    TimelineEntry, TimelineHead, TimelineScope, TimelineSeed,
};
use crate::SqliteStore;
use serde_json::Value;

/// Durable, append-only timeline storage for one agent's history.
///
/// Sequence numbers are the client dedup key (`docs/timeline-sync.md`):
/// `append` assigns the next sequence, `fetch` pages authoritatively.
pub trait TimelineStore {
    /// Create (or replace) the timeline scope for `agent_id`, seeding it
    /// with `seed` rows/entries, replacing any existing scope.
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

    /// Targeted rewind cut for `message_id` (first active
    /// user row carrying it, user ordinal before it, typed
    /// rows removed at/after it) without loading the
    /// timeline. `known_item_types` bounds the removed count
    /// to typed rows.
    fn rewind_cut(
        &self,
        agent_id: &str,
        message_id: &str,
        known_item_types: &[&str],
    ) -> Result<Option<RewindCut>, StoreError>;

    /// Whether any active typed row sits at/after `from_seq`.
    fn has_active_from(
        &self,
        agent_id: &str,
        from_seq: i64,
        known_item_types: &[&str],
    ) -> Result<bool, StoreError>;

    /// One page of the active tail (newest `limit` rows after
    /// skipping `offset` newest, oldest-first).
    fn read_rows_tail_page(
        &self,
        agent_id: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Value>, StoreError>;

    /// One forward page of active rows past `after_seq_start`
    /// (`None` from the first row), oldest-first: the fork
    /// copy's cursor over a whole history.
    fn read_rows_page_after(
        &self,
        agent_id: &str,
        after_seq_start: Option<i64>,
        limit: usize,
    ) -> Result<Vec<Value>, StoreError>;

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

    /// The core rewind path: same retirement as [`retire`](Self::retire)
    /// without materializing the retired rows the caller would
    /// discard. Returns the new head.
    fn retire_light(
        &self,
        agent_id: &str,
        retire_from_seq: i64,
        retired_child_ids: &[String],
    ) -> Result<TimelineHead, StoreError>;

    /// Delete the agent's timeline scope and all its rows.
    fn delete_timeline(&self, agent_id: &str) -> Result<(), StoreError>;

    /// The last assistant message text, if any.
    ///
    /// Deprecated: no production caller, and the backward
    /// scan behind it is bounded only by the trailing
    /// assistant/notification run (see the backend impl).
    /// Page the tail with [`Self::read_rows_tail_page`]
    /// instead. Removal (or a cfg gate) is an owner
    /// decision; the helper stays available, warning only.
    #[deprecated(note = "no production caller; page the tail with read_rows_tail_page instead")]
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

    fn rewind_cut(
        &self,
        agent_id: &str,
        message_id: &str,
        known_item_types: &[&str],
    ) -> Result<Option<RewindCut>, StoreError> {
        Ok(self.timeline_backend().rewind_cut(
            &TimelineScope::root(agent_id),
            message_id,
            known_item_types,
        )?)
    }

    fn has_active_from(
        &self,
        agent_id: &str,
        from_seq: i64,
        known_item_types: &[&str],
    ) -> Result<bool, StoreError> {
        Ok(self.timeline_backend().has_active_from(
            &TimelineScope::root(agent_id),
            from_seq,
            known_item_types,
        )?)
    }

    fn read_rows_tail_page(
        &self,
        agent_id: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Value>, StoreError> {
        Ok(self.timeline_backend().read_rows_tail_page(
            &TimelineScope::root(agent_id),
            limit,
            offset,
        )?)
    }

    fn read_rows_page_after(
        &self,
        agent_id: &str,
        after_seq_start: Option<i64>,
        limit: usize,
    ) -> Result<Vec<Value>, StoreError> {
        Ok(self.timeline_backend().read_rows_page_after(
            &TimelineScope::root(agent_id),
            after_seq_start,
            limit,
        )?)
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

    fn retire_light(
        &self,
        agent_id: &str,
        retire_from_seq: i64,
        retired_child_ids: &[String],
    ) -> Result<TimelineHead, StoreError> {
        Ok(self
            .timeline_backend()
            .retire_light(
                &TimelineScope::root(agent_id),
                retire_from_seq,
                retired_child_ids,
            )?
            .head)
    }

    fn delete_timeline(&self, agent_id: &str) -> Result<(), StoreError> {
        Ok(self
            .timeline_backend()
            .delete(&TimelineScope::root(agent_id))?)
    }

    #[allow(deprecated)] // delegates to the deprecated backend helper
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
#[allow(deprecated)] // tests exercise the deprecated latent helper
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
    fn read_rows_page_after_walks_active_rows_by_cursor() {
        // Forward cursor pages (the fork copy): every active
        // row exactly once in seq order, unknown foreign rows
        // included in the raw page so the cursor advances past
        // them, retired rows excluded, and a cursor at the
        // last row reads empty.
        let store = SqliteStore::open_in_memory().unwrap();
        store
            .create_timeline("a1", TimelineSeed::default())
            .unwrap();
        let entry = |item: serde_json::Value| {
            TimelineEntry::with_turn(item, "t1", "2026-12-11T10:00:00.000Z")
        };
        store
            .append(
                "a1",
                &[
                    user("one", "m1"),
                    entry(json!({"type":"future_kind","payload":1})),
                    user("three", "m3"),
                    user("four", "m4"),
                    user("five", "m5"),
                ],
            )
            .unwrap();
        let seqs = |rows: &[Value]| {
            rows.iter()
                .map(|r| r["seqStart"].as_i64().unwrap())
                .collect::<Vec<_>>()
        };
        let page = store.read_rows_page_after("a1", None, 2).unwrap();
        assert_eq!(seqs(&page), vec![1, 2]);
        let page = store.read_rows_page_after("a1", Some(2), 2).unwrap();
        assert_eq!(seqs(&page), vec![3, 4]);
        let page = store.read_rows_page_after("a1", Some(4), 2).unwrap();
        assert_eq!(seqs(&page), vec![5]);
        assert!(store
            .read_rows_page_after("a1", Some(5), 2)
            .unwrap()
            .is_empty());
        // Retired rows leave the walk.
        store.retire("a1", 4, &[]).unwrap();
        let page = store.read_rows_page_after("a1", None, 10).unwrap();
        assert_eq!(seqs(&page), vec![1, 2, 3]);
    }

    #[test]
    fn rewind_cut_targeted_duplicate_foreign_unknown_and_counts() {
        // Planted assembled history: duplicate user id, a
        // foreign user row carrying only `messageId` (no
        // clientMessageId column), an assistant row, and an
        // unknown foreign row at the tail. The targeted cut
        // must match the typed full-load semantics exactly:
        // first duplicate wins, ordinal counts user rows
        // before the cut, removed counts typed rows at/after
        // it (the unknown row never counts), and unknown /
        // non-user ids answer None.
        const KNOWN: &[&str] = &[
            "user_message",
            "assistant_message",
            "reasoning",
            "tool_call",
            "tool_result",
            "permission_request",
            "system",
            "error",
            "turn_metrics",
            "provider_switch",
        ];
        let store = SqliteStore::open_in_memory().unwrap();
        store
            .create_timeline("a1", TimelineSeed::default())
            .unwrap();
        let entry = |item: serde_json::Value| {
            TimelineEntry::with_turn(item, "t1", "2026-12-11T10:00:00.000Z")
        };
        store
            .append(
                "a1",
                &[
                    user("first", "m1"),                                                     // seq 1
                    entry(json!({"type":"assistant_message","text":"hi","messageId":"a1"})), // 2
                    user("second", "m2"),                                                    // 3
                    user("duplicate", "m1"),                                                 // 4
                    entry(json!({"type":"user_message","text":"foreign","messageId":"f1"})), // 5
                    user("last", "m3"),                                                      // 6
                    entry(json!({"type":"future_kind","payload":1})),                        // 7
                ],
            )
            .unwrap();
        let cut = |id: &str| store.rewind_cut("a1", id, KNOWN).unwrap();
        // First duplicate wins; removed excludes the unknown tail row.
        let first = cut("m1").unwrap();
        assert_eq!(first.row["item"]["text"], "first");
        assert_eq!((first.ordinal, first.removed), (0, 6));
        // Middle cut: one user before, typed rows from seq 3 on.
        let second = cut("m2").unwrap();
        assert_eq!(second.row["item"]["text"], "second");
        assert_eq!((second.ordinal, second.removed), (1, 4));
        // Foreign messageId-only row resolves via the fallback.
        let foreign = cut("f1").unwrap();
        assert_eq!(foreign.row["item"]["text"], "foreign");
        assert_eq!((foreign.ordinal, foreign.removed), (3, 2));
        // Last user row: ordinal counts every earlier user row.
        let last = cut("m3").unwrap();
        assert_eq!((last.ordinal, last.removed), (4, 1));
        // Assistant id and unknown id are not rewind points.
        assert!(cut("a1").is_none());
        assert!(cut("nope").is_none());
        // EXISTS reconcile check: unknown-only tail is nothing
        // typed left to retire.
        assert!(store.has_active_from("a1", 6, KNOWN).unwrap());
        assert!(!store.has_active_from("a1", 7, KNOWN).unwrap());
        assert!(!store.has_active_from("a1", 8, KNOWN).unwrap());
        // Tail pages walk newest-first in bounded pages.
        let seqs = |rows: &[Value]| {
            rows.iter()
                .map(|r| r["seqStart"].as_i64().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            seqs(&store.read_rows_tail_page("a1", 2, 0).unwrap()),
            vec![6, 7]
        );
        assert_eq!(
            seqs(&store.read_rows_tail_page("a1", 2, 2).unwrap()),
            vec![4, 5]
        );
        // A foreign duplicate earlier than an indexed one
        // still wins (the fallback scan is bounded by, not
        // replaced by, the indexed candidate).
        store
            .create_timeline("a2", TimelineSeed::default())
            .unwrap();
        store
            .append(
                "a2",
                &[
                    entry(json!({"type":"user_message","text":"foreign first","messageId":"dup1"})),
                    user("indexed second", "dup1"),
                    user("other", "m9"),
                ],
            )
            .unwrap();
        let foreign_first = store.rewind_cut("a2", "dup1", KNOWN).unwrap().unwrap();
        assert_eq!(foreign_first.row["item"]["text"], "foreign first");
        assert_eq!((foreign_first.ordinal, foreign_first.removed), (0, 3));
        // Retired rows leave every targeted answer.
        store.retire("a1", 3, &[]).unwrap();
        assert!(cut("m2").is_none());
        assert!(cut("f1").is_none());
        let first = cut("m1").unwrap();
        assert_eq!((first.ordinal, first.removed), (0, 2));
        assert!(!store.has_active_from("a1", 3, KNOWN).unwrap());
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
