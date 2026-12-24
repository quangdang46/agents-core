//! Contract vectors for the Rust agent message queue store.
//!
//! Mirrors the TS store contract
//! (`packages/server/src/server/agent/agent-messages/internal/store-contract.test.ts`
//! semantics exercised through `sqlite-store.ts`): enqueue
//! inserted/duplicate/conflict/full, insert-before shifting, monotonic
//! `next_seq` across clears, dispatching transitions, held/urgency/promote,
//! withdraw/remove guards.
//!
//! The cross-read test writes with the TS store first (via a small Node
//! helper using the built server dist), then reads back with Rust, and
//! vice versa. It is `#[ignore]`d unless `PASEO_QUEUE_CROSSREAD_DB` points
//! at a TS-written fixture database; the in-process Rust vectors below are
//! the always-on gate.

#![allow(deprecated)] // contract vectors cover the deprecated latent helper

use agents_protocol::queue_store::{
    EnqueueStoreInput, EnqueueStoreResult, PromoteStoreResult, QueuedMessageState,
    QueuedMessageUrgency, SqliteAgentMessageQueueStore, WithdrawStoreResult, MAX_AGENT_QUEUE_DEPTH,
};
use serde_json::json;

fn input(id: &str, recipient: &str) -> EnqueueStoreInput {
    EnqueueStoreInput {
        id: id.to_string(),
        recipient_id: recipient.to_string(),
        enqueued_at: "2026-01-01T00:00:00.000Z".to_string(),
        text: format!("hello {id}").into(),
        attachments: json!([]),
        source: None,
        session_mode: None,
        provider_switch: None,
        unarchive: false,
        clear_pending_permissions: false,
        urgency: None,
        held: false,
        fingerprint: None,
        insert_before_id: None,
    }
}

fn store() -> SqliteAgentMessageQueueStore {
    SqliteAgentMessageQueueStore::open_in_memory().expect("open in-memory store")
}

#[test]
fn enqueue_assigns_monotonic_seq_and_lists_in_order() {
    let s = store();
    let r1 = s.enqueue(input("m1", "agent-a")).expect("enqueue m1");
    let r2 = s.enqueue(input("m2", "agent-a")).expect("enqueue m2");
    let r3 = s.enqueue(input("x1", "agent-b")).expect("enqueue x1");
    assert_eq!(r1, EnqueueStoreResult::Inserted(r1_record(&r1)));
    let (s1, s2, s3) = (seq_of(&r1), seq_of(&r2), seq_of(&r3));
    assert_eq!((s1, s2, s3), (1, 2, 1));

    let list = s.list_by_recipient("agent-a").expect("list");
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].id, "m1");
    assert_eq!(list[1].id, "m2");
    assert_eq!(list[0].state, QueuedMessageState::Queued);

    // next_seq survives clear: removed items never reuse seq numbers.
    s.clear_recipient("agent-a").expect("clear");
    let r4 = s.enqueue(input("m3", "agent-a")).expect("enqueue m3");
    assert_eq!(seq_of(&r4), 3);
}

fn r1_record(result: &EnqueueStoreResult) -> agents_protocol::queue_store::PersistedQueuedMessage {
    match result {
        EnqueueStoreResult::Inserted(record) => record.clone(),
        other => panic!("expected inserted, got {other:?}"),
    }
}

fn seq_of(result: &EnqueueStoreResult) -> i64 {
    match result {
        EnqueueStoreResult::Inserted(record) | EnqueueStoreResult::Duplicate(record) => record.seq,
        other => panic!("expected record result, got {other:?}"),
    }
}

#[test]
fn enqueue_duplicate_and_conflict_by_fingerprint() {
    let s = store();
    let mut first = input("m1", "agent-a");
    first.fingerprint = Some("fp-1".to_string());
    s.enqueue(first.clone()).expect("first");

    let dup = s.enqueue(first.clone()).expect("duplicate");
    assert!(matches!(dup, EnqueueStoreResult::Duplicate(_)), "{dup:?}");
    assert_eq!(seq_of(&dup), 1);

    let mut conflict = first;
    conflict.fingerprint = Some("fp-2".to_string());
    let conflict = s.enqueue(conflict).expect("conflict");
    assert_eq!(conflict, EnqueueStoreResult::Conflict);

    // None fingerprint vs Some fingerprint also conflicts (TS !== check).
    let mut no_fp = input("m1", "agent-a");
    no_fp.fingerprint = None;
    assert_eq!(
        s.enqueue(no_fp).expect("none"),
        EnqueueStoreResult::Conflict
    );
}

#[test]
fn enqueue_full_at_max_depth() {
    let s = store();
    for i in 0..MAX_AGENT_QUEUE_DEPTH {
        let result = s
            .enqueue(input(&format!("m{i}"), "agent-a"))
            .expect("enqueue");
        assert!(
            matches!(result, EnqueueStoreResult::Inserted(_)),
            "{result:?}"
        );
    }
    let over = s.enqueue(input("overflow", "agent-a")).expect("overflow");
    assert_eq!(
        over,
        EnqueueStoreResult::Full {
            limit: MAX_AGENT_QUEUE_DEPTH
        }
    );
    // A different recipient is unaffected.
    assert!(matches!(
        s.enqueue(input("m0", "agent-b")).expect("other recipient"),
        EnqueueStoreResult::Inserted(_)
    ));
}

#[test]
fn insert_before_shifts_tail_preserving_order() {
    let s = store();
    s.enqueue(input("m1", "agent-a")).expect("m1");
    s.enqueue(input("m2", "agent-a")).expect("m2");
    s.enqueue(input("m3", "agent-a")).expect("m3");

    let mut front = input("m0", "agent-a");
    front.insert_before_id = Some("m1".to_string());
    let inserted = s.enqueue(front).expect("insert before m1");
    assert_eq!(seq_of(&inserted), 1);

    let list = s.list_by_recipient("agent-a").expect("list");
    let ids: Vec<&str> = list.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(ids, ["m0", "m1", "m2", "m3"]);
    let seqs: Vec<i64> = list.iter().map(|m| m.seq).collect();
    assert_eq!(seqs, [1, 2, 3, 4]);

    // insertBeforeId pointing at a missing id appends at next_seq.
    let mut tail = input("m9", "agent-a");
    tail.insert_before_id = Some("missing".to_string());
    let appended = s.enqueue(tail).expect("append");
    assert_eq!(seq_of(&appended), 5);
}

#[test]
fn dispatching_transitions_and_guards() {
    let s = store();
    s.enqueue(input("m1", "agent-a")).expect("m1");
    s.enqueue(input("m2", "agent-a")).expect("m2");

    let transitioned = s
        .mark_dispatching("agent-a", &["m1".to_string()], "2026-01-01T00:01:00.000Z")
        .expect("mark dispatching");
    assert_eq!(transitioned.len(), 1);
    assert_eq!(transitioned[0].state, QueuedMessageState::Dispatching);
    assert_eq!(
        transitioned[0].dispatch_attempted_at.as_deref(),
        Some("2026-01-01T00:01:00.000Z")
    );

    // Already-dispatching items are not re-transitioned.
    let again = s
        .mark_dispatching("agent-a", &["m1".to_string()], "2026-01-01T00:02:00.000Z")
        .expect("again");
    assert!(again.is_empty());

    // withdraw/remove refuse dispatching items (remove is a no-op for them
    // in TS: the DELETE filters by id only, but delivery guards it; the
    // store's withdraw explicitly refuses — mirror that here).
    assert_eq!(
        s.withdraw("agent-a", "m1").expect("withdraw"),
        WithdrawStoreResult::AlreadyDispatching
    );

    s.revert_dispatching("agent-a", &["m1".to_string()])
        .expect("revert");
    let list = s.list_by_recipient("agent-a").expect("list");
    assert_eq!(list[0].state, QueuedMessageState::Queued);
    assert_eq!(list[0].dispatch_attempted_at, None);

    assert_eq!(
        s.withdraw("agent-a", "m1").expect("withdraw queued"),
        WithdrawStoreResult::Withdrawn(list[0].clone())
    );
    assert_eq!(
        s.withdraw("agent-a", "nope").expect("withdraw missing"),
        WithdrawStoreResult::NotFound
    );
}

#[test]
fn held_urgency_and_promote() {
    let s = store();
    s.enqueue(input("m1", "agent-a")).expect("m1");
    s.enqueue(input("m2", "agent-a")).expect("m2");
    s.enqueue(input("m3", "agent-a")).expect("m3");

    let held = s.mark_held("agent-a").expect("mark held");
    assert!(held.iter().all(|m| m.held));

    s.clear_held("agent-a").expect("clear held");
    assert!(s
        .list_by_recipient("agent-a")
        .expect("list")
        .iter()
        .all(|m| !m.held));

    s.mark_held("agent-a").expect("mark held again");
    match s
        .promote("agent-a", "m2", QueuedMessageUrgency::Steer)
        .expect("promote")
    {
        PromoteStoreResult::Promoted { promoted, items } => {
            assert_eq!(promoted.len(), 2, "prefix 0..m2 promoted");
            assert_eq!(items.len(), 3);
            assert!(items[2].held, "m3 stays held");
            assert_eq!(items[0].urgency, Some(QueuedMessageUrgency::Steer));
        }
        other => panic!("expected promoted, got {other:?}"),
    }

    s.clear_urgency("agent-a", &["m1".to_string(), "m2".to_string()])
        .expect("clear urgency");
    assert!(s
        .list_by_recipient("agent-a")
        .expect("list")
        .iter()
        .all(|m| m.urgency.is_none()));

    assert_eq!(
        s.promote("agent-a", "missing", QueuedMessageUrgency::Steer)
            .expect("promote missing"),
        PromoteStoreResult::NotFound
    );
}

#[test]
fn invalid_recipient_and_empty_fields_rejected() {
    let s = store();
    assert!(s.list_by_recipient("bad id!").is_err());
    assert!(s.enqueue(input("m1", "bad/id")).is_err());

    let mut empty_id = input("", "agent-a");
    empty_id.id = String::new();
    assert!(s.enqueue(empty_id).is_err());

    let mut empty_at = input("m1", "agent-a");
    empty_at.enqueued_at = String::new();
    assert!(s.enqueue(empty_at).is_err());
}

#[test]
fn json_text_roundtrip_preserves_nul_and_unicode() {
    // TS stores caller strings as JSON so NUL/surrogates survive node:sqlite
    // TEXT truncation; Rust mirrors the encoding.
    let s = store();
    let mut m = input("m\u{0}1", "agent-a");
    m.text = "a\u{0}b\u{2028}c".into();
    m.fingerprint = Some("fp\u{0}x".to_string());
    s.enqueue(m).expect("enqueue nul");
    let list = s.list_by_recipient("agent-a").expect("list");
    assert_eq!(list[0].id, "m\u{0}1");
    assert_eq!(list[0].text, "a\u{0}b\u{2028}c");
    assert_eq!(list[0].fingerprint.as_deref(), Some("fp\u{0}x"));
}

/// Bidirectional cross-read proof (opt-in): point
/// `PASEO_QUEUE_CROSSREAD_DB` at a database written by the TS store
/// fixture script; Rust must read it back identically. The reverse
/// direction (Rust writes, TS reads) is covered by the same fixture
/// script's verify mode when run in CI with the built addon — see
/// PORTING.md / MIGRATION_POLICY.md adoption gate. Ignored by default so `cargo test`
/// stays hermetic without Node.
#[test]
#[ignore = "requires PASEO_QUEUE_CROSSREAD_DB pointing at a TS-written fixture db"]
fn cross_read_ts_written_database() {
    let path = std::env::var("PASEO_QUEUE_CROSSREAD_DB").expect("PASEO_QUEUE_CROSSREAD_DB");
    let s = SqliteAgentMessageQueueStore::open(std::path::Path::new(&path)).expect("open fixture");
    let all = s.list_all().expect("list all from TS-written db");
    // m0 (insert-before), m1 (fingerprint), m2 (dispatching) — TS-written
    // via the dist sqlite-store; Rust must read them back identically.
    assert_eq!(all.len(), 3, "fixture row count");
    assert_eq!(all[0].id, "m0");
    assert_eq!(all[0].seq, 1);
    assert_eq!(all[0].state, QueuedMessageState::Queued);
    assert_eq!(all[1].id, "m1");
    assert_eq!(all[1].seq, 2);
    assert_eq!(all[1].fingerprint.as_deref(), Some("fp-1"));
    assert_eq!(all[2].id, "m2");
    assert_eq!(all[2].seq, 3);
    assert_eq!(all[2].state, QueuedMessageState::Dispatching);
    assert_eq!(
        all[2].dispatch_attempted_at.as_deref(),
        Some("2026-01-01T00:01:00.000Z")
    );
}
