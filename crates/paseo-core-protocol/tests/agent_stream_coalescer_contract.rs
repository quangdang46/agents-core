//! Contract vectors for `agent_stream_coalescer.rs`, mirroring
//! `packages/server/src/server/agent/agent-stream-coalescer.test.ts`.
//!
//! TS drives the trailing window with fake timers; here time is explicit:
//! `handle(.., now_ms)` and `tick(now_ms)` replace `vi.advanceTimersByTime*`.
//! Every vector asserts the full flush payloads (item / provider / turnId),
//! TS `toEqual` style. Comments flag the few places where the explicit-time
//! port is observably equivalent-but-different from the timer version.

use paseo_core_protocol::agent_stream_coalescer::{
    AgentStreamCoalescer, AgentStreamCoalescerFlush, CoalescerEvent,
    AGENT_STREAM_COALESCE_DEFAULT_WINDOW_MS,
};
use serde_json::{json, Value};

fn assistant(text: &str) -> CoalescerEvent {
    event(
        json!({"type": "assistant_message", "text": text}),
        "codex",
        None,
    )
}

fn assistant_with(
    text: &str,
    message_id: &str,
    provider: &str,
    turn_id: Option<&str>,
) -> CoalescerEvent {
    event(
        json!({"type": "assistant_message", "text": text, "messageId": message_id}),
        provider,
        turn_id,
    )
}

fn reasoning(text: &str) -> CoalescerEvent {
    event(json!({"type": "reasoning", "text": text}), "codex", None)
}

fn event(item: Value, provider: &str, turn_id: Option<&str>) -> CoalescerEvent {
    CoalescerEvent {
        item,
        provider: provider.to_string(),
        turn_id: turn_id.map(str::to_string),
    }
}

fn tool_call(call_id: &str, status: &str, output: &str) -> CoalescerEvent {
    let (error, exit_code) = match status {
        "failed" => (json!("failed"), Value::Null),
        "completed" => (Value::Null, json!(0)),
        _ => (Value::Null, Value::Null),
    };
    event(
        json!({
            "type": "tool_call",
            "callId": call_id,
            "name": "shell",
            "status": status,
            "error": error,
            "detail": {
                "type": "shell",
                "command": "printf ok",
                "output": output,
                "exitCode": exit_code,
            },
        }),
        "codex",
        None,
    )
}

fn flush(
    agent_id: &str,
    item: Value,
    provider: &str,
    turn_id: Option<&str>,
) -> AgentStreamCoalescerFlush {
    AgentStreamCoalescerFlush {
        agent_id: agent_id.to_string(),
        item,
        provider: provider.to_string(),
        turn_id: turn_id.map(str::to_string),
    }
}

fn assistant_flush(agent_id: &str, text: &str) -> AgentStreamCoalescerFlush {
    flush(
        agent_id,
        json!({"type": "assistant_message", "text": text}),
        "codex",
        None,
    )
}

/// TS `primeLeadingEdge`: consume the leading-edge flush so the test starts
/// inside the window, where the trailing deadline governs. With explicit
/// time, prime at t=0 and start the burst at t=0.
fn prime_leading_edge(coalescer: &mut AgentStreamCoalescer, agent_id: &str) {
    let outcome = coalescer.handle(agent_id, assistant("prime"), 0);
    assert_eq!(outcome.flushes, [assistant_flush(agent_id, "prime")]);
}

#[test]
fn flushes_first_chunk_of_burst_on_leading_edge() {
    let mut coalescer = AgentStreamCoalescer::default();

    let outcome = coalescer.handle("agent-1", assistant("hel"), 0);

    assert!(outcome.consumed);
    assert_eq!(outcome.flushes, [assistant_flush("agent-1", "hel")]);
    assert_eq!(AGENT_STREAM_COALESCE_DEFAULT_WINDOW_MS, 60);
}

#[test]
fn coalesces_rest_of_burst_until_window_elapses() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    let outcome = coalescer.handle("agent-1", assistant("hel"), 0);
    assert!(outcome.consumed);
    assert!(outcome.flushes.is_empty());
    let outcome = coalescer.handle("agent-1", assistant("lo"), 0);
    assert!(outcome.consumed);
    assert!(outcome.flushes.is_empty());

    assert!(coalescer.tick(59).is_empty());
    assert_eq!(coalescer.tick(60), [assistant_flush("agent-1", "hello")]);
}

#[test]
fn leads_again_after_idle_window() {
    let mut coalescer = AgentStreamCoalescer::default();

    let first = coalescer.handle("agent-1", assistant("first"), 0);
    assert_eq!(first.flushes, [assistant_flush("agent-1", "first")]);

    // Exactly one window later the next chunk leads again (elapsed >= window).
    let second = coalescer.handle("agent-1", assistant("second"), 60);
    assert_eq!(second.flushes, [assistant_flush("agent-1", "second")]);
}

#[test]
fn burst_inside_window_does_not_lead() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    let outcome = coalescer.handle("agent-1", assistant("second"), 59);
    assert!(outcome.consumed);
    assert!(outcome.flushes.is_empty());
    assert_eq!(coalescer.tick(119), [assistant_flush("agent-1", "second")]);
}

#[test]
fn trailing_deadline_is_fixed_at_window_open_not_extended_by_chunks() {
    // TS: a pending timer is left alone, so chunks arriving later in the
    // window do not push the flush out. The deadline is scheduled from the
    // first buffered chunk (t=0 -> 60), not re-based at t=50.
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    assert!(coalescer
        .handle("agent-1", assistant("a"), 0)
        .flushes
        .is_empty());
    assert!(coalescer
        .handle("agent-1", assistant("b"), 50)
        .flushes
        .is_empty());

    assert!(coalescer.tick(59).is_empty());
    assert_eq!(coalescer.tick(60), [assistant_flush("agent-1", "ab")]);
}

#[test]
fn uses_constructor_window_ms() {
    let mut coalescer = AgentStreamCoalescer::new(10);
    assert_eq!(coalescer.window_ms(), 10);
    prime_leading_edge(&mut coalescer, "agent-1");

    assert!(coalescer
        .handle("agent-1", assistant("fast"), 0)
        .flushes
        .is_empty());
    assert!(coalescer.tick(9).is_empty());
    assert_eq!(coalescer.tick(10), [assistant_flush("agent-1", "fast")]);
}

#[test]
fn flush_for_drains_pending_events() {
    // TS asserts on the cumulative flush list: "before" leaves on the leading
    // edge inside handle(), so flushFor itself emits nothing. Priming first
    // puts the chunk in the pending window, which is what flushFor drains.
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    let outcome = coalescer.handle("agent-1", assistant("before"), 0);
    assert!(outcome.consumed);
    assert!(outcome.flushes.is_empty());

    assert_eq!(
        coalescer.flush_for("agent-1", 0),
        [assistant_flush("agent-1", "before")]
    );
    // Same expectation shape as TS: the next event is accepted normally.
    assert!(
        coalescer
            .handle("agent-1", tool_call("tool-1", "running", ""), 0)
            .consumed
    );
}

#[test]
fn flush_for_is_idempotent() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("once"), 0);
    assert_eq!(
        coalescer.flush_for("agent-1", 0),
        [assistant_flush("agent-1", "once")]
    );
    assert!(coalescer.flush_for("agent-1", 0).is_empty());

    // The manual flush also cancelled the pending deadline: nothing fires late.
    assert!(coalescer.tick(60).is_empty());
}

#[test]
fn does_not_consume_non_coalescable_items() {
    let mut coalescer = AgentStreamCoalescer::default();

    let non_chunkable_items = [
        json!({"type": "todo", "items": [{"text": "ship it", "completed": false}]}),
        json!({"type": "user_message", "text": "hi", "messageId": "message-1"}),
        json!({"type": "error", "message": "boom"}),
        json!({"type": "compaction", "status": "loading", "trigger": "auto"}),
        json!({"type": "notification", "level": "info", "message": "hi"}),
        json!({"text": "no type at all"}),
        json!("not even an object"),
        json!({"type": 42}),
    ];
    for item in non_chunkable_items {
        let outcome = coalescer.handle("agent-1", event(item, "codex", None), 0);
        assert!(!outcome.consumed);
        assert!(outcome.flushes.is_empty());
    }

    // Nothing was buffered behind the scenes either.
    assert!(coalescer.tick(1_000).is_empty());
    assert!(coalescer.flush_for("agent-1", 1_000).is_empty());
}

#[test]
fn preserves_kind_boundaries() {
    // TS asserts on the cumulative flush list: "a1" leaves on the leading edge
    // inside handle(), the tick delivers the buffered tail in order.
    let mut coalescer = AgentStreamCoalescer::default();

    let leading = coalescer.handle("agent-1", assistant("a1"), 0);
    coalescer.handle("agent-1", reasoning("r1"), 0);
    coalescer.handle("agent-1", assistant("a2"), 0);

    assert_eq!(leading.flushes, [assistant_flush("agent-1", "a1")]);
    assert_eq!(
        coalescer.tick(60),
        [
            flush(
                "agent-1",
                json!({"type": "reasoning", "text": "r1"}),
                "codex",
                None
            ),
            assistant_flush("agent-1", "a2"),
        ]
    );
}

#[test]
fn preserves_strict_alternating_assistant_reasoning_order() {
    let mut coalescer = AgentStreamCoalescer::default();

    // TS asserts on the cumulative flush list: "a1" leads inside handle().
    let leading = coalescer.handle("agent-1", assistant("a1"), 0);
    coalescer.handle("agent-1", reasoning("r1"), 0);
    coalescer.handle("agent-1", assistant("a2"), 0);
    coalescer.handle("agent-1", reasoning("r2"), 0);

    let mut items: Vec<Value> = leading
        .flushes
        .into_iter()
        .map(|flush| flush.item)
        .collect();
    items.extend(coalescer.tick(60).into_iter().map(|flush| flush.item));
    assert_eq!(
        items,
        [
            json!({"type": "assistant_message", "text": "a1"}),
            json!({"type": "reasoning", "text": "r1"}),
            json!({"type": "assistant_message", "text": "a2"}),
            json!({"type": "reasoning", "text": "r2"}),
        ]
    );
}

#[test]
fn does_not_collapse_across_provider_boundaries() {
    // TS asserts cumulatively: "c" leads inside handle(), the tick emits "o".
    let mut coalescer = AgentStreamCoalescer::default();

    let leading = coalescer.handle("agent-1", assistant("c"), 0);
    coalescer.handle(
        "agent-1",
        event(
            json!({"type": "assistant_message", "text": "o"}),
            "opencode",
            None,
        ),
        0,
    );

    assert_eq!(leading.flushes, [assistant_flush("agent-1", "c")]);
    assert_eq!(
        coalescer.tick(60),
        [flush(
            "agent-1",
            json!({"type": "assistant_message", "text": "o"}),
            "opencode",
            None
        )]
    );
}

#[test]
fn does_not_collapse_across_turn_id_boundaries() {
    // TS asserts cumulatively: "one" leads inside handle(), the tick emits "two".
    let mut coalescer = AgentStreamCoalescer::default();

    let leading = coalescer.handle(
        "agent-1",
        event(
            json!({"type": "assistant_message", "text": "one"}),
            "codex",
            Some("turn-1"),
        ),
        0,
    );
    coalescer.handle(
        "agent-1",
        event(
            json!({"type": "assistant_message", "text": "two"}),
            "codex",
            Some("turn-2"),
        ),
        0,
    );

    assert_eq!(
        leading.flushes,
        [flush(
            "agent-1",
            json!({"type": "assistant_message", "text": "one"}),
            "codex",
            Some("turn-1")
        )]
    );
    assert_eq!(
        coalescer.tick(60),
        [flush(
            "agent-1",
            json!({"type": "assistant_message", "text": "two"}),
            "codex",
            Some("turn-2")
        )]
    );
}

#[test]
fn does_not_splice_concurrent_assistant_message_ids_together() {
    // TS asserts cumulatively: "The" leads inside handle(), the tick emits
    // the remaining three chunks in arrival order.
    let mut coalescer = AgentStreamCoalescer::default();

    let leading = coalescer.handle(
        "agent-1",
        assistant_with("The", "message-a", "codex", Some("turn-1")),
        0,
    );
    coalescer.handle(
        "agent-1",
        assistant_with("0po", "message-b", "codex", Some("turn-1")),
        0,
    );
    coalescer.handle(
        "agent-1",
        assistant_with(" exact", "message-a", "codex", Some("turn-1")),
        0,
    );
    coalescer.handle(
        "agent-1",
        assistant_with("7/fr", "message-b", "codex", Some("turn-1")),
        0,
    );

    let mut items: Vec<Value> = leading
        .flushes
        .into_iter()
        .map(|flush| flush.item)
        .collect();
    items.extend(coalescer.tick(60).into_iter().map(|flush| flush.item));
    assert_eq!(
        items,
        [
            json!({"type": "assistant_message", "messageId": "message-a", "text": "The"}),
            json!({"type": "assistant_message", "messageId": "message-b", "text": "0po"}),
            json!({"type": "assistant_message", "messageId": "message-a", "text": " exact"}),
            json!({"type": "assistant_message", "messageId": "message-b", "text": "7/fr"}),
        ]
    );
}

#[test]
fn drops_empty_text_chunks() {
    let mut coalescer = AgentStreamCoalescer::default();

    let outcome = coalescer.handle("agent-1", assistant(""), 0);
    assert!(outcome.consumed);
    assert!(outcome.flushes.is_empty());
    let outcome = coalescer.handle("agent-2", reasoning(""), 0);
    assert!(outcome.consumed);
    assert!(outcome.flushes.is_empty());

    assert!(coalescer.tick(60).is_empty());
}

#[test]
fn empty_text_does_not_open_a_window_or_prime_the_leading_edge() {
    // TS returns before touching the buffer, so an empty chunk cannot consume
    // the leading edge: the next real chunk still flushes immediately.
    let mut coalescer = AgentStreamCoalescer::default();

    coalescer.handle("agent-1", assistant(""), 0);
    let outcome = coalescer.handle("agent-1", assistant("real"), 0);

    assert_eq!(outcome.flushes, [assistant_flush("agent-1", "real")]);
}

#[test]
fn preserves_whitespace_byte_exactly() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant(" "), 0);
    coalescer.handle("agent-1", assistant("\n"), 0);
    coalescer.handle("agent-1", assistant("\t"), 0);
    coalescer.handle("agent-1", assistant(" mixed \n\t whitespace "), 0);

    assert_eq!(
        coalescer.tick(60),
        [assistant_flush("agent-1", " \n\t mixed \n\t whitespace ")]
    );
}

#[test]
fn reconstructs_bytes_exactly_for_fragmented_text() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    for chunk in [
        "Hello",
        ", ",
        "世界",
        ".\n",
        "Punctuation: ,.!?;: ",
        "—",
        " but JS strings stay intact.\n",
    ] {
        coalescer.handle("agent-1", assistant(chunk), 0);
    }

    assert_eq!(
        coalescer.tick(60),
        [assistant_flush(
            "agent-1",
            "Hello, 世界.\nPunctuation: ,.!?;: — but JS strings stay intact.\n",
        )]
    );
}

#[test]
fn isolates_buffers_per_agent() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");
    prime_leading_edge(&mut coalescer, "agent-2");

    coalescer.handle("agent-1", assistant("a"), 0);
    coalescer.handle("agent-2", assistant("x"), 0);
    coalescer.handle("agent-1", assistant("b"), 0);
    coalescer.handle("agent-2", assistant("y"), 0);

    // Both deadlines tie at t=60; insertion order (agent-1 first) breaks the tie.
    assert_eq!(
        coalescer.tick(60),
        [
            assistant_flush("agent-1", "ab"),
            assistant_flush("agent-2", "xy")
        ]
    );
}

#[test]
fn flush_all_flushes_every_pending_agent_once() {
    // TS asserts cumulatively: both first chunks lead inside handle(), so
    // flushAll itself emits nothing. Priming both agents puts the second
    // chunk in each pending window, which is what flushAll drains — in
    // first-use (Map insertion) order.
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");
    prime_leading_edge(&mut coalescer, "agent-2");

    coalescer.handle("agent-1", assistant("a"), 0);
    coalescer.handle("agent-2", assistant("b"), 0);

    assert_eq!(
        coalescer.flush_all(0),
        [
            assistant_flush("agent-1", "a"),
            assistant_flush("agent-2", "b")
        ]
    );
    assert!(coalescer.flush_all(0).is_empty());
}

#[test]
fn manual_flush_prevents_late_trailing_flush() {
    // TS "manual flush prevents late duplicate output after timers advance":
    // flush_for clears the pending deadline, so a later tick emits nothing.
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("manual"), 0);
    assert_eq!(
        coalescer.flush_for("agent-1", 0),
        [assistant_flush("agent-1", "manual")]
    );
    assert!(coalescer.tick(60).is_empty());
    assert!(coalescer.tick(120).is_empty());
}

#[test]
fn flush_and_discard_flushes_and_resets_buffer() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("durable"), 0);
    assert_eq!(
        coalescer.flush_and_discard("agent-1", 0),
        [assistant_flush("agent-1", "durable")]
    );
    assert!(coalescer.tick(60).is_empty());

    // The buffer is gone: last_flush_at is forgotten, so the next chunk leads.
    let outcome = coalescer.handle("agent-1", assistant("fresh"), 0);
    assert_eq!(outcome.flushes, [assistant_flush("agent-1", "fresh")]);
}

#[test]
fn stale_deadline_cannot_flush_reused_agent_id() {
    // TS "stale timers cannot flush reused agent ids": after discard + reuse,
    // the old buffer's timer callback must not flush the new buffer. Here the
    // discarded deadline simply no longer exists, and the new buffer leads.
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("old"), 0);
    coalescer.flush_and_discard("agent-1", 0);

    let outcome = coalescer.handle("agent-1", assistant("new"), 0);
    assert_eq!(outcome.flushes, [assistant_flush("agent-1", "new")]);

    // No ghost flush of the new chunk at the old deadline, and a manual
    // flush finds nothing left.
    assert!(coalescer.tick(60).is_empty());
    assert!(coalescer.flush_for("agent-1", 60).is_empty());
}

#[test]
fn preserves_first_chunk_item_shape_and_replaces_only_text_on_collapse() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle(
        "agent-1",
        event(
            json!({"type": "assistant_message", "text": "he", "futureOptionalField": {"preserved": true}}),
            "codex",
            None,
        ),
        0,
    );
    coalescer.handle("agent-1", assistant("llo"), 0);

    assert_eq!(
        coalescer.tick(60),
        [flush(
            "agent-1",
            json!({"type": "assistant_message", "text": "hello", "futureOptionalField": {"preserved": true}}),
            "codex",
            None,
        )]
    );
}

#[test]
fn coalesces_tool_call_updates_by_call_id_with_latest_snapshot_winning() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    assert!(
        coalescer
            .handle("agent-1", tool_call("tool-1", "running", "first"), 0)
            .consumed
    );
    assert!(
        coalescer
            .handle("agent-1", tool_call("tool-1", "running", "second"), 0)
            .consumed
    );

    assert_eq!(
        coalescer.tick(60),
        [flush(
            "agent-1",
            json!({
                "type": "tool_call",
                "callId": "tool-1",
                "name": "shell",
                "status": "running",
                "error": null,
                "detail": {"type": "shell", "command": "printf ok", "output": "second", "exitCode": null},
            }),
            "codex",
            None,
        )]
    );
}

#[test]
fn coalesces_interleaved_tool_call_updates_independently_by_call_id() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", tool_call("tool-1", "running", "one-a"), 0);
    coalescer.handle("agent-1", tool_call("tool-2", "running", "two-a"), 0);
    coalescer.handle("agent-1", tool_call("tool-1", "running", "one-b"), 0);
    coalescer.handle("agent-1", tool_call("tool-2", "running", "two-b"), 0);

    let items: Vec<Value> = coalescer
        .tick(60)
        .into_iter()
        .map(|flush| flush.item)
        .collect();
    assert_eq!(
        items,
        [
            json!({
                "type": "tool_call", "callId": "tool-1", "name": "shell",
                "status": "running", "error": null,
                "detail": {"type": "shell", "command": "printf ok", "output": "one-b", "exitCode": null},
            }),
            json!({
                "type": "tool_call", "callId": "tool-2", "name": "shell",
                "status": "running", "error": null,
                "detail": {"type": "shell", "command": "printf ok", "output": "two-b", "exitCode": null},
            }),
        ]
    );
}

#[test]
fn terminal_tool_call_statuses_flush_immediately() {
    for status in ["completed", "failed", "canceled"] {
        let mut coalescer = AgentStreamCoalescer::default();
        prime_leading_edge(&mut coalescer, "agent-1");

        coalescer.handle("agent-1", tool_call("tool-1", "running", "running"), 0);
        // The running update is still pending; the terminal update merges
        // into it and flushes the whole buffer now.
        let outcome = coalescer.handle("agent-1", tool_call("tool-1", status, "done"), 0);
        assert!(outcome.consumed);
        assert_eq!(outcome.flushes.len(), 1, "status {status}");
        assert_eq!(outcome.flushes[0].item["status"], json!(status));
        assert_eq!(outcome.flushes[0].item["detail"]["output"], json!("done"));
        // The terminal flush cleared the deadline: nothing fires later.
        assert!(coalescer.tick(60).is_empty(), "status {status}");
    }
}

#[test]
fn terminal_tool_call_flushes_pending_text_with_it() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("a"), 0);
    coalescer.handle("agent-1", tool_call("tool-1", "running", "running"), 0);
    let outcome = coalescer.handle("agent-1", tool_call("tool-1", "completed", "done"), 0);

    let items: Vec<Value> = outcome
        .flushes
        .into_iter()
        .map(|flush| flush.item)
        .collect();
    assert_eq!(
        items,
        [
            json!({"type": "assistant_message", "text": "a"}),
            json!({
                "type": "tool_call", "callId": "tool-1", "name": "shell",
                "status": "completed", "error": null,
                "detail": {"type": "shell", "command": "printf ok", "output": "done", "exitCode": 0},
            }),
        ]
    );
}

#[test]
fn keeps_known_tool_call_detail_when_later_update_in_window_has_unknown_detail() {
    // TS "keeps a known tool call detail when a later update ... has none":
    // the merge (already ported) keeps the labeled sub_agent detail while
    // taking the incoming name/status; the terminal status flushes it.
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle(
        "agent-1",
        event(
            json!({
                "type": "tool_call", "callId": "agent-call", "name": "Task",
                "status": "running", "error": null,
                "detail": {
                    "type": "sub_agent", "subAgentType": "general-purpose",
                    "description": "List files", "log": "", "actions": [],
                },
            }),
            "codex",
            None,
        ),
        0,
    );
    let outcome = coalescer.handle(
        "agent-1",
        event(
            json!({
                "type": "tool_call", "callId": "agent-call", "name": "Agent",
                "status": "completed", "error": null,
                "detail": {"type": "unknown", "input": {"description": "List files"}, "output": null},
            }),
            "codex",
            None,
        ),
        0,
    );

    assert_eq!(
        outcome.flushes,
        [flush(
            "agent-1",
            json!({
                "type": "tool_call", "callId": "agent-call", "name": "Agent",
                "status": "completed", "error": null,
                "detail": {
                    "type": "sub_agent", "subAgentType": "general-purpose",
                    "description": "List files", "log": "", "actions": [],
                },
            }),
            "codex",
            None,
        )]
    );
}

#[test]
fn preserves_mixed_text_and_tool_call_arrival_order_within_a_flush() {
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("a"), 0);
    coalescer.handle("agent-1", tool_call("tool-1", "running", "running"), 0);
    coalescer.handle("agent-1", reasoning("r"), 0);
    coalescer.handle("agent-1", tool_call("tool-1", "running", "latest"), 0);
    coalescer.handle("agent-1", assistant("b"), 0);

    let items: Vec<Value> = coalescer
        .tick(60)
        .into_iter()
        .map(|flush| flush.item)
        .collect();
    assert_eq!(
        items,
        [
            json!({"type": "assistant_message", "text": "a"}),
            json!({
                "type": "tool_call", "callId": "tool-1", "name": "shell",
                "status": "running", "error": null,
                "detail": {"type": "shell", "command": "printf ok", "output": "latest", "exitCode": null},
            }),
            json!({"type": "reasoning", "text": "r"}),
            json!({"type": "assistant_message", "text": "b"}),
        ]
    );
}

#[test]
fn chunks_after_trailing_flush_lead_again_from_the_flush_stamp() {
    // The trailing flush is stamped at its deadline (t=60), so a chunk at
    // t=119 is inside the next window (scheduled to 179) while a chunk at
    // t=120 leads. Mirrors the TS "b burst gets no leading flush of its own".
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("a"), 0);
    assert_eq!(coalescer.tick(60), [assistant_flush("agent-1", "a")]);

    let outcome = coalescer.handle("agent-1", assistant("b"), 119);
    assert!(outcome.flushes.is_empty());
    assert_eq!(coalescer.tick(179), [assistant_flush("agent-1", "b")]);

    let outcome = coalescer.handle("agent-1", assistant("c"), 239);
    assert_eq!(outcome.flushes, [assistant_flush("agent-1", "c")]);
}

#[test]
fn handle_flushes_due_trailing_window_before_appending() {
    // An event arriving exactly at the deadline sees the expired window
    // flushed first (timer-callback-before-event order). The trailing flush
    // stamps last_flush_at = 60, so the new chunk — arriving at t=60 — is
    // inside the next window and is scheduled (deadline 120), not leading:
    // elapsed (0) < window. It leads only once the window has fully elapsed.
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("early"), 0);
    let outcome = coalescer.handle("agent-1", assistant("late"), 60);

    assert_eq!(outcome.flushes, [assistant_flush("agent-1", "early")]);
    assert!(coalescer.tick(119).is_empty());
    assert_eq!(coalescer.tick(120), [assistant_flush("agent-1", "late")]);
}

#[test]
fn reentrant_flush_is_unrepresentable_and_entries_drain_first() {
    // TS "chunks appended during onFlush use a later buffer": entries are
    // drained before emission, and the `flushing` guard makes a nested
    // flushBuffer a no-op while emission is in flight. In this port flushes
    // are return values under `&mut self`, so a re-entrant handle during
    // emission cannot be expressed. What IS preserved and asserted here:
    // the drained batch is final — later chunks start a fresh buffer batch
    // and are never merged into an already-returned flush.
    let mut coalescer = AgentStreamCoalescer::default();
    prime_leading_edge(&mut coalescer, "agent-1");

    coalescer.handle("agent-1", assistant("first"), 0);
    let drained = coalescer.flush_for("agent-1", 0);
    assert_eq!(drained, [assistant_flush("agent-1", "first")]);

    // Inside the window opened by the t=0 flush stamp: buffered, not merged
    // into the drained "first" batch.
    let outcome = coalescer.handle("agent-1", assistant("second"), 0);
    assert!(outcome.flushes.is_empty());
    assert_eq!(coalescer.tick(60), [assistant_flush("agent-1", "second")]);
}
