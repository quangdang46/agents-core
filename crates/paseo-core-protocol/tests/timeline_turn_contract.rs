//! Native contract tests for `timeline_turn`, mirroring
//! `packages/protocol/src/timeline-turn.test.ts`.

use paseo_core_protocol::timeline_turn::{continues_timeline_turn, is_timeline_turn_trigger};

#[test]
fn delivered_prompt_tools_are_triggers() {
    for name in [
        "heartbeat",
        "agent_message",
        "agent_finished",
        "agent_errored",
        "agent_needs_permission",
        "agent_closed",
    ] {
        assert!(is_timeline_turn_trigger("tool_call", Some(name)), "{name}");
    }
}

#[test]
fn ordinary_items_are_not_triggers() {
    assert!(!is_timeline_turn_trigger("tool_call", Some("Bash")));
    assert!(!is_timeline_turn_trigger("tool_call", None));
    assert!(is_timeline_turn_trigger("user_message", None));
    assert!(is_timeline_turn_trigger("provider_switch", None));
    assert!(!is_timeline_turn_trigger("assistant_message", None));
    // Name only counts on tool_call items.
    assert!(!is_timeline_turn_trigger("reasoning", Some("heartbeat")));
}

#[test]
fn continuation_prefers_canonical_ids() {
    assert!(continues_timeline_turn(Some("t1"), Some("t1"), true));
    assert!(!continues_timeline_turn(Some("t1"), Some("t2"), false));
    // Either id missing: the trigger flag alone decides.
    assert!(!continues_timeline_turn(Some("t1"), None, true));
    assert!(continues_timeline_turn(Some("t1"), None, false));
    assert!(!continues_timeline_turn(None, Some("t2"), true));
    assert!(continues_timeline_turn(None, Some("t2"), false));
    assert!(!continues_timeline_turn(None, None, true));
    assert!(continues_timeline_turn(None, None, false));
    // Empty string is present, not absent.
    assert!(continues_timeline_turn(Some(""), Some(""), true));
    assert!(!continues_timeline_turn(Some(""), None, true));
}
