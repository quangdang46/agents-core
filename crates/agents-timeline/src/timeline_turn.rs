//! Port of `packages/protocol/src/timeline-turn.ts`.
//!
//! Distinct from `timeline_projection::continues_projected_turn`, which
//! folds projected rows; this unit compares bare turn ids and classifies
//! raw timeline items as turn triggers.

/// Tool names the daemon projects from prompts it delivered (schedules,
/// messages, notifications); each starts a visible turn.
const DELIVERED_PROMPT_TOOL_NAMES: [&str; 6] = [
    "heartbeat",
    "agent_message",
    "agent_finished",
    "agent_errored",
    "agent_needs_permission",
    "agent_closed",
];

/// `continuesTimelineTurn`: when both ids are present they decide; with a
/// missing id, missing history cannot be recovered, so only a non-trigger
/// row continues the turn.
pub fn continues_timeline_turn(
    previous_turn_id: Option<&str>,
    next_turn_id: Option<&str>,
    next_is_trigger: bool,
) -> bool {
    if let (Some(previous), Some(next)) = (previous_turn_id, next_turn_id) {
        return previous == next;
    }
    !next_is_trigger
}

/// `isTimelineTurnTrigger` over the item's `type` and optional tool `name`.
pub fn is_timeline_turn_trigger(item_type: &str, name: Option<&str>) -> bool {
    item_type == "user_message"
        || item_type == "provider_switch"
        || (item_type == "tool_call"
            && name.is_some_and(|name| DELIVERED_PROMPT_TOOL_NAMES.contains(&name)))
}

/// Value-shaped adapter over [`is_timeline_turn_trigger`] for callers
/// holding opaque JSON items (projection, backend, curator).
pub fn is_timeline_turn_trigger_item(item: &serde_json::Value) -> bool {
    is_timeline_turn_trigger(
        item.get("type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(""),
        item.get("name").and_then(serde_json::Value::as_str),
    )
}
