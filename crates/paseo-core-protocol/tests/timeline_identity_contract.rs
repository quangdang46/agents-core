//! Native contract tests for `timeline_identity`, mirroring
//! `packages/protocol/src/timeline-identity.test.ts`.

use paseo_core_protocol::timeline_identity::timeline_item_identity;
use serde_json::json;

#[test]
fn uses_tool_call_ids_and_plugin_scoped_ids() {
    assert_eq!(
        timeline_item_identity(&json!({"type": "tool_call", "callId": "call-1", "name": "read"}))
            .as_deref(),
        Some("call-1")
    );
    assert_eq!(
        timeline_item_identity(&json!({"type": "plugin", "id": "row-1", "pluginId": "review"}))
            .as_deref(),
        Some("review/row-1")
    );
    assert_eq!(
        timeline_item_identity(&json!({"type": "reasoning", "text": "hi"})),
        None
    );
}

#[test]
fn missing_fields_match_ts_template_semantics() {
    // tool_call without callId returns `item.callId` (undefined in JS,
    // surfaced as None here and as `undefined` by the napi binding).
    assert_eq!(timeline_item_identity(&json!({"type": "tool_call"})), None);
    // plugin rows interpolate both fields, so a missing field reads
    // "undefined" exactly like the TS template literal.
    assert_eq!(
        timeline_item_identity(&json!({"type": "plugin", "id": "r"})).as_deref(),
        Some("undefined/r")
    );
    assert_eq!(
        timeline_item_identity(&json!({"type": "plugin", "pluginId": "p"})).as_deref(),
        Some("p/undefined")
    );
    assert_eq!(
        timeline_item_identity(&json!({"type": "plugin"})).as_deref(),
        Some("undefined/undefined")
    );
    assert_eq!(timeline_item_identity(&json!({})), None);
    assert_eq!(timeline_item_identity(&json!(null)), None);
}
