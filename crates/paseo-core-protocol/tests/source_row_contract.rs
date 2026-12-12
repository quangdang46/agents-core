use paseo_core_protocol::source_row::{build_source_row_json, TimelineEntryInput};
use serde_json::json;

fn base_entry() -> TimelineEntryInput {
    TimelineEntryInput {
        item: json!({"type":"assistant_message","text":"hi"}),
        provider: None,
        timestamp: None,
        turn_id: None,
        provider_message_id: None,
        provider_prompt_text: None,
        rejected: false,
        turn_metrics: None,
    }
}

#[test]
fn uses_fallback_timestamp_and_sets_seq() {
    let row = build_source_row_json(&base_entry(), 7, "2026-01-01T00:00:00.000Z");
    assert_eq!(
        row,
        json!({
            "seq": 7,
            "timestamp": "2026-01-01T00:00:00.000Z",
            "item": {"type":"assistant_message","text":"hi"}
        })
    );
}

#[test]
fn entry_timestamp_overrides_fallback() {
    let mut entry = base_entry();
    entry.timestamp = Some("2026-02-01T00:00:00.000Z".to_string());
    let row = build_source_row_json(&entry, 1, "2026-01-01T00:00:00.000Z");
    assert_eq!(row["timestamp"], json!("2026-02-01T00:00:00.000Z"));
}

#[test]
fn includes_optional_identity_fields_when_present() {
    let mut entry = base_entry();
    entry.provider = Some("claude".to_string());
    entry.turn_id = Some("turn-1".to_string());
    entry.provider_message_id = Some("pm-1".to_string());
    let row = build_source_row_json(&entry, 2, "t");
    assert_eq!(row["provider"], json!("claude"));
    assert_eq!(row["turnId"], json!("turn-1"));
    assert_eq!(row["providerMessageId"], json!("pm-1"));
    assert!(row.get("providerPromptText").is_none());
    assert!(row.get("rejected").is_none());
    assert!(row.get("turnMetrics").is_none());
}

#[test]
fn provider_prompt_text_included_when_defined_even_if_empty() {
    let mut entry = base_entry();
    entry.provider_prompt_text = Some(String::new());
    let row = build_source_row_json(&entry, 3, "t");
    assert_eq!(row["providerPromptText"], json!(""));
}

#[test]
fn provider_prompt_text_omitted_when_undefined() {
    let row = build_source_row_json(&base_entry(), 3, "t");
    assert!(row.get("providerPromptText").is_none());
}

#[test]
fn rejected_included_only_when_true() {
    let mut entry = base_entry();
    entry.rejected = true;
    let row = build_source_row_json(&entry, 4, "t");
    assert_eq!(row["rejected"], json!(true));

    let row_false = build_source_row_json(&base_entry(), 4, "t");
    assert!(row_false.get("rejected").is_none());
}

#[test]
fn turn_metrics_included_when_present() {
    let mut entry = base_entry();
    entry.turn_metrics = Some(json!([{"name":"tokens","value":12}]));
    let row = build_source_row_json(&entry, 5, "t");
    assert_eq!(row["turnMetrics"], json!([{"name":"tokens","value":12}]));

    // empty array is truthy in JS and should be included when present
    let mut empty = base_entry();
    empty.turn_metrics = Some(json!([]));
    let row_empty = build_source_row_json(&empty, 6, "t");
    assert_eq!(row_empty["turnMetrics"], json!([]));
}

#[test]
fn full_row_preserves_item_and_all_metadata() {
    let entry = TimelineEntryInput {
        item: json!({"type":"user_message","text":"hello","messageId":"m1"}),
        provider: Some("codex".to_string()),
        timestamp: Some("2026-03-01T12:00:00Z".to_string()),
        turn_id: Some("turn-9".to_string()),
        provider_message_id: Some("pm-9".to_string()),
        provider_prompt_text: Some("rendered prompt".to_string()),
        rejected: false,
        turn_metrics: Some(json!([{"kind":"latency_ms","value":42}])),
    };
    let row = build_source_row_json(&entry, 99, "fallback");
    assert_eq!(
        row,
        json!({
            "seq": 99,
            "timestamp": "2026-03-01T12:00:00Z",
            "item": {"type":"user_message","text":"hello","messageId":"m1"},
            "provider": "codex",
            "turnId": "turn-9",
            "providerMessageId": "pm-9",
            "providerPromptText": "rendered prompt",
            "turnMetrics": [{"kind":"latency_ms","value":42}]
        })
    );
}

#[test]
fn empty_strings_for_truthy_identity_fields_are_omitted_like_ts() {
    let mut entry = base_entry();
    entry.provider = Some(String::new());
    entry.turn_id = Some(String::new());
    entry.provider_message_id = Some(String::new());
    let row = build_source_row_json(&entry, 1, "t");
    assert!(row.get("provider").is_none());
    assert!(row.get("turnId").is_none());
    assert!(row.get("providerMessageId").is_none());
}
