//! Port of `packages/server/src/server/agent/timeline/internal/source-row.ts`.
//!
//! `build_source_row` is a pure timeline primitive: it assigns the sequence number
//! and timestamp fallback, then carries through optional metadata fields only when
//! they are present in the same way as the TS implementation.
//!
//! Truthiness/definedness matches TS:
//! - `provider` / `turnId` / `providerMessageId`: included when truthy.
//! - `providerPromptText`: included when `!== undefined` (empty string is kept).
//! - `rejected`: included as `true` only when truthy.
//! - `turnMetrics`: included when truthy (defined; empty arrays are truthy in JS).
//!
//! `item` and `turn_metrics` are opaque JSON values because the timeline item union
//! is large and not ported here; the function's behavior is only field selection.

use serde_json::Value;

#[derive(Clone, Debug, PartialEq)]
pub struct TimelineEntryInput {
    pub item: Value,
    pub provider: Option<String>,
    pub timestamp: Option<String>,
    pub turn_id: Option<String>,
    pub provider_message_id: Option<String>,
    /// Present when the TS value is `!== undefined` (including empty string).
    pub provider_prompt_text: Option<String>,
    /// TS includes `rejected: true` only when `entry.rejected` is truthy.
    pub rejected: bool,
    /// Present when the TS value is truthy (defined). Empty arrays are truthy in JS.
    pub turn_metrics: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AgentTimelineRow {
    pub seq: i64,
    pub timestamp: String,
    pub item: Value,
    pub provider: Option<String>,
    pub turn_id: Option<String>,
    pub provider_message_id: Option<String>,
    pub provider_prompt_text: Option<String>,
    pub rejected: bool,
    pub turn_metrics: Option<Value>,
}

/// The source row an entry commits as, at `seq`.
pub fn build_source_row(entry: &TimelineEntryInput, seq: i64, timestamp: &str) -> AgentTimelineRow {
    AgentTimelineRow {
        seq,
        timestamp: entry
            .timestamp
            .clone()
            .unwrap_or_else(|| timestamp.to_string()),
        item: entry.item.clone(),
        provider: entry.provider.clone().filter(|s| !s.is_empty()),
        turn_id: entry.turn_id.clone().filter(|s| !s.is_empty()),
        provider_message_id: entry.provider_message_id.clone().filter(|s| !s.is_empty()),
        // !== undefined semantics: Some("") is kept.
        provider_prompt_text: entry.provider_prompt_text.clone(),
        rejected: entry.rejected,
        turn_metrics: entry.turn_metrics.clone(),
    }
}

/// JSON shape compatible with the TS `AgentTimelineRow` contract test vectors.
/// Optional fields are omitted when absent, matching JS object-literal spread.
pub fn build_source_row_json(entry: &TimelineEntryInput, seq: i64, timestamp: &str) -> Value {
    let row = build_source_row(entry, seq, timestamp);
    let mut obj = serde_json::Map::new();
    obj.insert("seq".to_string(), Value::from(row.seq));
    obj.insert("timestamp".to_string(), Value::String(row.timestamp));
    obj.insert("item".to_string(), row.item);
    if let Some(provider) = row.provider {
        obj.insert("provider".to_string(), Value::String(provider));
    }
    if let Some(turn_id) = row.turn_id {
        obj.insert("turnId".to_string(), Value::String(turn_id));
    }
    if let Some(provider_message_id) = row.provider_message_id {
        obj.insert(
            "providerMessageId".to_string(),
            Value::String(provider_message_id),
        );
    }
    if let Some(provider_prompt_text) = row.provider_prompt_text {
        obj.insert(
            "providerPromptText".to_string(),
            Value::String(provider_prompt_text),
        );
    }
    if row.rejected {
        obj.insert("rejected".to_string(), Value::Bool(true));
    }
    if let Some(turn_metrics) = row.turn_metrics {
        obj.insert("turnMetrics".to_string(), turn_metrics);
    }
    Value::Object(obj)
}

impl TimelineEntryInput {
    pub fn new(item: Value) -> Self {
        Self {
            item,
            provider: None,
            timestamp: None,
            turn_id: None,
            provider_message_id: None,
            provider_prompt_text: None,
            rejected: false,
            turn_metrics: None,
        }
    }

    pub fn with_turn(item: Value, turn_id: &str, timestamp: &str) -> Self {
        Self {
            item,
            provider: None,
            timestamp: Some(timestamp.to_string()),
            turn_id: Some(turn_id.to_string()),
            provider_message_id: None,
            provider_prompt_text: None,
            rejected: false,
            turn_metrics: None,
        }
    }
}
