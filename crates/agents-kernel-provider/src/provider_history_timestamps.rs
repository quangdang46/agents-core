//! Port of `packages/server/src/server/agent/provider-history-timestamps.ts`.
//!
//! String inputs keep the trimmed string when `Date.parse` accepts it
//! (see [`agents_kernel_js::js_date`] for the ISO-subset grammar). Numeric inputs are
//! seconds at or below 1e12 and milliseconds above it.

use agents_kernel_js::js_date::{js_date_parse, js_date_to_iso};
use agents_kernel_js::js_text::js_trim;

/// `normalizeProviderReplayTimestamp` over a JSON input (string | number |
/// anything else).
pub fn normalize_provider_replay_timestamp(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(text) => {
            let timestamp = js_trim(text);
            if timestamp.is_empty() || js_date_parse(timestamp).is_none() {
                return None;
            }
            Some(timestamp.to_string())
        }
        serde_json::Value::Number(number) => {
            let value = number.as_f64()?;
            if !value.is_finite() {
                return None;
            }
            let timestamp_ms = if value > 1_000_000_000_000.0 {
                value
            } else {
                value * 1000.0
            };
            js_date_to_iso(timestamp_ms)
        }
        _ => None,
    }
}
