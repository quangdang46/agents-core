//! Port of `packages/server/src/server/agent/agent-metrics.ts`.
//!
//! `slice(0, 256)` is UTF-16 based; a cut inside an astral char drops the
//! lone high surrogate (Rust strings cannot carry it — same policy as
//! `activity_curator`).

use serde_json::{json, Map, Value};

pub const MAX_METRICS: usize = 32;
pub const MAX_TEXT_LENGTH: usize = 256;

const TONES: [&str; 4] = ["default", "ok", "warning", "danger"];

fn slice_utf16(s: &str, max_units: usize) -> String {
    if agents_kernel_js::js_text::js_len(s) <= max_units {
        return s.to_string();
    }
    let mut units: Vec<u16> = s.encode_utf16().take(max_units).collect();
    if units.last().is_some_and(|u| (0xD800..=0xDBFF).contains(u)) {
        units.pop();
    }
    String::from_utf16_lossy(&units)
}

fn sanitize_metric(value: &Value) -> Option<Value> {
    let obj = value.as_object()?;
    let label = obj.get("label").and_then(Value::as_str)?;
    if label.is_empty() {
        return None;
    }
    let text = obj.get("value").and_then(Value::as_str)?;
    let mut metric = Map::new();
    metric.insert(
        "label".to_string(),
        Value::String(slice_utf16(label, MAX_TEXT_LENGTH)),
    );
    metric.insert(
        "value".to_string(),
        Value::String(slice_utf16(text, MAX_TEXT_LENGTH)),
    );
    if let Some(tone) = obj.get("tone").and_then(Value::as_str) {
        if TONES.contains(&tone) {
            metric.insert("tone".to_string(), Value::String(tone.to_string()));
        }
    }
    Some(Value::Object(metric))
}

/// `sanitizeAgentMetrics`.
pub fn sanitize_agent_metrics(value: &Value) -> Vec<Value> {
    let Some(entries) = value.as_array() else {
        return Vec::new();
    };
    let mut metrics = Vec::new();
    for entry in entries {
        if let Some(metric) = sanitize_metric(entry) {
            metrics.push(metric);
        }
        if metrics.len() == MAX_METRICS {
            break;
        }
    }
    metrics
}

/// `withModelMetric`: prepends a Model metric unless the model is
/// null/empty or a metric labeled "model" (case-insensitive) exists.
pub fn with_model_metric(metrics: &[Value], model: Option<&str>) -> Vec<Value> {
    let model = match model {
        Some(m) if !m.is_empty() => m,
        _ => return metrics.to_vec(),
    };
    let has_model = metrics.iter().any(|metric| {
        metric
            .get("label")
            .and_then(Value::as_str)
            .is_some_and(|label| label.to_lowercase() == "model")
    });
    if has_model {
        return metrics.to_vec();
    }
    let mut out = vec![json!({"label": "Model", "value": model})];
    out.extend(metrics.iter().cloned());
    out
}
