//! Pure CLI output helpers (`packages/cli/src/output/quiet.ts`, `render-async.ts`, `render.ts` subset).
//!
//! `quiet.ts` is a one-field extraction; the full render dispatch lazy-loads yaml/table/chalk and
//! is not ported. Here: `getId` stringification and quiet join, formatHumanError.

use serde_json::Value;

pub fn get_id(item: &Value, id_field: &Value, computed: Option<String>) -> String {
    if let Some(s) = computed {
        return s;
    }
    let v = item
        .as_object()
        .and_then(|o| id_field.as_str().and_then(|k| o.get(k)))
        .cloned()
        .unwrap_or(Value::Null);
    agents_kernel_js::js_text::js_value_to_string(&v)
}

pub fn render_quiet_single(item: &Value, id_field: &Value, computed: Option<String>) -> String {
    get_id(item, id_field, computed)
}

pub fn render_quiet_list(items: &[Value], id_field: &Value) -> String {
    items
        .iter()
        .map(|item| get_id(item, id_field, None))
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn format_human_error(prefix: &str, message: &str, details: Option<&str>) -> String {
    match details {
        Some(d) if !d.is_empty() => format!("{prefix}{message}\n{d}"),
        _ => format!("{prefix}{message}"),
    }
}

pub const DEFAULT_FORMAT: &str = "table";
