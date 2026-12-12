//! Pure restore-policy helpers from `packages/server/src/terminal/terminal-restore.ts`.
//! Socket delivery/ChunkedTransport stay TS-side.

use serde_json::{json, Value};

pub const MAX_TERMINAL_OUTPUT_FRAME_BYTES: i64 = 256 * 1024;
pub const MAX_CLIENT_BUFFERED_BYTES: i64 = 4 * 1024 * 1024;
const DEFAULT_VISIBLE_RESTORE_SCROLLBACK_LINES: i64 = 200;
const MAX_VISIBLE_RESTORE_SCROLLBACK_LINES: i64 = 500;

pub fn resolve_restore_after_output_overflow(restore: Option<&Value>) -> Value {
    let scrollback = restore
        .and_then(|r| r.get("scrollbackLines"))
        .and_then(Value::as_i64)
        .unwrap_or(MAX_VISIBLE_RESTORE_SCROLLBACK_LINES);
    json!({
        "mode": "visible-snapshot",
        "scrollbackLines": scrollback.min(MAX_VISIBLE_RESTORE_SCROLLBACK_LINES),
    })
}

pub fn resolve_terminal_restore_snapshot_options(restore: &Value, chunked: bool) -> Option<Value> {
    let mode = restore.get("mode").and_then(Value::as_str).unwrap_or("");
    if mode == "live" {
        return Some(Value::Null); // explicit null means "live" (caller treats null as null)
    }
    if mode == "full-snapshot" {
        if chunked {
            let mut o = serde_json::Map::new();
            if let Some(v) = restore.get("scrollbackLines") {
                if !v.is_null() {
                    o.insert("scrollbackLines".to_string(), v.clone());
                }
            }
            return Some(Value::Object(o));
        }
        return None; // undefined in TS
    }
    let scrollback = restore
        .get("scrollbackLines")
        .and_then(Value::as_i64)
        .unwrap_or(DEFAULT_VISIBLE_RESTORE_SCROLLBACK_LINES);
    let capped = if chunked {
        scrollback
    } else {
        scrollback.min(MAX_VISIBLE_RESTORE_SCROLLBACK_LINES)
    };
    Some(json!({"scrollbackLines": capped}))
}
