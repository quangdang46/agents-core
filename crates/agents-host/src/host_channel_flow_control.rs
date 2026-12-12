//! Port of pure decision core from `packages/server/src/server/connected-hosts/flow-control.ts`.
//! Promise/async wiring stays TS; this models sequence/bytes/limits/ack/close transitions.

use serde_json::{json, Value};

pub fn empty_state() -> Value {
    json!({"sequence": 0, "bytes": 0, "closed": false, "pending": []})
}

fn pending(state: &Value) -> Vec<i64> {
    state
        .get("pending")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_i64).collect())
        .unwrap_or_default()
}

pub fn begin_send(state: &Value, bytes: i64) -> Value {
    let closed = state
        .get("closed")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if closed {
        return json!({"state": state, "ok": false, "error": "Host channel closed"});
    }
    let cur_bytes = state.get("bytes").and_then(Value::as_i64).unwrap_or(0);
    let p = pending(state);
    if cur_bytes + bytes > 32 * 1024 * 1024 || (p.len() as i64) >= 4096 {
        return json!({"state": state, "ok": false, "limit": true, "error": "Host channel output limit reached"});
    }
    let seq = state.get("sequence").and_then(Value::as_i64).unwrap_or(0) + 1;
    let mut next = state.clone();
    next["sequence"] = json!(seq);
    next["bytes"] = json!(cur_bytes + bytes);
    let mut np = p;
    np.push(seq);
    next["pending"] = Value::Array(np.into_iter().map(|n| json!(n)).collect());
    json!({"state": next, "ok": true, "sequence": seq})
}

pub fn finish_send(state: &Value, sequence: i64, bytes: i64) -> Value {
    let mut next = state.clone();
    let cur_bytes = state.get("bytes").and_then(Value::as_i64).unwrap_or(0);
    next["bytes"] = json!(cur_bytes - bytes);
    let np: Vec<i64> = pending(state)
        .into_iter()
        .filter(|n| *n != sequence)
        .collect();
    next["pending"] = Value::Array(np.into_iter().map(|n| json!(n)).collect());
    json!({"state": next})
}

pub fn acknowledge(state: &Value, sequence: i64) -> Value {
    // pure state keeps pending list; TS resolves promise. We report whether it existed.
    let exists = pending(state).iter().any(|n| *n == sequence);
    json!({"state": state.clone(), "found": exists})
}

pub fn close(state: &Value) -> Value {
    let mut next = state.clone();
    next["closed"] = json!(true);
    let p = pending(state);
    next["pending"] = json!([]);
    json!({"state": next, "rejected": p})
}
