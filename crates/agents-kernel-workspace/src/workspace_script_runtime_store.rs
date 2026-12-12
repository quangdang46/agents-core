//! Port of pure state logic from `packages/server/src/server/workspace-script-runtime-store.ts`.
//! No IO/timers; deterministic. Subscriber side effects stay TS.

use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

fn key(workspace_id: &str, script_name: &str) -> String {
    format!("{workspace_id}::{script_name}")
}

fn entries(state: &Value) -> &Map<String, Value> {
    state
        .get("entries")
        .and_then(Value::as_object)
        .map(|m| m)
        .unwrap_or_else(|| {
            // empty static not possible; callers handle
            panic!("state.entries missing")
        })
}

fn entries_or_empty(state: &Value) -> Map<String, Value> {
    state
        .get("entries")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}
fn by_ws(state: &Value) -> Map<String, Value> {
    state
        .get("byWorkspace")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}

fn set_entry_obj(state: &mut Value, k: &str, v: Value) {
    if !state.get("entries").map(|x| x.is_object()).unwrap_or(false) {
        state["entries"] = json!({});
    }
    state["entries"][k] = v;
}
fn remove_entry_obj(state: &mut Value, k: &str) {
    if let Some(m) = state.get_mut("entries").and_then(|x| x.as_object_mut()) {
        m.remove(k);
    }
}

pub fn empty_state() -> Value {
    json!({"entries": {}, "byWorkspace": {}})
}

pub fn get(state: &Value, workspace_id: &str, script_name: &str) -> Value {
    let k = key(workspace_id, script_name);
    state
        .get("entries")
        .and_then(|e| e.get(&k))
        .cloned()
        .unwrap_or(Value::Null)
}

pub fn set(state: &Value, entry: &Value) -> Value {
    let mut next = state.clone();
    let workspace_id = entry
        .get("workspaceId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let script_name = entry
        .get("scriptName")
        .and_then(Value::as_str)
        .unwrap_or("");
    let entry_key = key(workspace_id, script_name);
    // remove previous from byWorkspace index if replaced (same key means same workspace/script)
    let previous_exists = next
        .get("entries")
        .and_then(|e| e.get(&entry_key))
        .is_some();
    if previous_exists {
        remove_from_index(&mut next, workspace_id, script_name);
    }
    if !next.get("entries").map(|x| x.is_object()).unwrap_or(false) {
        next["entries"] = json!({});
    }
    if !next
        .get("byWorkspace")
        .map(|x| x.is_object())
        .unwrap_or(false)
    {
        next["byWorkspace"] = json!({});
    }
    next["entries"][entry_key] = entry.clone();
    add_to_index(&mut next, workspace_id, script_name);
    next
}

fn add_to_index(state: &mut Value, workspace_id: &str, script_name: &str) {
    let arr = state["byWorkspace"]
        .get(workspace_id)
        .and_then(Value::as_array)
        .cloned();
    let mut names: Vec<String> = arr
        .unwrap_or_default()
        .into_iter()
        .filter_map(|v| v.as_str().map(|s| s.to_string()))
        .collect();
    if !names.iter().any(|n| n == script_name) {
        names.push(script_name.to_string());
    }
    names.sort();
    state["byWorkspace"][workspace_id] =
        Value::Array(names.into_iter().map(Value::String).collect());
}
fn remove_from_index(state: &mut Value, workspace_id: &str, script_name: &str) {
    let arr = state["byWorkspace"]
        .get(workspace_id)
        .and_then(Value::as_array)
        .cloned();
    if let Some(arr) = arr {
        let mut names: Vec<String> = arr
            .into_iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .filter(|n| n != script_name)
            .collect();
        names.sort();
        if names.is_empty() {
            if let Some(m) = state.get_mut("byWorkspace").and_then(|x| x.as_object_mut()) {
                m.remove(workspace_id);
            }
        } else {
            state["byWorkspace"][workspace_id] =
                Value::Array(names.into_iter().map(Value::String).collect());
        }
    }
}

pub fn remove(state: &Value, workspace_id: &str, script_name: &str) -> Value {
    let mut next = state.clone();
    let entry_key = key(workspace_id, script_name);
    let exists = next
        .get("entries")
        .and_then(|e| e.get(&entry_key))
        .is_some();
    if !exists {
        return next;
    }
    if let Some(m) = next.get_mut("entries").and_then(|x| x.as_object_mut()) {
        m.remove(&entry_key);
    }
    remove_from_index(&mut next, workspace_id, script_name);
    next
}

pub fn list_for_workspace(state: &Value, workspace_id: &str) -> Vec<Value> {
    let names = state
        .get("byWorkspace")
        .and_then(|b| b.get(workspace_id))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::new();
    for n in names {
        if let Some(name) = n.as_str() {
            let k = key(workspace_id, name);
            if let Some(entry) = state.get("entries").and_then(|e| e.get(&k)) {
                out.push(entry.clone());
            }
        }
    }
    out
}

pub fn list_running_services(state: &Value) -> Vec<Value> {
    let mut out = Vec::new();
    if let Some(m) = state.get("entries").and_then(Value::as_object) {
        let mut keys: Vec<&String> = m.keys().collect();
        keys.sort();
        for k in keys {
            let e = &m[k];
            let is_running = e.get("type").and_then(Value::as_str) == Some("service")
                && e.get("lifecycle").and_then(Value::as_str) == Some("running")
                && e.get("port")
                    .and_then(Value::as_i64)
                    .map(|p| p > 0)
                    .unwrap_or(false);
            if is_running {
                out.push(e.clone());
            }
        }
    }
    out
}

pub fn remove_for_workspace(state: &Value, workspace_id: &str) -> Value {
    let mut next = state.clone();
    let names = state
        .get("byWorkspace")
        .and_then(|b| b.get(workspace_id))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for n in names {
        if let Some(name) = n.as_str() {
            let k = key(workspace_id, name);
            if let Some(m) = next.get_mut("entries").and_then(|x| x.as_object_mut()) {
                m.remove(&k);
            }
        }
    }
    if let Some(m) = next.get_mut("byWorkspace").and_then(|x| x.as_object_mut()) {
        m.remove(workspace_id);
    }
    next
}

pub fn is_running(state: &Value, workspace_id: &str, script_name: &str) -> bool {
    get(state, workspace_id, script_name)
        .get("lifecycle")
        .and_then(Value::as_str)
        == Some("running")
}
