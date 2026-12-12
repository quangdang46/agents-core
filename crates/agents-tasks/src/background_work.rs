//! Port of pure state logic from `packages/server/src/server/agent/background-work/index.ts`.
//! Seams: `randomUUID()` and daemon stop callbacks stay TS; caller passes `new_token`
//! and timestamps. Daemon storage lives in the JSON state (`daemon.<agent>.<itemId>.item`).

use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

const HEARTBEAT_PREFIX: &str = "heartbeat:";
const DAEMON_PREFIX: &str = "daemon:";
const PROVIDER_ESCAPE: &str = "provider:";

pub fn is_daemon_background_work_item_id(id: &str) -> bool {
    id.starts_with(HEARTBEAT_PREFIX) || id.starts_with(DAEMON_PREFIX)
}
fn daemon_item_id(namespace: &str, id: &str) -> String {
    if namespace == "heartbeat" {
        format!("{HEARTBEAT_PREFIX}{id}")
    } else {
        format!("{DAEMON_PREFIX}{namespace}:{id}")
    }
}
fn encode_provider_item_id(id: &str) -> String {
    if is_daemon_background_work_item_id(id) || id.starts_with(PROVIDER_ESCAPE) {
        format!("{PROVIDER_ESCAPE}{id}")
    } else {
        id.to_string()
    }
}
fn s(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str).map(|x| x.to_string())
}
fn b(v: Option<&Value>) -> Option<bool> {
    v.and_then(Value::as_bool)
}

fn make_item(
    id: String,
    kind: String,
    description: Option<String>,
    command: Option<String>,
    can_stop: Option<bool>,
    stop_token: Option<String>,
    started_at: String,
) -> Value {
    let mut m = Map::new();
    m.insert("id".into(), Value::String(id));
    m.insert("kind".into(), Value::String(kind));
    m.insert(
        "description".into(),
        description.map(Value::String).unwrap_or(Value::Null),
    );
    if let Some(c) = command {
        m.insert("command".into(), Value::String(c));
    }
    if can_stop == Some(true) {
        m.insert("canStop".into(), Value::Bool(true));
        if let Some(t) = stop_token {
            m.insert("stopToken".into(), Value::String(t));
        }
    }
    m.insert("startedAt".into(), Value::String(started_at));
    Value::Object(m)
}

fn provider_items(state: &Value, agent_id: &str) -> Vec<Value> {
    state
        .get("provider")
        .and_then(|p| p.get(agent_id))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}
fn daemon_map(state: &Value, agent_id: &str) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    if let Some(m) = state
        .get("daemon")
        .and_then(|d| d.get(agent_id))
        .and_then(Value::as_object)
    {
        for (k, v) in m {
            out.insert(k.clone(), v.clone());
        }
    }
    out
}
pub fn list(state: &Value, agent_id: &str) -> Vec<Value> {
    let mut items = provider_items(state, agent_id);
    for (_k, v) in daemon_map(state, agent_id) {
        if let Some(item) = v.get("item") {
            items.push(item.clone());
        }
    }
    items
}
fn set_provider(state: &mut Value, agent_id: &str, items: Vec<Value>) {
    if !state
        .get("provider")
        .map(|v| v.is_object())
        .unwrap_or(false)
    {
        state["provider"] = json!({});
    }
    state["provider"][agent_id] = Value::Array(items);
}
fn set_daemon_map(state: &mut Value, agent_id: &str, map: BTreeMap<String, Value>) {
    if !state.get("daemon").map(|v| v.is_object()).unwrap_or(false) {
        state["daemon"] = json!({});
    }
    if map.is_empty() {
        if let Some(d) = state.get_mut("daemon").and_then(|d| d.as_object_mut()) {
            d.remove(agent_id);
        }
    } else {
        let mut m = Map::new();
        for (k, v) in map {
            m.insert(k, v);
        }
        state["daemon"][agent_id] = Value::Object(m);
    }
}

pub fn apply(
    state: &Value,
    agent_id: &str,
    inputs: &Value,
    timestamp: &str,
    new_token: &str,
) -> Value {
    let mut next_state = state.clone();
    let previous = provider_items(state, agent_id);
    let has_previous = state
        .get("provider")
        .and_then(|p| p.get(agent_id))
        .is_some();
    let mut prev_by_id: BTreeMap<String, Value> = BTreeMap::new();
    for it in &previous {
        if let Some(id) = it.get("id").and_then(Value::as_str) {
            prev_by_id.insert(id.to_string(), it.clone());
        }
    }
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut next: Vec<Value> = Vec::new();
    let mut token_n: usize = 0;
    for input in inputs.as_array().cloned().unwrap_or_default() {
        let Some(o) = input.as_object() else {
            continue;
        };
        let Some(raw_id) = s(o.get("id")) else {
            continue;
        };
        let Some(kind) = s(o.get("kind")) else {
            continue;
        };
        let description = match o.get("description") {
            Some(Value::Null) | None => None,
            Some(v) => s(Some(v)),
        };
        let command = o
            .get("command")
            .and_then(|v| s(Some(v)))
            .filter(|x| !x.is_empty());
        let can_stop = b(o.get("canStop"));
        let id = encode_provider_item_id(&raw_id);
        if !seen.insert(id.clone()) {
            continue;
        }
        let prev = prev_by_id.get(&id);
        let (can_stop_v, stop_token) = if can_stop == Some(true) {
            let token = prev
                .and_then(|p| p.get("stopToken"))
                .and_then(Value::as_str)
                .map(|x| x.to_string())
                .unwrap_or_else(|| {
                    token_n += 1;
                    if token_n == 1 {
                        new_token.to_string()
                    } else {
                        format!("{new_token}-{token_n}")
                    }
                });
            (Some(true), Some(token))
        } else {
            (None, None)
        };
        let started_at = prev
            .and_then(|p| p.get("startedAt"))
            .and_then(Value::as_str)
            .unwrap_or(timestamp)
            .to_string();
        next.push(make_item(
            id,
            kind,
            description,
            command,
            can_stop_v,
            stop_token,
            started_at,
        ));
    }
    if has_previous && previous == next {
        return json!({"state": next_state, "result": Value::Null});
    }
    set_provider(&mut next_state, agent_id, next);
    json!({"state": next_state, "result": Value::Array(list(&next_state, agent_id))})
}

// Ported TS signature; grouping params would break the port map.
#[allow(clippy::too_many_arguments)]
pub fn set_daemon(
    state: &Value,
    agent_id: &str,
    namespace: &str,
    id: &str,
    kind: &str,
    description: Option<String>,
    started_at: &str,
    counts_as_running: bool,
    new_token: &str,
) -> Value {
    let mut next_state = state.clone();
    let item_id = daemon_item_id(namespace, id);
    let mut map = daemon_map(state, agent_id);
    let previous = map.get(&item_id).cloned();
    let prev_item = previous.as_ref().and_then(|v| v.get("item")).cloned();
    let prev_running = previous
        .as_ref()
        .and_then(|v| v.get("countsAsRunning"))
        .and_then(Value::as_bool);
    let token = prev_item
        .as_ref()
        .and_then(|it| it.get("stopToken"))
        .and_then(Value::as_str)
        .map(|x| x.to_string())
        .unwrap_or_else(|| new_token.to_string());
    let item = make_item(
        item_id.clone(),
        kind.to_string(),
        description,
        None,
        Some(true),
        Some(token),
        started_at.to_string(),
    );
    map.insert(
        item_id,
        json!({"item": item, "countsAsRunning": counts_as_running}),
    );
    set_daemon_map(&mut next_state, agent_id, map);
    if prev_running == Some(counts_as_running) {
        if let Some(pi) = &prev_item {
            if *pi == item {
                return json!({"state": next_state, "result": Value::Null});
            }
        }
    }
    json!({"state": next_state, "result": Value::Array(list(&next_state, agent_id))})
}

pub fn remove_daemon(state: &Value, agent_id: &str, namespace: &str, id: &str) -> Value {
    let mut next_state = state.clone();
    let item_id = daemon_item_id(namespace, id);
    let mut map = daemon_map(state, agent_id);
    if map.remove(&item_id).is_none() {
        return json!({"state": next_state, "result": Value::Null});
    }
    set_daemon_map(&mut next_state, agent_id, map);
    json!({"state": next_state, "result": Value::Array(list(&next_state, agent_id))})
}

pub fn authorize_provider_stop(
    state: &Value,
    agent_id: &str,
    item_id: &str,
    stop_token: &str,
) -> Value {
    for it in provider_items(state, agent_id) {
        if it.get("id").and_then(Value::as_str) == Some(item_id) {
            let can = it.get("canStop").and_then(Value::as_bool) == Some(true);
            let tok = it.get("stopToken").and_then(Value::as_str);
            if can && tok == Some(stop_token) {
                let stripped = item_id.strip_prefix(PROVIDER_ESCAPE).unwrap_or(item_id);
                return json!({"ok": true, "itemId": stripped});
            }
            break;
        }
    }
    json!({"ok": false, "error": "Background work is no longer available to stop"})
}

pub fn daemon_authorized(state: &Value, agent_id: &str, item_id: &str, stop_token: &str) -> bool {
    daemon_map(state, agent_id)
        .get(item_id)
        .and_then(|v| v.get("item"))
        .and_then(|it| it.get("stopToken"))
        .and_then(Value::as_str)
        .map(|t| t == stop_token)
        .unwrap_or(false)
}

pub fn clear(state: &Value, agent_id: &str) -> Value {
    let mut next_state = state.clone();
    let had = next_state
        .get("provider")
        .and_then(|p| p.get(agent_id))
        .is_some();
    if !had {
        return json!({"state": next_state, "result": Value::Null});
    }
    if let Some(p) = next_state
        .get_mut("provider")
        .and_then(|p| p.as_object_mut())
    {
        p.remove(agent_id);
    }
    json!({"state": next_state, "result": Value::Array(list(&next_state, agent_id))})
}

pub fn summary(state: &Value, agent_id: &str) -> Value {
    let has_provider = state
        .get("provider")
        .and_then(|p| p.get(agent_id))
        .is_some();
    let has_daemon = state.get("daemon").and_then(|d| d.get(agent_id)).is_some();
    if !has_provider && !has_daemon {
        return Value::Null;
    }
    let provider_len = provider_items(state, agent_id).len();
    let daemon = daemon_map(state, agent_id);
    let count = provider_len + daemon.len();
    let mut running = provider_len;
    for v in daemon.values() {
        if v.get("countsAsRunning").and_then(Value::as_bool) == Some(true) {
            running += 1;
        }
    }
    if running == count {
        json!({"count": count})
    } else {
        json!({"count": count, "runningCount": running})
    }
}
