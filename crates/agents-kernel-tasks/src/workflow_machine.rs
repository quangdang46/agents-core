//! Pure port of `packages/workflows/src/internal/machine.ts`.
//!
//! ponytail: States/loopCounts are `serde_json::Value` objects (preserve_order keeps insertion
//! order for DFS/issue ordering). Targets discriminate by key presence: "terminal" before "next".
//! followTarget keys loopCounts by the step's own `id` field (not the record key) and clones the
//! terminal target verbatim. Missing/non-object `on` is treated as {}. Recursion mirrors TS
//! (depth == chain length; accepted edge for pathological graphs). JS Object.keys numeric-key
//! ordering differs from insertion order, but state ids are names in practice (accepted edge).

use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};

fn as_object(value: &Value) -> Option<&Map<String, Value>> {
    value.as_object()
}

fn step_on(step: &Value) -> &Map<String, Value> {
    static EMPTY: std::sync::OnceLock<Map<String, Value>> = std::sync::OnceLock::new();
    step.get("on")
        .and_then(Value::as_object)
        .unwrap_or_else(|| EMPTY.get_or_init(Map::new))
}

fn target_next(target: &Value) -> Option<&str> {
    target.get("next").and_then(Value::as_str)
}

fn is_terminal(target: &Value) -> bool {
    target.get("terminal").is_some()
}

fn is_next(target: &Value) -> bool {
    target.get("next").is_some()
}

fn max_loops(step: &Value) -> Option<f64> {
    step.get("maxLoops").and_then(Value::as_f64)
}

fn is_guarded(step: &Value) -> bool {
    match max_loops(step) {
        Some(m) if m >= 1.0 => step_on(step).contains_key("max_loops_exceeded"),
        _ => false,
    }
}

pub fn validate_state_graph(states: &Value) -> Value {
    let mut issues: Vec<Value> = Vec::new();
    let Some(states_obj) = as_object(states) else {
        return Value::Array(issues);
    };

    let state_ids: HashSet<&str> = states_obj.keys().map(|s| s.as_str()).collect();

    for (state_id, step) in states_obj.iter() {
        let on = step_on(step);
        for (outcome, target) in on.iter() {
            if let Some(next) = target_next(target) {
                if !state_ids.contains(next) {
                    issues.push(json!({
                        "path": format!("states.{}.on.{}", state_id, outcome),
                        "message": format!("transition target \"{}\" does not exist in states", next),
                    }));
                }
            }
        }

        if let Some(exceeded_target) = on.get("max_loops_exceeded") {
            if let Some(next) = target_next(exceeded_target) {
                if next == state_id.as_str() {
                    issues.push(json!({
                        "path": format!("states.{}.on.max_loops_exceeded", state_id),
                        "message": format!("max_loops_exceeded transition on \"{}\" cannot target itself", state_id),
                    }));
                }
            }
        }
    }

    // Guarded states: maxLoops >= 1 AND on.max_loops_exceeded present.
    let mut guarded: HashSet<String> = HashSet::new();
    for (state_id, step) in states_obj.iter() {
        if is_guarded(step) {
            guarded.insert(state_id.clone());
        }
    }

    if let Some(cycle) = find_cycle(states_obj, &state_ids, &guarded) {
        let first = cycle.first().cloned().unwrap_or_default();
        let joined = cycle.join(" -> ");
        issues.push(json!({
            "path": format!("states.{}", first),
            "message": format!(
                "unguarded cycle detected ({}): at least one state in every cycle must declare both maxLoops and on.max_loops_exceeded",
                joined
            ),
        }));
    }

    Value::Array(issues)
}

fn find_cycle(
    states: &Map<String, Value>,
    state_ids: &HashSet<&str>,
    guarded: &HashSet<String>,
) -> Option<Vec<String>> {
    // 0 = unvisited, 1 = visiting, 2 = done
    let mut color: HashMap<String, u8> = HashMap::new();
    let mut stack: Vec<String> = Vec::new();

    fn dfs(
        node_id: &str,
        states: &Map<String, Value>,
        state_ids: &HashSet<&str>,
        guarded: &HashSet<String>,
        color: &mut HashMap<String, u8>,
        stack: &mut Vec<String>,
    ) -> Option<Vec<String>> {
        color.insert(node_id.to_string(), 1);
        stack.push(node_id.to_string());

        if let Some(step) = states.get(node_id) {
            let on = step_on(step);
            for (_outcome, target) in on.iter() {
                if !is_next(target) {
                    continue;
                }
                let Some(next_id) = target_next(target) else {
                    continue;
                };
                if !state_ids.contains(next_id) || guarded.contains(next_id) {
                    continue;
                }
                let next_color = *color.get(next_id).unwrap_or(&0);
                if next_color == 1 {
                    let cycle_start = stack.iter().position(|s| s == next_id).unwrap_or(0);
                    let mut cycle: Vec<String> = stack[cycle_start..].to_vec();
                    cycle.push(next_id.to_string());
                    return Some(cycle);
                }
                if next_color == 0 {
                    if let Some(found) = dfs(next_id, states, state_ids, guarded, color, stack) {
                        return Some(found);
                    }
                }
            }
        }

        stack.pop();
        color.insert(node_id.to_string(), 2);
        None
    }

    for state_id in states.keys() {
        if guarded.contains(state_id.as_str()) {
            continue;
        }
        if *color.get(state_id.as_str()).unwrap_or(&0) == 0 {
            if let Some(found) = dfs(
                state_id, states, &state_ids, guarded, &mut color, &mut stack,
            ) {
                return Some(found);
            }
        }
    }

    None
}

pub fn resolve_transition(
    states: &Value,
    current_state_id: &str,
    outcome: &str,
    loop_counts: &Value,
) -> Value {
    let Some(states_obj) = as_object(states) else {
        return json!({"kind": "unhandled", "outcome": outcome});
    };
    let Some(current_step) = states_obj.get(current_state_id) else {
        return json!({"kind": "unhandled", "outcome": outcome});
    };

    let on = step_on(current_step);
    let target = match on.get(outcome).or_else(|| on.get("*")) {
        Some(t) => t,
        None => return json!({"kind": "unhandled", "outcome": outcome}),
    };

    let mut visited: HashSet<String> = HashSet::new();
    follow_target(states_obj, target, loop_counts, &mut visited)
}

fn follow_target(
    states: &Map<String, Value>,
    target: &Value,
    loop_counts: &Value,
    visited: &mut HashSet<String>,
) -> Value {
    if is_terminal(target) {
        return json!({"kind": "terminal", "target": target.clone()});
    }
    if !is_next(target) {
        // Not terminal and not next: treat as unhandled (defensive; TS would see no 'next').
        return json!({"kind": "unhandled", "outcome": "unknown"});
    }
    let Some(next_id) = target_next(target) else {
        return json!({"kind": "unhandled", "outcome": "unknown"});
    };
    let Some(next_step) = states.get(next_id) else {
        return json!({"kind": "unhandled", "outcome": next_id});
    };

    let step_id = next_step
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or(next_id);
    let executed_count = loop_count(loop_counts, step_id);

    if let Some(max_loops_val) = max_loops(next_step) {
        if (executed_count as f64) >= max_loops_val {
            let on = step_on(next_step);
            let exceeded_target = on.get("max_loops_exceeded");
            if exceeded_target.is_none() || visited.contains(step_id) {
                return json!({"kind": "unhandled", "outcome": "max_loops_exceeded"});
            }
            visited.insert(step_id.to_string());
            let exceeded_target = exceeded_target.unwrap();
            return follow_target(states, exceeded_target, loop_counts, visited);
        }
    }

    json!({"kind": "next", "stateId": step_id})
}

fn loop_count(loop_counts: &Value, step_id: &str) -> i64 {
    let Some(obj) = loop_counts.as_object() else {
        return 0;
    };
    let Some(v) = obj.get(step_id) else {
        return 0;
    };
    // TS: loopCounts[nextStep.id] ?? 0, compared with >= maxLoops (number). Counts are integers.
    if let Some(n) = v.as_i64() {
        return n;
    }
    if let Some(n) = v.as_u64() {
        return n as i64;
    }
    if let Some(n) = v.as_f64() {
        if n.is_finite() {
            return n.trunc() as i64;
        }
    }
    0
}
