//! Pure task-graph helpers (`packages/server/src/tasks/task-graph.ts` subset).
//! Store loading (`loadScopedTaskGraph`) stays TS.

use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn get_str(task: &Value, key: &str) -> Option<String> {
    task.get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

pub fn sort_by_priority_then_created(tasks: &mut Vec<Value>) {
    tasks.sort_by(|a, b| {
        let pa = a.get("priority").and_then(|v| v.as_f64());
        let pb = b.get("priority").and_then(|v| v.as_f64());
        match (pa, pb) {
            (Some(_x), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some(x), Some(y)) => {
                if x != y {
                    let _ = x;
                    x.partial_cmp(&y).unwrap_or(std::cmp::Ordering::Equal)
                } else {
                    let ca = get_str(a, "created").unwrap_or_default();
                    let cb = get_str(b, "created").unwrap_or_default();
                    ca.cmp(&cb)
                }
            }
            (None, None) => {
                let ca = get_str(a, "created").unwrap_or_default();
                let cb = get_str(b, "created").unwrap_or_default();
                ca.cmp(&cb)
            }
        }
    });
}

pub fn build_task_map(tasks: &[Value]) -> BTreeMap<String, Value> {
    tasks
        .iter()
        .filter_map(|t| get_str(t, "id").map(|id| (id, t.clone())))
        .collect()
}

pub fn build_children_map(tasks: &[Value]) -> BTreeMap<String, Vec<Value>> {
    let mut map: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for task in tasks {
        if let Some(parent_id) =
            get_str(task, "parentId").filter(|p| !p.is_empty() || task.get("parentId").is_some())
        {
            if task.get("parentId").is_some()
                && task.get("parentId").map(|v| !v.is_null()).unwrap_or(false)
            {
                map.entry(parent_id).or_default().push(task.clone());
            }
        }
    }
    map
}

#[derive(Debug, Clone)]
pub struct TaskGraphState {
    pub task_map: BTreeMap<String, Value>,
    pub children_map: BTreeMap<String, Vec<Value>>,
    pub candidate_ids: BTreeSet<String>,
    pub done_task_ids: BTreeSet<String>,
}

fn deps_of(task: &Value) -> Vec<String> {
    task.get("deps")
        .and_then(|v| v.as_array())
        .map(|list| {
            list.iter()
                .filter_map(|d| d.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default()
}

fn are_task_deps_done(
    task: &Value,
    task_map: &BTreeMap<String, Value>,
    completed: &BTreeSet<String>,
) -> bool {
    deps_of(task)
        .iter()
        .all(|dep| task_map.contains_key(dep) && completed.contains(dep))
}

fn are_task_children_done(
    task_id: &str,
    children_map: &BTreeMap<String, Vec<Value>>,
    candidate_ids: &BTreeSet<String>,
    completed: &BTreeSet<String>,
    scoped: bool,
) -> bool {
    children_map
        .get(task_id)
        .map(|children| {
            children.iter().all(|child| {
                let child_id = get_str(child, "id").unwrap_or_default();
                if scoped && !candidate_ids.contains(&child_id) {
                    return true;
                }
                completed.contains(&child_id)
            })
        })
        .unwrap_or(true)
}

pub fn is_ready_task(task: &Value, graph: &TaskGraphState) -> bool {
    get_str(task, "status").as_deref() == Some("open")
        && are_task_deps_done(task, &graph.task_map, &graph.done_task_ids)
        && are_task_children_done(
            &get_str(task, "id").unwrap_or_default(),
            &graph.children_map,
            &graph.candidate_ids,
            &graph.done_task_ids,
            false,
        )
}

pub fn is_blocked_task(task: &Value, graph: &TaskGraphState) -> bool {
    let status = get_str(task, "status").unwrap_or_default();
    status != "draft"
        && status != "done"
        && !deps_of(task).is_empty()
        && !are_task_deps_done(task, &graph.task_map, &graph.done_task_ids)
}

pub fn is_task_executable_in_order(
    task_id: &str,
    graph: &TaskGraphState,
    completed: &BTreeSet<String>,
) -> bool {
    let Some(task) = graph.task_map.get(task_id) else {
        return false;
    };
    are_task_deps_done(task, &graph.task_map, completed)
        && are_task_children_done(
            task_id,
            &graph.children_map,
            &graph.candidate_ids,
            completed,
            true,
        )
}

pub fn get_tasks_by_id(graph: &TaskGraphState, task_ids: &[String]) -> Vec<Value> {
    task_ids
        .iter()
        .filter_map(|id| graph.task_map.get(id).cloned())
        .collect()
}

pub fn candidate_ids(tasks: &[Value]) -> BTreeSet<String> {
    tasks.iter().filter_map(|t| get_str(t, "id")).collect()
}

pub fn done_task_ids(tasks: &[Value]) -> BTreeSet<String> {
    tasks
        .iter()
        .filter(|t| get_str(t, "status").as_deref() == Some("done"))
        .filter_map(|t| get_str(t, "id"))
        .collect()
}

pub fn build_sorted_children_map(
    tasks: &[Value],
    order_map: &BTreeMap<String, i64>,
) -> BTreeMap<String, Vec<Value>> {
    let mut map = build_children_map(tasks);
    for (_parent_id, children) in map.iter_mut() {
        children.sort_by_key(|child| {
            let id = get_str(child, "id").unwrap_or_default();
            order_map.get(&id).copied().unwrap_or(i64::MAX)
        });
    }
    map
}
