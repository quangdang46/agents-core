use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityRef {
    pub kind: String,
    pub key: String,
    pub host_id: String,
    pub id: String,
}

pub fn make_ref(kind: &str, host_id: &str, id: &str) -> EntityRef {
    EntityRef {
        kind: kind.to_string(),
        key: format!("{kind}:{host_id}:{id}"),
        host_id: host_id.to_string(),
        id: id.to_string(),
    }
}

pub fn workspace_ref(host_id: &str, id: &str) -> EntityRef {
    make_ref("workspace", host_id, id)
}
pub fn agent_ref(host_id: &str, id: &str) -> EntityRef {
    make_ref("agent", host_id, id)
}
pub fn project_ref(host_id: &str, id: &str) -> EntityRef {
    make_ref("project", host_id, id)
}
pub fn terminal_ref(host_id: &str, id: &str) -> EntityRef {
    make_ref("terminal", host_id, id)
}
