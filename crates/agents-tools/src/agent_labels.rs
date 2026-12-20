//! Port of `packages/protocol/src/agent-labels.ts`.
//!
//! Label policy helpers: the parent-agent / parent-server labels mark a
//! delegated agent, and client-scoped `paseo.open-agent-tab.<clientId>`
//! labels (value `"true"`) mark an agent with an open tab. Label maps and
//! agent sources cross as opaque JSON (`AgentLabelSource` is structural in
//! TS); a JSON `null` reads the value as absent, matching the crate's other
//! units. Non-string label values are ignored, exactly like the TS
//! `typeof === "string"` checks, and trims mirror JS
//! `String.prototype.trim()` via `agents-js` (JS whitespace
//! differs from Rust: U+FEFF trims, U+0085 NEL does not).

use agents_js::js_text::js_trim;
use serde_json::Value;
use std::collections::HashMap;

/// `PARENT_SERVER_ID_LABEL`.
pub const PARENT_SERVER_ID_LABEL: &str = "agents.parent-server-id";
pub const LEGACY_PARENT_SERVER_ID_LABEL: &str = "paseo.parent-server-id";

/// `PARENT_AGENT_ID_LABEL`.
pub const PARENT_AGENT_ID_LABEL: &str = "agents.parent-agent-id";
pub const LEGACY_PARENT_AGENT_ID_LABEL: &str = "paseo.parent-agent-id";

/// Schedule-ownership label: the schedule that created
/// this agent (`new-agent` target), stamped by the core
/// at creation so schedule-agent retention can find its
/// agents without trusting run history alone.
pub const SCHEDULE_ID_LABEL: &str = "agents.schedule-id";
pub const LEGACY_SCHEDULE_ID_LABEL: &str = "paseo.schedule-id";

const OPEN_AGENT_TAB_LABEL_PREFIX: &str = "agents.open-agent-tab.";
const LEGACY_OPEN_AGENT_TAB_LABEL_PREFIX: &str = "paseo.open-agent-tab.";

/// `AgentAddress` from `packages/protocol/src/addresses.ts`: an agent
/// qualified by its daemon.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AgentAddress {
    #[serde(rename = "serverId")]
    pub server_id: String,
    #[serde(rename = "agentId")]
    pub agent_id: String,
}

/// JS `String.prototype.trim()` whitespace set (White_Space + U+FEFF),
/// same predicate as `hostnames`.
fn trimmed_non_empty(s: &str) -> Option<&str> {
    let trimmed = js_trim(s);
    (!trimmed.is_empty()).then_some(trimmed)
}

fn label_str<'a>(labels: Option<&'a Value>, key: &str) -> Option<&'a str> {
    labels?.as_object()?.get(key).and_then(Value::as_str)
}

/// `getOpenAgentTabLabel`: the client-scoped open-tab label for `client_id`.
pub fn get_open_agent_tab_label(client_id: &str) -> String {
    format!("{OPEN_AGENT_TAB_LABEL_PREFIX}{client_id}")
}

/// `isOpenAgentTabLabel`: label starts with the open-tab prefix.
pub fn is_open_agent_tab_label(label: &str) -> bool {
    label.starts_with(OPEN_AGENT_TAB_LABEL_PREFIX)
        || label.starts_with(LEGACY_OPEN_AGENT_TAB_LABEL_PREFIX)
}

/// `getParentAgentIdFromLabels`: the trimmed parent agent id, or `None`
/// when the label is absent, non-string, or blank after trimming.
pub fn get_parent_agent_id_from_labels(labels: Option<&Value>) -> Option<String> {
    label_str(labels, PARENT_AGENT_ID_LABEL)
        .or_else(|| label_str(labels, LEGACY_PARENT_AGENT_ID_LABEL))
        .and_then(trimmed_non_empty)
        .map(str::to_string)
}

/// `isDelegatedAgent`: the agent source (`{ labels? }`) carries a usable
/// parent agent label.
pub fn is_delegated_agent(agent: &Value) -> bool {
    let labels = agent.as_object().and_then(|source| source.get("labels"));
    get_parent_agent_id_from_labels(labels).is_some()
}

/// `hasOpenAgentTab`: any open-tab label with the exact value `"true"`.
pub fn has_open_agent_tab(labels: Option<&Value>) -> bool {
    labels.and_then(Value::as_object).is_some_and(|entries| {
        entries
            .iter()
            .any(|(label, value)| is_open_agent_tab_label(label) && value.as_str() == Some("true"))
    })
}

/// `getParentAddressFromLabels`: absent/blank/non-string parent server
/// label means the same host (`server_id`).
pub fn get_parent_address_from_labels(
    labels: Option<&Value>,
    server_id: &str,
) -> Option<AgentAddress> {
    let agent_id = get_parent_agent_id_from_labels(labels)?;
    let parent_server_id = label_str(labels, PARENT_SERVER_ID_LABEL)
        .or_else(|| label_str(labels, LEGACY_PARENT_SERVER_ID_LABEL))
        .and_then(trimmed_non_empty)
        .unwrap_or(server_id);
    Some(AgentAddress {
        server_id: parent_server_id.to_string(),
        agent_id,
    })
}

/// `parentAddressLabels`: the two parent labels for `parent`, inserted
/// parent-agent-id first like the TS object literal.
pub fn parent_address_labels(parent: &AgentAddress) -> Value {
    let mut labels = serde_json::Map::new();
    labels.insert(
        PARENT_AGENT_ID_LABEL.to_string(),
        Value::String(parent.agent_id.clone()),
    );
    labels.insert(
        LEGACY_PARENT_AGENT_ID_LABEL.to_string(),
        Value::String(parent.agent_id.clone()),
    );
    labels.insert(
        PARENT_SERVER_ID_LABEL.to_string(),
        Value::String(parent.server_id.clone()),
    );
    labels.insert(
        LEGACY_PARENT_SERVER_ID_LABEL.to_string(),
        Value::String(parent.server_id.clone()),
    );
    Value::Object(labels)
}

/// Typed-map variant of [`get_parent_agent_id_from_labels`] for callers
/// that already hold `HashMap<String, String>` labels: same JS trim,
/// blank-after-trim reads as absent.
pub fn get_parent_agent_id_from_label_map(labels: &HashMap<String, String>) -> Option<&str> {
    labels
        .get(PARENT_AGENT_ID_LABEL)
        .or_else(|| labels.get(LEGACY_PARENT_AGENT_ID_LABEL))
        .and_then(|value| trimmed_non_empty(value))
}

/// Typed-map schedule-ownership lookup, same JS trim and
/// blank-reads-absent policy as the parent lookup.
pub fn get_schedule_id_from_label_map(labels: &HashMap<String, String>) -> Option<&str> {
    labels
        .get(SCHEDULE_ID_LABEL)
        .or_else(|| labels.get(LEGACY_SCHEDULE_ID_LABEL))
        .and_then(|value| trimmed_non_empty(value))
}

/// Typed-map variant of [`has_open_agent_tab`]: an open-tab label only
/// counts with the exact value `"true"`.
pub fn has_open_agent_tab_label_map(labels: &HashMap<String, String>) -> bool {
    labels
        .iter()
        .any(|(label, value)| is_open_agent_tab_label(label) && value == "true")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_label_map_matches_value_semantics() {
        let mut labels = HashMap::new();
        labels.insert(
            PARENT_AGENT_ID_LABEL.to_string(),
            "\u{FEFF} parent-1 ".to_string(),
        );
        assert_eq!(
            get_parent_agent_id_from_label_map(&labels),
            Some("parent-1")
        );
        labels.insert(PARENT_AGENT_ID_LABEL.to_string(), "  ".to_string());
        assert_eq!(get_parent_agent_id_from_label_map(&labels), None);
        labels.insert("paseo.open-agent-tab.c1".to_string(), "false".to_string());
        assert!(!has_open_agent_tab_label_map(&labels));
        labels.insert("paseo.open-agent-tab.c1".to_string(), "true".to_string());
        assert!(has_open_agent_tab_label_map(&labels));
        assert_eq!(get_schedule_id_from_label_map(&labels), None);
        labels.insert(
            LEGACY_SCHEDULE_ID_LABEL.to_string(),
            " sched-1 ".to_string(),
        );
        assert_eq!(get_schedule_id_from_label_map(&labels), Some("sched-1"));
        labels.insert(SCHEDULE_ID_LABEL.to_string(), "sched-2".to_string());
        assert_eq!(get_schedule_id_from_label_map(&labels), Some("sched-2"));
    }
}
