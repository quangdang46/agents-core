//! Agent record and lifecycle types.
//!
//! Ports the data model in `docs/data-model.md` §1 (agent record) and the
//! lifecycle states in `docs/agent-lifecycle.md` and `docs/architecture.md`.
//! The JSON shape is kept compatible with the TS daemon's files at
//! `$HOME/agents/{cwd-with-dashes}/{agent-id}.json` so the Rust core reads
//! and writes the same records.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

/// Agent lifecycle status.
///
/// ```text
/// initializing → idle ⇄ running
///         ↓       ↓        ↓
///               error
///                 ↓
///               closed
/// ```
/// `closed` means the record is resumable but has no live provider runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentStatus {
    Initializing,
    Idle,
    Running,
    Error,
    Closed,
}

impl AgentStatus {
    /// Is a live provider runtime attached?
    pub fn is_live(self) -> bool {
        matches!(
            self,
            AgentStatus::Initializing | AgentStatus::Idle | AgentStatus::Running
        )
    }
}

impl std::fmt::Display for AgentStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            AgentStatus::Initializing => "initializing",
            AgentStatus::Idle => "idle",
            AgentStatus::Running => "running",
            AgentStatus::Error => "error",
            AgentStatus::Closed => "closed",
        };
        f.write_str(s)
    }
}

/// Why the agent needs attention (`attentionReason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AttentionReason {
    Finished,
    Error,
    Permission,
}

/// A provider-reported session metric (already formatted for display;
/// the latest report replaces the list).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMetric {
    pub label: String,
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tooltip: Option<String>,
}

/// Provider-reported feature control (discriminated union on `type`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum AgentFeature {
    Toggle {
        id: String,
        label: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tooltip: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        icon: Option<String>,
        value: bool,
    },
    Select {
        id: String,
        label: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tooltip: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        icon: Option<String>,
        value: Option<String>,
        options: Vec<AgentSelectOption>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSelectOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub is_default: bool,
}

/// Serializable per-agent session configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializableConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_values: Option<HashMap<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra: Option<HashMap<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<HashMap<String, Value>>,
}

/// Live runtime state of an agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeInfo {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra: Option<HashMap<String, Value>>,
}

/// Handle for resuming a provider session.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistenceHandle {
    pub provider: String,
    pub session_id: String,
    /// Provider-specific handle (Codex thread id, Claude resume token, …).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<HashMap<String, Value>>,
}

/// One persisted agent record: `$HOME/agents/{sanitized-cwd}/{id}.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentRecord {
    pub id: String,
    pub provider: String,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_activity_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_user_message_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default)]
    pub labels: HashMap<String, String>,
    #[serde(default)]
    pub metadata: HashMap<String, Value>,
    pub last_status: AgentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<SerializableConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_info: Option<RuntimeInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub features: Option<Vec<AgentFeature>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_metrics: Option<Vec<AgentMetric>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistence: Option<PersistenceHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Machine code for `last_error` (`permission_blocked`,
    /// `turn_failed`, …), persisted with it so a later `wait`
    /// can report the settled code, not just the message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_attention: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_reason: Option<AttentionReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_timestamp: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub internal: Option<bool>,
    /// Soft-delete timestamp. `None` means active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<DateTime<Utc>>,
    /// Background agents never raise attention and stay out of listings
    /// (see `docs/agent-lifecycle.md`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<bool>,
    /// Archive after the first terminal turn event
    /// (`docs/agent-lifecycle.md` autoArchive).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_archive: Option<bool>,
    /// Unknown fields preserved through load/save: a newer
    /// build's additions must survive an older binary's save
    /// (downgrade must not silently strip state).
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

impl AgentRecord {
    pub fn new(id: String, provider: String, cwd: String) -> Self {
        let now = Utc::now();
        AgentRecord {
            id,
            provider,
            cwd,
            workspace_id: None,
            created_at: now,
            updated_at: now,
            last_activity_at: None,
            last_user_message_at: None,
            title: None,
            labels: HashMap::new(),
            metadata: HashMap::new(),
            last_status: AgentStatus::Initializing,
            last_mode_id: None,
            config: None,
            runtime_info: None,
            features: None,
            session_metrics: None,
            persistence: None,
            last_error: None,
            last_error_code: None,
            requires_attention: None,
            attention_reason: None,
            attention_timestamp: None,
            internal: None,
            archived_at: None,
            background: None,
            auto_archive: None,
            extra: serde_json::Map::new(),
        }
    }

    pub fn is_archived(&self) -> bool {
        self.archived_at.is_some()
    }

    /// Parent agent id from the `paseo.parent-agent-id` label,
    /// JS-trimmed; a blank label reads as absent (kernel label policy).
    pub fn parent_agent_id(&self) -> Option<&str> {
        agents_tools::agent_labels::get_parent_agent_id_from_label_map(&self.labels)
    }

    /// Is this agent a managed subagent of another agent?
    pub fn is_subagent(&self) -> bool {
        self.parent_agent_id().is_some()
    }

    /// Schedule that created this agent (a `new-agent`
    /// schedule run), from the `agents.schedule-id` label,
    /// JS-trimmed; a blank label reads as absent.
    pub fn schedule_id(&self) -> Option<&str> {
        agents_tools::agent_labels::get_schedule_id_from_label_map(&self.labels)
    }

    pub fn touch(&mut self) {
        self.updated_at = Utc::now();
    }
}

/// Provider mode (plan / default / full-access, …).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMode {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_unattended: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_json_matches_ts_shape() {
        let mut rec = AgentRecord::new("abc".into(), "codex".into(), "/tmp/work".into());
        rec.labels
            .insert("paseo.parent-agent-id".into(), "parent-1".into());
        let json = serde_json::to_value(&rec).unwrap();
        assert_eq!(json["provider"], "codex");
        assert_eq!(json["lastStatus"], "initializing");
        assert_eq!(json["labels"]["paseo.parent-agent-id"], "parent-1");
        // camelCase keys, no archivedAt when None
        assert!(json.get("archivedAt").is_none());
        let back: AgentRecord = serde_json::from_value(json).unwrap();
        assert!(back.is_subagent());
        assert_eq!(back.parent_agent_id(), Some("parent-1"));
    }

    #[test]
    fn status_liveness() {
        assert!(AgentStatus::Running.is_live());
        assert!(!AgentStatus::Closed.is_live());
        assert!(!AgentStatus::Error.is_live());
    }
}
