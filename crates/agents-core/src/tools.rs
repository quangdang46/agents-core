//! Transport-neutral tool catalog and permissions.
//!
//! Ports `packages/server/src/server/agent/tools/paseo-tools.ts`,
//! `packages/server/src/server/agent/tools/types.ts`, and the tool policy in
//! `packages/server/src/server/agent/paseo-tool-policy.ts`:
//! the daemon owns one tool catalog; MCP is one adapter for it, and
//! providers with `supportsNativePaseoTools` receive the catalog natively.
//! The policy is a presentation control, not an authorization boundary for
//! agents that can reach the host through a shell.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

/// One tool in the catalog.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDefinition {
    pub id: String,
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<Value>,
    /// Tool group: `orchestration`, `schedules`, `change_requests`, …
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// Whether the tool needs a permission decision before running.
    #[serde(default)]
    pub requires_permission: bool,
}

/// The transport-neutral catalog.
#[derive(Debug, Clone, Default)]
pub struct ToolCatalog {
    tools: HashMap<String, ToolDefinition>,
}

impl ToolCatalog {
    pub fn new() -> Self {
        ToolCatalog::default()
    }

    pub fn register(&mut self, tool: ToolDefinition) {
        self.tools.insert(tool.id.clone(), tool);
    }

    pub fn get(&self, id: &str) -> Option<&ToolDefinition> {
        self.tools.get(id)
    }

    pub fn list(&self) -> Vec<&ToolDefinition> {
        let mut out: Vec<&ToolDefinition> = self.tools.values().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    pub fn list_group(&self, group: &str) -> Vec<&ToolDefinition> {
        self.list()
            .into_iter()
            .filter(|t| t.group.as_deref() == Some(group))
            .collect()
    }

    /// Apply a tool policy (global + per-provider): disabled groups/tools
    /// are omitted. Absent policy means everything is enabled.
    pub fn filtered(&self, policy: &ToolPolicy) -> Vec<&ToolDefinition> {
        self.list()
            .into_iter()
            .filter(|t| policy.is_allowed(t))
            .collect()
    }
}

/// Global + per-provider tool policy.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolPolicy {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_tools: Option<HashSet<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_groups: Option<HashSet<String>>,
}

fn default_true() -> bool {
    true
}

impl ToolPolicy {
    pub fn allow_all() -> Self {
        ToolPolicy {
            enabled: true,
            disabled_tools: None,
            disabled_groups: None,
        }
    }

    pub fn is_allowed(&self, tool: &ToolDefinition) -> bool {
        if !self.enabled {
            return false;
        }
        if let Some(disabled) = &self.disabled_tools {
            if disabled.contains(&tool.id) {
                return false;
            }
        }
        if let Some(groups) = &self.disabled_groups {
            if let Some(group) = &tool.group {
                if groups.contains(group) {
                    return false;
                }
            }
        }
        true
    }
}

/// The built-in core tool catalog (subset of `paseo-tools.ts` — the tools
/// the core itself offers to agents; provider/plugin tools register on top).
pub fn builtin_tool_catalog() -> ToolCatalog {
    let mut catalog = ToolCatalog::new();
    let tools = [
        ("create_agent", "Create a new agent", "orchestration", true),
        ("list_agents", "List agents", "orchestration", false),
        (
            "send_agent_message",
            "Send a message to an agent",
            "orchestration",
            false,
        ),
        (
            "cancel_agent",
            "Cancel an agent's running turn",
            "orchestration",
            false,
        ),
        ("archive_agent", "Archive an agent", "orchestration", true),
        (
            "create_workspace",
            "Create a workspace",
            "orchestration",
            true,
        ),
        ("list_workspaces", "List workspaces", "orchestration", false),
        (
            "workspace_status",
            "Workspace git/checkout status",
            "orchestration",
            false,
        ),
        (
            "run_script",
            "Run a workspace script",
            "orchestration",
            true,
        ),
        (
            "schedule_create",
            "Create a scheduled agent run",
            "schedules",
            true,
        ),
        ("schedule_list", "List schedules", "schedules", false),
        ("list_hosts", "List connected hosts", "orchestration", false),
        ("browser_new_tab", "Open a browser tab", "browser", true),
        ("browser_list_tabs", "List browser tabs", "browser", false),
    ];
    for (id, description, group, requires_permission) in tools {
        catalog.register(ToolDefinition {
            id: id.to_string(),
            name: id.to_string(),
            description: description.to_string(),
            input_schema: None,
            group: Some(group.to_string()),
            requires_permission,
        });
    }
    catalog
}

/// Semantic daemon permissions (see `docs/permissions.md`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DaemonPermission {
    #[serde(rename = "agent.create")]
    AgentCreate,
    #[serde(rename = "agent.run")]
    AgentRun,
    #[serde(rename = "agent.archive")]
    AgentArchive,
    #[serde(rename = "workspace.create")]
    WorkspaceCreate,
    #[serde(rename = "workspace.archive")]
    WorkspaceArchive,
    #[serde(rename = "terminal.create")]
    TerminalCreate,
    #[serde(rename = "config.read")]
    ConfigRead,
    #[serde(rename = "config.write")]
    ConfigWrite,
    #[serde(rename = "plugin.install")]
    PluginInstall,
}

/// A permission decision for one tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PermissionDecision {
    Allow,
    Deny,
}

/// Unattended-mode policy: which permission kinds an unattended agent may
/// auto-approve (port of `unattended-permission-policy.ts`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UnattendedPermissionPolicy {
    #[serde(default)]
    pub auto_allow_read_only: bool,
    #[serde(default)]
    pub auto_allow: HashSet<String>,
}

impl UnattendedPermissionPolicy {
    pub fn decide(&self, tool_id: &str, is_read_only: bool) -> Option<PermissionDecision> {
        if self.auto_allow.contains(tool_id) {
            return Some(PermissionDecision::Allow);
        }
        if is_read_only && self.auto_allow_read_only {
            return Some(PermissionDecision::Allow);
        }
        None // needs a human decision
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_filtering_by_policy() {
        let catalog = builtin_tool_catalog();
        assert!(catalog.list().len() >= 10);
        let mut policy = ToolPolicy::allow_all();
        policy.disabled_tools = Some(["create_agent".to_string()].into_iter().collect());
        let filtered = catalog.filtered(&policy);
        assert!(filtered.iter().all(|t| t.id != "create_agent"));
        assert!(filtered.iter().any(|t| t.id == "list_agents"));
        let off = ToolPolicy {
            enabled: false,
            ..Default::default()
        };
        assert!(catalog.filtered(&off).is_empty());
    }

    #[test]
    fn unattended_policy_decisions() {
        let mut policy = UnattendedPermissionPolicy::default();
        policy.auto_allow_read_only = true;
        assert_eq!(
            policy.decide("list_agents", true),
            Some(PermissionDecision::Allow)
        );
        assert_eq!(policy.decide("run_script", false), None);
        policy.auto_allow.insert("run_script".into());
        assert_eq!(
            policy.decide("run_script", false),
            Some(PermissionDecision::Allow)
        );
    }
}
