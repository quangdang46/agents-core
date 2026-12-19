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
    /// MCP `readOnlyHint`: the tool does not modify its
    /// environment. Advisory only — never an authorization
    /// decision (docs/mcp.md). Mutually exclusive with
    /// `destructive` in the builtin catalog.
    #[serde(default)]
    pub read_only: bool,
    /// MCP `destructiveHint`: the tool may perform
    /// destructive updates (delete, truncate, interrupt, run
    /// arbitrary code). Advisory only, like `read_only`.
    #[serde(default)]
    pub destructive: bool,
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

    /// Owned catalog containing only policy-allowed tools; a
    /// disabled tool is then absent from both list and call.
    pub fn filtered_catalog(&self, policy: &ToolPolicy) -> ToolCatalog {
        let mut out = ToolCatalog::new();
        for tool in self.filtered(policy) {
            out.register(tool.clone());
        }
        out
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

    /// Intersect global `daemon.tools` with per-provider
    /// `paseoTools` (docs/data-model.md): global off wins, group
    /// flags disable groups, provider lists disabled tools.
    pub fn resolve(
        global: Option<&crate::config::DaemonToolsConfig>,
        provider: Option<&crate::config::ToolPolicyConfig>,
    ) -> ToolPolicy {
        let mut policy = ToolPolicy::allow_all();
        if let Some(global) = global {
            if global.enabled == Some(false) {
                policy.enabled = false;
            }
            if let Some(groups) = &global.groups {
                let mut disabled = HashSet::new();
                if groups.orchestration == Some(false) {
                    disabled.insert("orchestration".to_string());
                }
                if groups.schedules == Some(false) {
                    disabled.insert("schedules".to_string());
                }
                if groups.change_requests == Some(false) {
                    disabled.insert("change_requests".to_string());
                }
                if groups.browser == Some(false) {
                    // No browser tools ship in the headless core;
                    // the group is still recorded so a catalog
                    // that ever gains one is filtered.
                    disabled.insert("browser".to_string());
                }
                if !disabled.is_empty() {
                    policy.disabled_groups = Some(disabled);
                }
            }
        }
        if let Some(provider) = provider {
            if !provider.enabled {
                policy.enabled = false;
            }
            if !provider.disabled_tools.is_empty() {
                policy.disabled_tools = Some(provider.disabled_tools.iter().cloned().collect());
            }
        }
        policy
    }

    /// Resolve from full daemon settings. `daemon.mcp.enabled:
    /// false` always disables core-tool injection, even when
    /// `daemon.tools` is present — it is the operator's MCP kill
    /// switch. Otherwise `daemon.tools` wins; when it is absent,
    /// the legacy `daemon.mcp.injectIntoAgents: false` also
    /// disables injection (docs/data-model.md).
    pub fn resolve_daemon(
        daemon: &crate::config::DaemonSettings,
        provider: Option<&crate::config::ToolPolicyConfig>,
    ) -> ToolPolicy {
        let legacy = daemon.extra.get("mcp");
        let mcp_enabled = legacy
            .and_then(|m| m.get("enabled"))
            .and_then(|v| v.as_bool());
        let mut policy = if daemon.tools.is_some() {
            ToolPolicy::resolve(daemon.tools.as_ref(), provider)
        } else {
            let inject_off = legacy
                .and_then(|m| m.get("injectIntoAgents"))
                .and_then(|v| v.as_bool())
                == Some(false);
            let mut policy = ToolPolicy::resolve(None, provider);
            if inject_off {
                policy.enabled = false;
            }
            policy
        };
        if mcp_enabled == Some(false) {
            policy.enabled = false;
        }
        // Fail closed on malformed legacy gating: present but
        // non-bool enabled/injectIntoAgents is an operator typo,
        // not "unconfigured".
        if let Some(legacy) = legacy {
            for field in ["enabled", "injectIntoAgents"] {
                if let Some(value) = legacy.get(field) {
                    if !value.is_boolean() {
                        policy.enabled = false;
                    }
                }
            }
        }
        policy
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
    // (id, description, group, read_only, destructive): the
    // hint pair is the MCP annotation classification
    // (docs/mcp.md table, drift-tested). Read-only tools only
    // list/read; destructive tools delete, truncate,
    // interrupt, archive, or run arbitrary code / grant a
    // permission. Everything else is a plain mutation.
    let tools = [
        (
            "create_agent",
            "Create a new agent",
            "orchestration",
            false,
            false,
        ),
        ("list_agents", "List agents", "orchestration", true, false),
        (
            "inspect_agent",
            "Inspect one agent by id",
            "orchestration",
            true,
            false,
        ),
        (
            "list_providers",
            "List providers and their models/modes",
            "orchestration",
            true,
            false,
        ),
        (
            "agent_logs",
            "Read an agent's timeline logs (tail/after/before page)",
            "orchestration",
            true,
            false,
        ),
        (
            "send_agent_message",
            "Send a message to an agent",
            "orchestration",
            false,
            false,
        ),
        (
            "cancel_agent",
            "Cancel an agent's running turn",
            "orchestration",
            false,
            true,
        ),
        (
            "archive_agent",
            "Archive an agent",
            "orchestration",
            false,
            true,
        ),
        (
            "switch_provider",
            "Switch an agent to another provider with a prompt",
            "orchestration",
            false,
            true,
        ),
        (
            "list_agent_queue",
            "List an agent's queued messages (held state, dispatching rows included)",
            "orchestration",
            true,
            false,
        ),
        (
            "withdraw_queued_message",
            "Withdraw one queued message by messageId (the id stays spent)",
            "orchestration",
            false,
            true,
        ),
        (
            "promote_queued_message",
            "Promote one queued message now (steer or interrupt; provider-switch rows delegate)",
            "orchestration",
            false,
            true,
        ),
        (
            "rewind_agent",
            "Rewind an agent's conversation to before a user message",
            "orchestration",
            false,
            true,
        ),
        (
            "fork_agent",
            "Fork an agent at its current context (native provider fork only)",
            "orchestration",
            false,
            false,
        ),
        (
            "create_workspace",
            "Create a workspace",
            "orchestration",
            false,
            false,
        ),
        (
            "list_workspaces",
            "List workspaces",
            "orchestration",
            true,
            false,
        ),
        (
            "workspace_status",
            "Workspace git/checkout status",
            "orchestration",
            true,
            false,
        ),
        (
            "run_script",
            "Run a workspace script",
            "orchestration",
            false,
            true,
        ),
        (
            "schedule_create",
            "Create a scheduled agent run",
            "schedules",
            false,
            false,
        ),
        ("schedule_list", "List schedules", "schedules", true, false),
        (
            "schedule_pause",
            "Pause a schedule",
            "schedules",
            false,
            false,
        ),
        (
            "schedule_resume",
            "Resume a paused schedule",
            "schedules",
            false,
            false,
        ),
        (
            "schedule_delete",
            "Delete a schedule",
            "schedules",
            false,
            true,
        ),
        (
            "schedule_update",
            "Update a schedule name, prompt, cadence (cron/everyMs/timezone), or maxRuns",
            "schedules",
            false,
            false,
        ),
        (
            "list_hosts",
            "List connected hosts",
            "orchestration",
            true,
            false,
        ),
        (
            "respond_to_permission",
            "Respond to a pending permission request",
            "orchestration",
            false,
            true,
        ),
        // No browser tools: tabs are a UI-consumer surface and
        // this headless core has no browser to drive.
    ];
    for (id, description, group, read_only, destructive) in tools {
        catalog.register(ToolDefinition {
            id: id.to_string(),
            name: id.to_string(),
            description: description.to_string(),
            input_schema: None,
            group: Some(group.to_string()),
            read_only,
            destructive,
        });
    }
    catalog
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_hints_are_mutually_exclusive_and_classified() {
        let catalog = builtin_tool_catalog();
        for tool in catalog.list() {
            assert!(
                !(tool.read_only && tool.destructive),
                "{} is both read-only and destructive",
                tool.id
            );
        }
        let hint = |id: &str| {
            let tool = catalog.get(id).unwrap_or_else(|| panic!("{id}"));
            (tool.read_only, tool.destructive)
        };
        // Reads, destructive mutations, plain mutations.
        assert_eq!(hint("list_agents"), (true, false));
        assert_eq!(hint("inspect_agent"), (true, false));
        assert_eq!(hint("list_providers"), (true, false));
        assert_eq!(hint("agent_logs"), (true, false));
        // Promote can interrupt the running turn.
        assert_eq!(hint("promote_queued_message"), (false, true));
        assert_eq!(hint("schedule_list"), (true, false));
        assert_eq!(hint("schedule_delete"), (false, true));
        assert_eq!(hint("rewind_agent"), (false, true));
        assert_eq!(hint("run_script"), (false, true));
        assert_eq!(hint("create_agent"), (false, false));
        assert_eq!(hint("schedule_pause"), (false, false));
        // schedule_update covers name/prompt/cadence/maxRuns
        // (MCP schema), not just prompt/cron.
        let update = catalog.get("schedule_update").unwrap();
        assert_eq!(
            update.description,
            "Update a schedule name, prompt, cadence (cron/everyMs/timezone), or maxRuns"
        );
    }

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
    fn resolve_intersects_global_and_provider_policy() {
        use crate::config::{DaemonToolGroups, DaemonToolsConfig, ToolPolicyConfig};
        let catalog = builtin_tool_catalog();
        let global = DaemonToolsConfig {
            enabled: Some(true),
            groups: Some(DaemonToolGroups {
                schedules: Some(false),
                ..Default::default()
            }),
            extra: Default::default(),
        };
        let provider = ToolPolicyConfig {
            enabled: true,
            disabled_tools: vec!["create_agent".to_string()],
        };
        let filtered =
            catalog.filtered_catalog(&ToolPolicy::resolve(Some(&global), Some(&provider)));
        assert!(filtered.get("create_agent").is_none());
        assert!(filtered.get("schedule_list").is_none());
        assert!(filtered.get("list_agents").is_some());
        let off = DaemonToolsConfig {
            enabled: Some(false),
            ..Default::default()
        };
        assert!(catalog
            .filtered_catalog(&ToolPolicy::resolve(Some(&off), Some(&provider)))
            .list()
            .is_empty());
    }

    #[test]
    fn resolve_daemon_legacy_mcp_fallback() {
        let mut daemon = crate::config::DaemonSettings::default();
        assert!(ToolPolicy::resolve_daemon(&daemon, None).enabled);
        daemon.extra.insert(
            "mcp".to_string(),
            serde_json::json!({ "injectIntoAgents": false }),
        );
        assert!(!ToolPolicy::resolve_daemon(&daemon, None).enabled);
        daemon.tools = Some(crate::config::DaemonToolsConfig {
            enabled: Some(true),
            groups: None,
            extra: Default::default(),
        });
        assert!(ToolPolicy::resolve_daemon(&daemon, None).enabled);
    }

    #[test]
    fn resolve_daemon_mcp_enabled_false_always_disables_and_browser_group_filters() {
        let mut daemon = crate::config::DaemonSettings::default();
        daemon
            .extra
            .insert("mcp".to_string(), serde_json::json!({ "enabled": false }));
        assert!(!ToolPolicy::resolve_daemon(&daemon, None).enabled);
        // Even with daemon.tools explicitly enabled.
        daemon.tools = Some(crate::config::DaemonToolsConfig {
            enabled: Some(true),
            groups: Some(crate::config::DaemonToolGroups {
                browser: Some(false),
                ..Default::default()
            }),
            extra: Default::default(),
        });
        let policy = ToolPolicy::resolve_daemon(&daemon, None);
        assert!(!policy.enabled);
        assert!(
            policy
                .disabled_groups
                .as_ref()
                .is_some_and(|g| g.contains("browser")),
            "{policy:?}"
        );
        // Browser group off alone: catalog has no browser tools
        // to filter (verified), other groups stay.
        daemon.extra.remove("mcp");
        let policy = ToolPolicy::resolve_daemon(&daemon, None);
        assert!(policy.enabled);
        let catalog = builtin_tool_catalog();
        assert!(catalog.list().iter().all(|t| !t.id.starts_with("browser")));
        assert!(catalog
            .filtered(&policy)
            .iter()
            .all(|t| t.group.as_deref() != Some("browser")));
        assert!(!catalog.filtered(&policy).is_empty());
    }
}
