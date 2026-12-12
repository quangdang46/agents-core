//! Port of `packages/configuration/src/tools-config.ts`.

use serde_json::{json, Value};

pub fn default_daemon_tool_groups() -> Value {
    json!({"orchestration": true, "schedules": true, "changeRequests": true})
}

pub fn normalize_daemon_tool_groups(groups: Option<&Value>) -> Value {
    let defaults = default_daemon_tool_groups();
    let get = |k: &str| {
        groups
            .and_then(|g| g.get(k))
            .and_then(Value::as_bool)
            .or_else(|| defaults.get(k).and_then(Value::as_bool))
            .unwrap_or(true)
    };
    json!({
        "orchestration": get("orchestration"),
        "schedules": get("schedules"),
        "changeRequests": get("changeRequests"),
    })
}

pub fn resolve_daemon_tools_from_mutable_config(config: &Value) -> Value {
    let mcp = config.get("mcp");
    let mcp_enabled = mcp.and_then(|m| m.get("enabled")).and_then(Value::as_bool);
    let mcp_inject = mcp
        .and_then(|m| m.get("injectIntoAgents"))
        .and_then(Value::as_bool);
    let tools = config.get("tools");
    let enabled = tools
        .and_then(|t| t.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(mcp_enabled != Some(false) && mcp_inject != Some(false));
    let groups = normalize_daemon_tool_groups(tools.and_then(|t| t.get("groups")));
    json!({"enabled": enabled, "groups": groups})
}

pub fn resolve_daemon_tools_from_config_options(options: &Value) -> Value {
    let tools = options.get("tools");
    let enabled = tools
        .and_then(|t| t.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(
            options.get("mcpEnabled").and_then(Value::as_bool) != Some(false)
                && options.get("mcpInjectIntoAgents").and_then(Value::as_bool) != Some(false),
        );
    let groups = normalize_daemon_tool_groups(tools.and_then(|t| t.get("groups")));
    json!({"enabled": enabled, "groups": groups})
}
