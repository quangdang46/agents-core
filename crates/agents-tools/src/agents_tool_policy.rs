//! Port of `packages/server/src/server/agent/paseo-tool-policy.ts`.
//!
//! The policy crosses as JSON: `{enabled?: boolean, disabledTools?: string[]}`.

use serde_json::Value;

/// `isPaseoToolPolicyEnabled`: enabled unless `enabled === false`.
pub fn is_agents_tool_policy_enabled(policy: Option<&Value>) -> bool {
    match policy {
        Some(policy) => policy.get("enabled") != Some(&Value::Bool(false)),
        None => true,
    }
}

/// `isPaseoToolEnabled`.
pub fn is_agents_tool_enabled(policy: Option<&Value>, tool_name: &str) -> bool {
    if !is_agents_tool_policy_enabled(policy) {
        return false;
    }
    let disabled = policy.and_then(|policy| policy.get("disabledTools"));
    match disabled {
        Some(Value::Array(tools)) => !tools.iter().any(|tool| tool.as_str() == Some(tool_name)),
        _ => true,
    }
}

/// `resolvePaseoToolPolicy`: the policy stored under the exact provider id,
/// or `None` (`undefined` in TS) when absent.
pub fn resolve_agents_tool_policy<'a>(
    provider_id: &str,
    provider_settings: Option<&'a Value>,
) -> Option<&'a Value> {
    provider_settings?.get(provider_id)?.get("paseoTools")
}
