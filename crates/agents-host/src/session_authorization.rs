//! Pure permission helpers from `packages/server/src/server/authorization/index.ts`.
//!
//! The `SessionAuthorization` class and operation-permission maps stay TS-owned.

use serde_json::Value;

const DAEMON_PERMISSIONS: &[&str] = &[
    "daemon.read",
    "daemon.manage",
    "tunnel.manage",
    "access.manage",
    "workspace.read",
    "workspace.write",
    "workspace.manage",
    "automation.manage",
    "hub.execute",
];

pub fn is_daemon_permission(value: &str) -> bool {
    DAEMON_PERMISSIONS.contains(&value)
}

pub fn parse_daemon_permissions(values: &[Value]) -> Result<Vec<String>, String> {
    let mut out: Vec<String> = Vec::new();
    for value in values {
        let Some(s) = value.as_str() else {
            return Err("Invalid daemon permission".to_string());
        };
        if !is_daemon_permission(s) {
            return Err("Invalid daemon permission".to_string());
        }
        if !out.iter().any(|v| v == s) {
            out.push(s.to_string());
        }
    }
    Ok(out)
}

pub fn permissions_for_legacy_hub_scopes(scopes: &[Value]) -> Vec<String> {
    // COMPAT(semanticHubPermissions): added in v0.7, remove after Hub enrollment uses permissions.
    let has_legacy = scopes.iter().any(|s| s.as_str() == Some("hub.execution.*"));
    if has_legacy {
        vec!["hub.execute".to_string()]
    } else {
        Vec::new()
    }
}

pub fn daemon_permissions() -> Vec<String> {
    DAEMON_PERMISSIONS
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}
