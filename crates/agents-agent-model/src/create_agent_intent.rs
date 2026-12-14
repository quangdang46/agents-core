//! Pure scalar helpers from
//! `packages/server/src/server/agent/create-agent/intent.ts`:
//! `inheritAgentBackground` / `inheritWorkspaceBackground`.
//! `resolveCreateAgentIntent` stays TS-side (async workspace callbacks).
//! Nullish semantics: `requested ?? ...` — `None` crosses napi for both
//! `undefined` and (JSON) `null`, which matches JS `??` for the
//! `boolean | undefined` inputs these fns take.

/// `inheritAgentBackground(requested, callerBackground)`.
pub fn inherit_agent_background(requested: Option<bool>, caller_background: Option<bool>) -> bool {
    requested.unwrap_or(caller_background == Some(true))
}

/// `inheritWorkspaceBackground(requested, callerBackground)` — returns
/// `undefined` (None) when neither supplies a value, mirroring TS.
pub fn inherit_workspace_background(
    requested: Option<bool>,
    caller_background: Option<bool>,
) -> Option<bool> {
    if let Some(r) = requested {
        return Some(r);
    }
    if caller_background == Some(true) {
        return Some(true);
    }
    None
}

/// `resolveCreateAgentIntent` parent-label bookkeeping, pure part:
/// if `parent_agent_id` is Some, set `PARENT_AGENT_ID_LABEL`;
/// if legacy-detached, delete it (also stripping a caller-injected one).
/// `parent_agent_id` is `None` for legacy-detached callers.
pub fn apply_parent_agent_label(
    labels: &serde_json::Map<String, serde_json::Value>,
    parent_agent_id: Option<&str>,
    legacy_detached: bool,
) -> serde_json::Map<String, serde_json::Value> {
    let mut out = labels.clone();
    if let Some(id) = parent_agent_id {
        out.insert(
            agents_tools::agent_labels::PARENT_AGENT_ID_LABEL.to_string(),
            serde_json::Value::String(id.to_string()),
        );
        out.insert(
            agents_tools::agent_labels::LEGACY_PARENT_AGENT_ID_LABEL.to_string(),
            serde_json::Value::String(id.to_string()),
        );
    }
    if legacy_detached {
        out.shift_remove(agents_tools::agent_labels::PARENT_AGENT_ID_LABEL);
        out.shift_remove(agents_tools::agent_labels::LEGACY_PARENT_AGENT_ID_LABEL);
    }
    out
}
