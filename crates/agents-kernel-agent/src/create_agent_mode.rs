//! Port of `packages/server/src/server/agent/create-agent-mode.ts`.
//!
//! Deterministic mode resolution/validation/merge/privilege over explicit inputs.
//! No fs/net/timer/crypto/DB.
//!
//! Ponytail: `AgentProvider`/`ProviderOptions`/`AgentMode` cross the JSON boundary
//! as opaque strings/objects; Rust does not normalize or reorder providerOptions
//! keys beyond preserving input values. `undefined` (missing key) vs explicit
//! `null` is meaningful for modeId/availableModes/targetUnattendedMode/defaultModeId
//! and is preserved by reading key presence, not just nullability.

use serde_json::{json, Map, Value};

fn obj(v: &Value) -> Option<&Map<String, Value>> {
    v.as_object()
}

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    obj(v).and_then(|o| o.get(key)).and_then(Value::as_str)
}

fn bool_field(v: &Value, key: &str) -> Option<bool> {
    obj(v).and_then(|o| o.get(key)).and_then(Value::as_bool)
}

fn arr_field<'a>(v: &'a Value, key: &str) -> Option<&'a Vec<Value>> {
    obj(v).and_then(|o| o.get(key)).and_then(Value::as_array)
}

fn has_key(v: &Value, key: &str) -> bool {
    obj(v).is_some_and(|o| o.contains_key(key))
}

fn get_key<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    obj(v).and_then(|o| o.get(key))
}

fn mode_id_string(v: &Value) -> Option<String> {
    v.get("id").and_then(Value::as_str).map(str::to_string)
}

fn list_modes(modes: Option<&Vec<Value>>) -> String {
    match modes {
        None => "unknown".to_string(),
        Some(m) if m.is_empty() => "(none)".to_string(),
        Some(m) => {
            let ids: Vec<String> = m
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
            if ids.is_empty() {
                // shouldn't happen for string[] availableModes, but stay safe
                "(none)".to_string()
            } else {
                ids.join(", ")
            }
        }
    }
}

fn is_unattended_create_config_parent(parent: &Value) -> bool {
    bool_field(parent, "isUnattended") == Some(true)
}

fn format_create_config_parent_mode(parent: &Value) -> String {
    match get_key(parent, "modeId") {
        Some(Value::Null) => "<none>".to_string(),
        Some(Value::String(s)) => s.clone(),
        None => "<none>".to_string(),
        Some(other) => other.as_str().unwrap_or("<none>").to_string(),
    }
}

fn format_create_config_parent_source(parent: &Value) -> String {
    let provider = str_field(parent, "provider").unwrap_or("");
    format!("caller (provider '{provider}')")
}

fn is_unattended_mode(mode: &Value) -> bool {
    bool_field(mode, "isUnattended") == Some(true)
}

/// Input/return are JSON-shaped to preserve undefined-vs-null semantics.
/// - missing `requestedMode` / missing `availableModes` / missing `targetUnattendedMode` => undefined
/// - `parent: null` => no parent
/// - `parent.modeId: null` => explicit null mode
///
/// Returns `Ok(None)` for undefined, `Ok(Some(mode))` for a resolved mode,
/// or `Err(message)` with the exact TS error string.
pub fn resolve_and_validate_create_agent_mode(input: &Value) -> Result<Option<String>, String> {
    let requested_mode = str_field(input, "requestedMode").map(str::to_string);
    let target_provider = str_field(input, "targetProvider").unwrap_or("").to_string();
    let parent = get_key(input, "parent").and_then(|v| if v.is_null() { None } else { Some(v) });
    let unattended = bool_field(input, "unattended") == Some(true);
    let available_modes: Option<&Vec<Value>> = arr_field(input, "availableModes");
    // undefined/missing => unknown (None); present array => Some
    let available_modes_known = has_key(input, "availableModes")
        && !get_key(input, "availableModes").is_some_and(Value::is_null);
    // But note: TS checks `availableModes !== undefined` where undefined means missing.
    // In JSON from JS, undefined fields are omitted, so missing key == undefined. null would be unusual but treat as not-known? TS says undefined specifically.
    let available_modes_opt: Option<&Vec<Value>> = if available_modes_known {
        available_modes
    } else {
        None
    };

    let target_unattended_mode = str_field(input, "targetUnattendedMode").map(str::to_string);

    if let Some(requested) = requested_mode {
        if let Some(modes) = available_modes_opt {
            let known = modes.iter().any(|m| m.as_str() == Some(requested.as_str()));
            if !known {
                return Err(format!(
                    "Invalid mode '{}' for provider '{}'. Available modes: {}",
                    requested,
                    target_provider,
                    list_modes(available_modes_opt)
                ));
            }
        }
        return Ok(Some(requested));
    }

    if parent.is_none() {
        if unattended && target_unattended_mode.is_some() {
            return Ok(target_unattended_mode);
        }
        return Ok(None);
    }

    let parent = parent.unwrap();

    if str_field(parent, "provider") == Some(target_provider.as_str()) {
        // return parent.modeId ?? undefined
        return match get_key(parent, "modeId") {
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(Value::Null) | None => Ok(None),
            Some(other) => Ok(other.as_str().map(str::to_string)),
        };
    }

    if (unattended || is_unattended_create_config_parent(parent))
        && target_unattended_mode.is_some()
    {
        return Ok(target_unattended_mode);
    }

    // Cross-provider: allowed only when target explicitly has no modes ([]).
    if let Some(modes) = available_modes_opt {
        if modes.is_empty() {
            return Ok(None);
        }
    }

    Err(format!(
        "cannot inherit mode '{}' from {} for new agent (provider '{}'). Pass an explicit mode in settings.modeId. Available modes for '{}': {}",
        format_create_config_parent_mode(parent),
        format_create_config_parent_source(parent),
        target_provider,
        target_provider,
        list_modes(available_modes_opt)
    ))
}

/// `resolveDefaultAgentCreateConfig(input)` — returns JSON {modeId?, providerOptions?}
/// Both keys are always present in the TS object; undefined values serialize to
/// omitted keys in JSON (JS JSON.stringify drops undefined). Callers/harness
/// normalize via JSON. Here we include keys only when defined, matching JSON-normalized TS.
pub fn resolve_default_agent_create_config(input: &Value) -> Result<Value, String> {
    let available_modes: Option<&Vec<Value>> = arr_field(input, "availableModes");
    let available_mode_ids: Option<Vec<Value>> = available_modes.map(|arr| {
        arr.iter()
            .filter_map(|m| mode_id_string(m).map(|s| Value::String(s)))
            .collect()
    });
    let target_unattended_mode: Option<String> = available_modes
        .and_then(|arr| arr.iter().find(|m| is_unattended_mode(m)))
        .and_then(|m| mode_id_string(m));

    let mut inner = Map::new();
    if let Some(req) = get_key(input, "requestedMode").cloned() {
        inner.insert("requestedMode".to_string(), req);
    }
    inner.insert(
        "targetProvider".to_string(),
        get_key(input, "provider").cloned().unwrap_or(Value::Null),
    );
    let parent = get_key(input, "parent").cloned().unwrap_or(Value::Null);
    inner.insert("parent".to_string(), parent);
    let unattended = bool_field(input, "unattended") == Some(true);
    inner.insert("unattended".to_string(), json!(unattended));
    if let Some(ids) = &available_mode_ids {
        inner.insert("availableModes".to_string(), Value::Array(ids.clone()));
    }
    if let Some(tum) = &target_unattended_mode {
        inner.insert("targetUnattendedMode".to_string(), json!(tum));
    }
    let inner_val = Value::Object(inner);
    let mode_id = resolve_and_validate_create_agent_mode(&inner_val)?;

    let mut out = Map::new();
    if let Some(mid) = mode_id {
        out.insert("modeId".to_string(), json!(mid));
    } else {
        // TS: {modeId: undefined, providerOptions: ...}
        // JSON.stringify drops undefined keys; harness compares after JSON normalize.
        // Include as null-free omission: omit key. ponytail: matches JSON-normalized TS.
        // But also insert undefined-marker handling: omit.
    }
    if let Some(po) = get_key(input, "providerOptions") {
        if !po.is_null() {
            out.insert("providerOptions".to_string(), po.clone());
        } else {
            // TS passes through undefined; null would be preserved by JS spread? providerOptions type is ProviderOptions|undefined, so null shouldn't occur. Keep null if present? TS `providerOptions: input.providerOptions` with null => null. JSON roundtrip keeps null.
            out.insert("providerOptions".to_string(), po.clone());
        }
    }
    Ok(Value::Object(out))
}

pub fn is_default_agent_create_config_unattended(input: &Value) -> bool {
    // input: {modeId: string|null, availableModes: AgentMode[]}
    match get_key(input, "modeId") {
        Some(Value::Null) | None => false,
        Some(Value::String(mid)) => {
            let modes = arr_field(input, "availableModes");
            match modes {
                Some(arr) => arr
                    .iter()
                    .any(|m| str_field(m, "id") == Some(mid.as_str()) && is_unattended_mode(m)),
                None => false,
            }
        }
        _ => false,
    }
}

/// mergeAgentModeMetadata(primary, secondary) -> AgentMode[]
/// Preserves TS spread semantics:
/// - result items are cloned from primary (all fields preserved), with icon/colorTier/isUnattended
///   inherited from secondary by id only when needed.
/// - secondary-only modes appended at end in secondary order.
/// - undefined/missing inputs treated as empty.
pub fn merge_agent_mode_metadata(primary: Option<&Value>, secondary: Option<&Value>) -> Value {
    let primary_arr = primary
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let secondary_arr = secondary
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut by_id: Vec<(String, Value)> = Vec::new();
    for mode in &secondary_arr {
        if let Some(id) = mode_id_string(mode) {
            // keep last? TS does byId.set so last wins; but secondary is iterated once
            if let Some(pos) = by_id.iter().position(|(k, _)| k == &id) {
                by_id[pos] = (id, mode.clone());
            } else {
                by_id.push((id, mode.clone()));
            }
        }
    }

    let mut merged: Vec<Value> = Vec::new();
    for mode in &primary_arr {
        let id = mode_id_string(mode);
        let fallback_idx = id
            .as_ref()
            .and_then(|id| by_id.iter().position(|(k, _)| k == id));
        if let Some(idx) = fallback_idx {
            let fallback = by_id[idx].1.clone();
            let mut out = obj(mode).cloned().unwrap_or_default();
            // icon
            let mode_has_icon = obj(mode).is_some_and(|o| o.contains_key("icon"));
            let fb_has_icon = obj(&fallback).is_some_and(|o| o.contains_key("icon"));
            if mode_has_icon || fb_has_icon {
                let icon_val = if mode_has_icon {
                    obj(mode).and_then(|o| o.get("icon")).cloned()
                } else {
                    None
                };
                let resolved = match icon_val {
                    Some(v) if !v.is_null() => Some(v),
                    _ => obj(&fallback).and_then(|o| o.get("icon")).cloned(),
                };
                if let Some(v) = resolved {
                    out.insert("icon".to_string(), v);
                }
            }
            // colorTier
            let mode_has = obj(mode).is_some_and(|o| o.contains_key("colorTier"));
            let fb_has = obj(&fallback).is_some_and(|o| o.contains_key("colorTier"));
            if mode_has || fb_has {
                let mode_val = if mode_has {
                    obj(mode).and_then(|o| o.get("colorTier")).cloned()
                } else {
                    None
                };
                let resolved = match mode_val {
                    Some(v) if !v.is_null() => Some(v),
                    _ => obj(&fallback).and_then(|o| o.get("colorTier")).cloned(),
                };
                if let Some(v) = resolved {
                    out.insert("colorTier".to_string(), v);
                }
            }
            // isUnattended
            let mode_has = obj(mode).is_some_and(|o| o.contains_key("isUnattended"));
            let fb_has = obj(&fallback).is_some_and(|o| o.contains_key("isUnattended"));
            if mode_has || fb_has {
                let mode_val = if mode_has {
                    obj(mode).and_then(|o| o.get("isUnattended")).cloned()
                } else {
                    None
                };
                let resolved = match mode_val {
                    Some(v) if !v.is_null() => Some(v),
                    _ => obj(&fallback).and_then(|o| o.get("isUnattended")).cloned(),
                };
                if let Some(v) = resolved {
                    out.insert("isUnattended".to_string(), v);
                }
            }
            merged.push(Value::Object(out));
            by_id.remove(idx);
        } else {
            merged.push(mode.clone());
        }
    }

    for (_, remaining) in by_id {
        merged.push(remaining);
    }

    Value::Array(merged)
}

fn mode_color_tier_rank(tier: &str) -> Option<i64> {
    match tier {
        "planning" => Some(1),
        "safe" => Some(2),
        "moderate" => Some(3),
        "dangerous" => Some(4),
        _ => None,
    }
}

pub fn classify_mode_privilege(input: &Value) -> Value {
    let provider = get_key(input, "provider").cloned().unwrap_or(Value::Null);
    let mode_id = get_key(input, "modeId").cloned().unwrap_or(Value::Null);
    let is_unattended = bool_field(input, "isUnattended") == Some(true);
    let available_modes = arr_field(input, "availableModes")
        .cloned()
        .unwrap_or_default();
    let default_mode_id = get_key(input, "defaultModeId").and_then(|v| {
        if v.is_null() {
            None
        } else {
            v.as_str().map(str::to_string)
        }
    });
    let default_mode_id_is_present = has_key(input, "defaultModeId");

    if is_unattended {
        return json!({
            "provider": provider,
            "explicitModeId": mode_id,
            "modeId": mode_id,
            "isUnattended": true,
            "rank": 4,
        });
    }

    let mut effective_mode_id: Option<Value> = if mode_id.is_null() {
        None
    } else {
        Some(mode_id.clone())
    };

    // TS: if (effectiveModeId === null && input.defaultModeId) { ... }
    // only when modeId is null and defaultModeId is truthy (non-null, non-empty string in practice)
    if effective_mode_id.is_none() && default_mode_id_is_present {
        if let Some(default_id) = default_mode_id.as_ref() {
            if !default_id.is_empty() {
                let default_mode = available_modes
                    .iter()
                    .find(|m| str_field(m, "id") == Some(default_id.as_str()));
                if let Some(dm) = default_mode {
                    // Never infer unattended status from an unset mode; only inherit a constrained baseline.
                    if bool_field(dm, "isUnattended") != Some(true) {
                        effective_mode_id = Some(json!(default_id.clone()));
                    }
                }
            }
        }
    }

    let matched = effective_mode_id.as_ref().and_then(|eid| {
        let eid_str = eid.as_str()?;
        available_modes
            .iter()
            .find(|m| str_field(m, "id") == Some(eid_str))
            .cloned()
    });

    let rank = matched.as_ref().and_then(|m| {
        let tier = str_field(m, "colorTier")?;
        mode_color_tier_rank(tier)
    });

    let effective_mode_id_value = effective_mode_id.unwrap_or(Value::Null);

    json!({
        "provider": provider,
        "explicitModeId": mode_id,
        "modeId": effective_mode_id_value,
        "isUnattended": false,
        "rank": rank.map(|r| json!(r)).unwrap_or(Value::Null),
    })
}

pub fn format_mode_privilege_label(privilege: &Value) -> String {
    if let Some(v) = get_key(privilege, "modeId") {
        if let Some(s) = v.as_str() {
            return s.to_string();
        }
    }
    if let Some(v) = get_key(privilege, "explicitModeId") {
        if let Some(s) = v.as_str() {
            return s.to_string();
        }
    }
    "<default>".to_string()
}

pub fn check_mode_ceiling(caller: &Value, target: &Value) -> Value {
    let caller_is_unattended = bool_field(caller, "isUnattended") == Some(true);
    let target_is_unattended = bool_field(target, "isUnattended") == Some(true);

    if caller_is_unattended {
        return json!({"allowed": true});
    }

    if target_is_unattended {
        return json!({
            "allowed": false,
            "reason": format!(
                "Agent caller in mode '{}' ({}) cannot set unattended mode or options for '{}'",
                format_mode_privilege_label(caller),
                str_field(caller, "provider").unwrap_or(""),
                str_field(target, "provider").unwrap_or("")
            )
        });
    }

    let target_mode_id = get_key(target, "modeId").cloned().unwrap_or(Value::Null);
    if target_mode_id.is_null() {
        return json!({"allowed": true});
    }

    let caller_provider = str_field(caller, "provider");
    let target_provider = str_field(target, "provider");
    let caller_explicit = get_key(caller, "explicitModeId")
        .cloned()
        .unwrap_or(Value::Null);
    if caller_provider.is_some()
        && caller_provider == target_provider
        && !caller_explicit.is_null()
        && caller_explicit == target_mode_id
    {
        return json!({"allowed": true});
    }

    let caller_rank = get_key(caller, "rank").and_then(Value::as_i64);
    let target_rank = get_key(target, "rank").and_then(Value::as_i64);
    let target_mode_id_str = target_mode_id.as_str().unwrap_or("");

    if let (Some(cr), Some(tr)) = (caller_rank, target_rank) {
        if tr <= cr {
            return json!({"allowed": true});
        }
        return json!({
            "allowed": false,
            "reason": format!(
                "Agent caller in mode '{}' ({}) cannot set more permissive mode '{}' ({})",
                format_mode_privilege_label(caller),
                str_field(caller, "provider").unwrap_or(""),
                target_mode_id_str,
                str_field(target, "provider").unwrap_or("")
            )
        });
    }

    json!({
        "allowed": false,
        "reason": format!(
            "Agent caller in constrained mode '{}' ({}) cannot switch to unclassified mode '{}' ({})",
            format_mode_privilege_label(caller),
            str_field(caller, "provider").unwrap_or(""),
            target_mode_id_str,
            str_field(target, "provider").unwrap_or("")
        )
    })
}
