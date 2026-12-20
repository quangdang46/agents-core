//! Port of `packages/protocol/src/option-controls.ts` and
//! `packages/server/src/server/agent/option-controls.ts` compat helpers (appended below).
//! COMPAT(featureValues): added in v0.1 (Rust port), remove
//! after 2027-06-01. The legacy `featureValues` spelling is
//! accepted and emitted in both directions until then.
//!
//! Shapes (from agent-types):
//! - AgentOptionControl toggle: {type:"toggle",key,label,description?,tooltip?,icon?,defaultValue?}
//! - select: {type:"select",key,label,description?,tooltip?,icon?,desktopTrigger?,defaultValue?,choices:[{value,label,description?}]}
//! - AgentFeature toggle: {type:"toggle",id,label,description?,tooltip?,icon?,value}
//! - select: {type:"select",id,label,description?,tooltip?,icon?,desktopTrigger?,value,options:[{id,label,description?,isDefault?}]}
//! - ProviderOptions: Record<string, unknown> (string/bool/null values in practice)

use serde_json::{json, Map, Value};

fn describe_into(out: &mut Map<String, Value>, control: &Value) {
    // JS `!== undefined` checks; JSON null counts as present.
    if let Some(v) = control.get("description") {
        out.insert("description".to_string(), v.clone());
    }
    if let Some(v) = control.get("tooltip") {
        out.insert("tooltip".to_string(), v.clone());
    }
    if let Some(v) = control.get("icon") {
        out.insert("icon".to_string(), v.clone());
    }
}

fn selected_choice(control: &Value, options: &Value) -> Value {
    let key = control.get("key").and_then(Value::as_str).unwrap_or("");
    let value = options.get(key);
    if let Some(Value::String(s)) = value {
        if let Some(choices) = control.get("choices").and_then(Value::as_array) {
            for cand in choices {
                if cand.get("value").and_then(Value::as_str) == Some(s.as_str()) {
                    return Value::String(s.clone());
                }
            }
        }
    }
    match control.get("defaultValue") {
        Some(v) => v.clone(),
        None => Value::Null,
    }
}

fn feature_from_control(control: &Value, effective: &Value) -> Value {
    let ctype = control.get("type").and_then(Value::as_str).unwrap_or("");
    let key = control.get("key").and_then(Value::as_str).unwrap_or("");
    let label = control.get("label").cloned().unwrap_or(Value::Null);
    if ctype == "toggle" {
        let value = effective.get(key);
        let final_value = match value {
            Some(Value::Bool(b)) => Value::Bool(*b),
            _ => match control.get("defaultValue") {
                Some(Value::Bool(b)) => Value::Bool(*b),
                Some(v) if !v.is_null() => v.clone(),
                _ => Value::Bool(false),
            },
        };
        let mut o = Map::new();
        o.insert("type".to_string(), Value::String(ctype.to_string()));
        o.insert("id".to_string(), Value::String(key.to_string()));
        o.insert("label".to_string(), label);
        describe_into(&mut o, control);
        o.insert("value".to_string(), final_value);
        return Value::Object(o);
    }
    // select
    let mut o = Map::new();
    o.insert("type".to_string(), Value::String(ctype.to_string()));
    o.insert("id".to_string(), Value::String(key.to_string()));
    o.insert("label".to_string(), label);
    describe_into(&mut o, control);
    if let Some(dt) = control.get("desktopTrigger") {
        o.insert("desktopTrigger".to_string(), dt.clone());
    }
    o.insert("value".to_string(), selected_choice(control, effective));
    let default_value = control.get("defaultValue");
    let choices = control
        .get("choices")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let options: Vec<Value> = choices
        .iter()
        .map(|choice| {
            let mut oo = Map::new();
            let val = choice.get("value").cloned().unwrap_or(Value::Null);
            oo.insert("id".to_string(), val.clone());
            oo.insert(
                "label".to_string(),
                choice.get("label").cloned().unwrap_or(Value::Null),
            );
            if let Some(desc) = choice.get("description") {
                oo.insert("description".to_string(), desc.clone());
            }
            if let Some(dv) = default_value {
                if &val == dv {
                    oo.insert("isDefault".to_string(), Value::Bool(true));
                }
            }
            Value::Object(oo)
        })
        .collect();
    o.insert("options".to_string(), Value::Array(options));
    Value::Object(o)
}

pub fn features_from_controls(controls: Option<&Value>, options: Option<&Value>) -> Vec<Value> {
    let effective = options.cloned().unwrap_or_else(|| json!({}));
    let Some(arr) = controls.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .map(|c| feature_from_control(c, &effective))
        .collect()
}

fn control_from_feature(feature: &Value) -> Value {
    let ftype = feature.get("type").and_then(Value::as_str).unwrap_or("");
    let id = feature.get("id").and_then(Value::as_str).unwrap_or("");
    // descriptor order in TS: key, label, ...describe
    let mut o = Map::new();
    o.insert("type".to_string(), Value::String(ftype.to_string()));
    o.insert("key".to_string(), Value::String(id.to_string()));
    o.insert(
        "label".to_string(),
        feature.get("label").cloned().unwrap_or(Value::Null),
    );
    describe_into(&mut o, feature);
    if ftype == "toggle" {
        return Value::Object(o);
    }
    // select
    if let Some(dt) = feature.get("desktopTrigger") {
        o.insert("desktopTrigger".to_string(), dt.clone());
    }
    let options = feature
        .get("options")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let default_choice = options
        .iter()
        .find(|opt| opt.get("isDefault") == Some(&Value::Bool(true)));
    if let Some(dc) = default_choice {
        if let Some(idv) = dc.get("id") {
            o.insert("defaultValue".to_string(), idv.clone());
        }
    }
    let choices: Vec<Value> = options
        .iter()
        .map(|opt| {
            let mut co = Map::new();
            co.insert(
                "value".to_string(),
                opt.get("id").cloned().unwrap_or(Value::Null),
            );
            co.insert(
                "label".to_string(),
                opt.get("label").cloned().unwrap_or(Value::Null),
            );
            if let Some(desc) = opt.get("description") {
                co.insert("description".to_string(), desc.clone());
            }
            Value::Object(co)
        })
        .collect();
    o.insert("choices".to_string(), Value::Array(choices));
    Value::Object(o)
}

pub fn controls_from_features(features: Option<&Value>) -> Vec<Value> {
    let Some(arr) = features.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter().map(control_from_feature).collect()
}

pub fn options_from_features(features: Option<&Value>) -> Value {
    let mut out = Map::new();
    if let Some(arr) = features.and_then(Value::as_array) {
        for f in arr {
            let id = f.get("id").and_then(Value::as_str).unwrap_or("");
            let value = f.get("value").cloned().unwrap_or(Value::Null);
            out.insert(id.to_string(), value);
        }
    }
    Value::Object(out)
}

// --- server `agent/option-controls` compat helpers (fold/convert, complements protocol module above) ---
use std::collections::{BTreeMap, BTreeSet};

fn obj(v: &Value) -> Option<&Map<String, Value>> {
    v.as_object()
}

pub fn convert_legacy_claude_ultracode(config: &Value, adapter: Option<&str>) -> Value {
    let adapter = adapter.unwrap_or_else(|| {
        config
            .get("provider")
            .and_then(|v| v.as_str())
            .unwrap_or("")
    });
    let thinking = config.get("thinkingOptionId").and_then(|v| v.as_str());
    if adapter != "claude" || thinking != Some("ultracode") {
        return config.clone();
    }
    let Some(mut out) = obj(config).cloned() else {
        return config.clone();
    };
    out.insert("thinkingOptionId".into(), Value::String("xhigh".into()));
    let mut opts = Map::new();
    opts.insert("ultracode".into(), Value::Bool(true));
    if let Some(existing) = config.get("providerOptions").and_then(|v| v.as_object()) {
        for (k, v) in existing {
            opts.insert(k.clone(), v.clone());
        }
    }
    out.insert("providerOptions".into(), Value::Object(opts));
    Value::Object(out)
}

/// `applyProviderOptionsPatch`: keys replace, `null` deletes, missing/`undefined`
/// ignored (absent key = undefined in JSON boundary).
pub fn apply_provider_options_patch(options: Option<&Value>, patch: &Value) -> Value {
    let mut next: Map<String, Value> = match options {
        Some(Value::Object(m)) => m.clone(),
        _ => Map::new(),
    };
    if let Some(patch_obj) = patch.as_object() {
        for (key, value) in patch_obj {
            if value.is_null() {
                next.remove(key);
            } else {
                // `undefined` cannot be represented in JSON; absent keys already skipped.
                next.insert(key.clone(), value.clone());
            }
        }
    }
    Value::Object(next)
}

/// `convertLegacyOptions` (single overload over JSON): codex `fast_mode` ->
/// `service_tier`; explicit `service_tier` wins; invalid fast_mode errors with TS message.
pub fn convert_legacy_options(
    provider: Option<&str>,
    options: Option<&Value>,
) -> Result<Option<Value>, String> {
    let Some(opts) = options else {
        return Ok(None);
    };
    if provider != Some("codex") {
        return Ok(Some(opts.clone()));
    }
    let Some(map) = obj(opts) else {
        return Ok(Some(opts.clone()));
    };
    if !map.contains_key("fast_mode") {
        return Ok(Some(opts.clone()));
    }
    let legacy = map.get("fast_mode").cloned();
    // TS throws when legacy is present but not bool/null/undefined.
    match legacy.clone() {
        None => {}
        Some(Value::Null) | Some(Value::Bool(_)) => {}
        Some(_) => return Err("Codex fast_mode must be true, false or null".to_string()),
    }
    let mut rest = Map::new();
    for (k, v) in map {
        if k != "fast_mode" {
            rest.insert(k.clone(), v.clone());
        }
    }
    if rest.contains_key("service_tier") || legacy.is_none() {
        return Ok(Some(Value::Object(rest)));
    }
    match legacy {
        Some(Value::Null) => {
            rest.insert("service_tier".into(), Value::Null);
        }
        Some(Value::Bool(true)) => {
            rest.insert("service_tier".into(), Value::String("fast".into()));
        }
        Some(Value::Bool(false)) => {
            rest.insert("service_tier".into(), Value::String("default".into()));
        }
        _ => {}
    }
    Ok(Some(Value::Object(rest)))
}

/// `resolveAdapter` with explicit `extends_map` seam (provider -> base or missing).
pub fn resolve_adapter(provider: &str, extends_map: &BTreeMap<String, Option<String>>) -> String {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut current = provider.to_string();
    loop {
        seen.insert(current.clone());
        let base = extends_map.get(&current).cloned().flatten();
        match base {
            None => return current,
            Some(b) if b.is_empty() || seen.contains(&b) => return current,
            Some(b) => current = b,
        }
    }
}

/// `foldFeatureValues`: strip `featureValues`, merge under `providerOptions` (options win).
pub fn fold_feature_values(config: &Value) -> Value {
    let Some(map) = obj(config) else {
        return config.clone();
    };
    let mut rest = map.clone();
    let feature = rest.remove("featureValues");
    let feature_obj = match &feature {
        Some(Value::Object(m)) if !m.is_empty() => Some(m.clone()),
        _ => None,
    };
    let Some(feature_obj) = feature_obj else {
        return Value::Object(rest);
    };
    let mut merged = feature_obj.clone();
    if let Some(existing) = rest.get("providerOptions").and_then(|v| v.as_object()) {
        for (k, v) in existing {
            merged.insert(k.clone(), v.clone());
        }
    }
    rest.insert("providerOptions".into(), Value::Object(merged));
    Value::Object(rest)
}

/// `exposeFeatureValuesToHook`: copy non-empty `providerOptions` into `featureValues`.
pub fn expose_feature_values_to_hook(config: &Value) -> Value {
    let Some(map) = obj(config) else {
        return config.clone();
    };
    let empty = match map.get("providerOptions") {
        Some(Value::Object(m)) => m.is_empty(),
        _ => true,
    };
    if empty {
        return config.clone();
    }
    let mut out = map.clone();
    if let Some(opts) = map.get("providerOptions").cloned() {
        out.insert("featureValues".into(), opts);
    }
    Value::Object(out)
}

/// `foldHookFeatureValues` seam form: `before` = sent featureValues (nullable),
/// `after_converted` = convert(returned.featureValues ?? {}). When `before` is
/// absent, TS falls back to `foldFeatureValues(returned)`.
pub fn fold_hook_feature_values(
    returned: &Value,
    before: Option<&Value>,
    after_converted: Option<&Value>,
) -> Value {
    let Some(map) = obj(returned) else {
        return returned.clone();
    };
    let mut rest = map.clone();
    rest.remove("featureValues");
    let Some(before_obj) = before.and_then(|v| v.as_object()) else {
        return fold_feature_values(returned);
    };
    let after_obj = after_converted
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();
    let mut patch = Map::new();
    let mut keys: Vec<String> = Vec::new();
    for k in before_obj.keys() {
        if !keys.contains(k) {
            keys.push(k.clone());
        }
    }
    for k in after_obj.keys() {
        if !keys.contains(k) {
            keys.push(k.clone());
        }
    }
    for key in &keys {
        let before_v = before_obj.get(key);
        let after_v = after_obj.get(key);
        // isDeepStrictEqual seam: structural Value equality; missing == undefined.
        if before_v == after_v {
            continue;
        }
        match after_v {
            Some(v) => {
                patch.insert(key.clone(), v.clone());
            }
            None => {
                patch.insert(key.clone(), Value::Null);
            }
        }
    }
    let options = apply_provider_options_patch(rest.get("providerOptions"), &Value::Object(patch));
    rest.insert("providerOptions".into(), options);
    Value::Object(rest)
}

/// `withLegacyProfileFeatureValues`: mirror non-empty options into featureValues when present.
pub fn with_legacy_profile_feature_values(profile: &Value) -> Value {
    let Some(map) = obj(profile) else {
        return profile.clone();
    };
    if !map.contains_key("options") || map.get("options").map(|v| v.is_null()).unwrap_or(true) {
        return profile.clone();
    }
    let mut out = map.clone();
    if let Some(opts) = map.get("options").cloned() {
        out.insert("featureValues".into(), opts);
    }
    Value::Object(out)
}

/// `foldProfileFeatureValues` seam form with pre-converted values.
/// `source_stored` true = "stored", false = "client write".
/// Inputs: profile rest fields (provider/options present?), converted featureValues
/// values (converted legacy + converted own via seam), stored options converted.
#[allow(clippy::too_many_arguments)]
pub fn fold_profile_feature_values(
    profile: &Value,
    stored_provider_matches: bool,
    stored_options_converted: Option<Value>,
    source_stored: bool,
    feature_values_converted: Option<Value>,
    own_options_converted: Option<Value>,
) -> Value {
    let Some(map) = obj(profile) else {
        return profile.clone();
    };
    let mut rest = map.clone();
    rest.remove("featureValues");
    if source_stored {
        if let Some(fv) = feature_values_converted {
            let mut merged = if let Value::Object(m) = fv {
                m
            } else {
                Map::new()
            };
            if let Some(Value::Object(own)) = own_options_converted {
                for (k, v) in own {
                    merged.insert(k, v);
                }
            }
            rest.insert("options".into(), Value::Object(merged));
            return Value::Object(rest);
        }
        if let Some(own) = own_options_converted {
            rest.insert("options".into(), own);
        }
        return Value::Object(rest);
    }
    let has_own_options_key = map.contains_key("options");
    let base: Option<Value> = if has_own_options_key {
        own_options_converted.clone()
    } else if stored_provider_matches {
        stored_options_converted.clone()
    } else {
        None
    };
    let patch = feature_values_converted
        .clone()
        .unwrap_or(Value::Object(Map::new()));
    let options = apply_provider_options_patch(base.as_ref(), &patch);
    let is_empty = options.as_object().map(|m| m.is_empty()).unwrap_or(true);
    if is_empty {
        rest.insert("options".into(), Value::Null);
    } else {
        rest.insert("options".into(), options);
    }
    Value::Object(rest)
}
