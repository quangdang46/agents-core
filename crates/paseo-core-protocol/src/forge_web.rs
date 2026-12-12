//! Port of the pure parts of `packages/server/src/server/forge-web.ts`.
//!
//! `forgeWebForResolution` depends on `resolution.service.getReferenceRepository`
//! being present; at the napi boundary that is an explicit `has_lookup: bool`.
//! `resolveForgeWebReference` awaits an async lookup — the caller passes the
//! already-settled outcome (`Ok(Option<ref>)` / `Err`) explicitly, so the
//! retry bookkeeping stays pure. The retry delay is injected by the harness
//! (TS constant `REFERENCE_REPOSITORY_RETRY_MS = 60_000`).

use serde_json::{json, Value};

/// `forgeWebForResolution({ remoteUrl, resolution: {forge, host}, previous, nowMs }, hasLookup)`.
pub fn forge_web_for_resolution(
    remote_url: &str,
    forge: &str,
    host: &str,
    previous: Option<&Value>,
    now_ms: i64,
    has_lookup: bool,
) -> Value {
    let remote_key = format!("{forge}\0{remote_url}");
    if let Some(prev) = previous {
        if prev.get("remoteKey").and_then(Value::as_str) == Some(remote_key.as_str()) {
            return prev.clone();
        }
    }
    json!({
        "remoteUrl": remote_url,
        "remoteKey": remote_key,
        "forgeWeb": { "host": crate::git_remote::forge_web_host(forge, host) },
        "retryAtMs": if has_lookup { Value::from(now_ms) } else { Value::Null },
    })
}

/// `resolveForgeWebReference` with the lookup outcome injected:
/// `lookup_present=false` → mirror TS no-lookup branch;
/// `outcome_ok=true` + `reference_repository=Some(..)` → enriched entry;
/// `outcome_ok=false` → retry timestamp `nowMs + 60_000` (the TS constant is
/// passed in as `retry_delay_ms` so the harness asserts the real value).
pub fn resolve_forge_web_reference(
    entry: &Value,
    cwd: &str,
    has_lookup: bool,
    outcome_ok: bool,
    reference_repository: Option<&str>,
    now_ms: i64,
    retry_delay_ms: i64,
) -> Value {
    let _ = cwd; // lookup cwd is consumed by the TS-side service call, not this pure bookkeeping
    let host = entry
        .get("forgeWeb")
        .and_then(|w| w.get("host"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let retry_at = entry.get("retryAtMs").cloned().unwrap_or(Value::Null);
    if !has_lookup {
        if retry_at.is_null() {
            return entry.clone();
        }
        let mut out = entry
            .as_object()
            .cloned()
            .unwrap_or_else(serde_json::Map::new);
        out.insert("retryAtMs".to_string(), Value::Null);
        return Value::Object(out);
    }
    if outcome_ok {
        let mut forge_web = serde_json::Map::new();
        forge_web.insert("host".to_string(), json!(host));
        if let Some(repo) = reference_repository {
            forge_web.insert("referenceRepository".to_string(), json!(repo));
        }
        let mut out = entry
            .as_object()
            .cloned()
            .unwrap_or_else(serde_json::Map::new);
        out.insert("forgeWeb".to_string(), Value::Object(forge_web));
        out.insert("retryAtMs".to_string(), Value::Null);
        return Value::Object(out);
    }
    let mut out = entry
        .as_object()
        .cloned()
        .unwrap_or_else(serde_json::Map::new);
    let mut forge_web = serde_json::Map::new();
    forge_web.insert("host".to_string(), json!(host));
    out.insert("forgeWeb".to_string(), Value::Object(forge_web));
    out.insert("retryAtMs".to_string(), json!(now_ms + retry_delay_ms));
    Value::Object(out)
}
