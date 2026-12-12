//! Port of `packages/server/src/server/workspace-service-env.ts`.
//! JS `String.toUpperCase()` is full-Unicode default caseless mapping
//! (Rust `to_uppercase` matches, incl. `ß`→`SS`); the `[^A-Z0-9]+` replace
//! runs on UTF-16 code units — non-ASCII letters never survive it, so a
//! char-wise ASCII check is equivalent. Throwing fns return `Err(String)`
//! with the exact TS message.

use serde_json::{Map, Value};

/// `normalizeServiceEnvName(scriptName)`.
pub fn normalize_service_env_name(script_name: &str) -> String {
    let upper = script_name.to_uppercase();
    let mut out = String::with_capacity(upper.len());
    let mut in_run = false;
    for c in upper.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c);
            in_run = false;
        } else if !in_run {
            out.push('_');
            in_run = true;
        }
    }
    out.trim_matches('_').to_string()
}

fn is_loopback_listen_host(host: Option<&str>) -> bool {
    let Some(host) = host.filter(|h| !h.is_empty()) else {
        return true;
    };
    let normalized: String = agents_kernel_js::js_text::js_trim(host)
        .chars()
        .flat_map(|c| c.to_lowercase())
        .collect();
    matches!(
        normalized.as_str(),
        "localhost" | "127.0.0.1" | "::1" | "[::1]"
    )
}

/// `resolveServiceBindHost(daemonListenHost)`.
pub fn resolve_service_bind_host(daemon_listen_host: Option<&str>) -> String {
    if is_loopback_listen_host(daemon_listen_host) {
        "127.0.0.1".to_string()
    } else {
        "0.0.0.0".to_string()
    }
}

/// `assertNoServiceEnvNameCollisions(scriptNames)` — `Err(message)` joins
/// collision messages with `"; "` in first-seen env-name order (Map order).
pub fn assert_no_service_env_name_collisions(script_names: &[String]) -> Result<(), String> {
    let mut order: Vec<String> = Vec::new();
    let mut by_env_name: Vec<(String, Vec<String>)> = Vec::new();
    for name in script_names {
        let env_name = normalize_service_env_name(name);
        if let Some(entry) = by_env_name.iter_mut().find(|(k, _)| *k == env_name) {
            entry.1.push(name.clone());
        } else {
            by_env_name.push((env_name.clone(), vec![name.clone()]));
            order.push(env_name);
        }
    }
    let collisions: Vec<String> = by_env_name
        .iter()
        .filter(|(_, names)| names.len() > 1)
        .map(|(env_name, names)| {
            format!(
                "Service env name collision for {env_name}: {}",
                names.join(", ")
            )
        })
        .collect();
    if collisions.is_empty() {
        Ok(())
    } else {
        Err(collisions.join("; "))
    }
}

fn port_string(port: &Value) -> String {
    match port {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                let _ = i;
                n.to_string()
            } else if let Some(f) = n.as_f64() {
                if f.fract() == 0.0 && f.abs() < 1e21 {
                    format!("{f:.0}")
                } else {
                    format!("{f}")
                }
            } else {
                n.to_string()
            }
        }
        Value::String(s) => s.clone(),
        _ => String::new(),
    }
}

/// `buildWorkspaceServiceEnv(options)` → `Err(message)` on collision or
/// missing self peer. Options cross as JSON: `{scriptName, daemonListenHost,
/// peers: [{scriptName, port}]}`.
pub fn build_workspace_service_env(options: &Value) -> Result<Map<String, Value>, String> {
    let peers: Vec<Value> = options
        .get("peers")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let script_names: Vec<String> = peers
        .iter()
        .filter_map(|p| {
            p.get("scriptName")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect();
    assert_no_service_env_name_collisions(&script_names)?;
    let script_name = options
        .get("scriptName")
        .and_then(Value::as_str)
        .unwrap_or("");
    let self_peer = peers
        .iter()
        .find(|p| p.get("scriptName").and_then(Value::as_str) == Some(script_name));
    let Some(self_peer) = self_peer else {
        return Err(format!(
            "Service '{script_name}' is missing from workspace service peers"
        ));
    };
    let self_port = port_string(self_peer.get("port").unwrap_or(&Value::Null));
    let mut env = Map::new();
    env.insert(
        "HOST".to_string(),
        Value::String(resolve_service_bind_host(
            options.get("daemonListenHost").and_then(Value::as_str),
        )),
    );
    env.insert("PASEO_PORT".to_string(), Value::String(self_port.clone()));
    env.insert(
        "PASEO_URL".to_string(),
        Value::String(format!("http://localhost:{self_port}")),
    );
    for peer in &peers {
        let name = peer.get("scriptName").and_then(Value::as_str).unwrap_or("");
        let env_name = normalize_service_env_name(name);
        let port = port_string(peer.get("port").unwrap_or(&Value::Null));
        env.insert(
            format!("PASEO_SERVICE_{env_name}_PORT"),
            Value::String(port.clone()),
        );
        env.insert(
            format!("PASEO_SERVICE_{env_name}_URL"),
            Value::String(format!("http://localhost:{port}")),
        );
    }
    Ok(env)
}
