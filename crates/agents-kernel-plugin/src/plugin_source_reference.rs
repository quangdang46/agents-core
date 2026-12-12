//! Pure port of `packages/protocol/src/plugin-source-reference.ts`.

use crate::plugin_registry::parse_plugin_registry_reference;
use serde_json::Value;

pub fn is_portable_relative_plugin_path(plugin_path: &str) -> bool {
    if plugin_path == "." {
        return true;
    }
    if plugin_path.is_empty() || plugin_path.starts_with('/') || plugin_path.starts_with('\\') {
        return false;
    }
    let bytes = plugin_path.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return false;
    }
    if plugin_path.contains(':') {
        return false;
    }
    plugin_path
        .split(|c| c == '/' || c == '\\')
        .all(|part| !part.is_empty() && part != "." && part != "..")
}

fn split_plugin_path(reference: &str, scp: bool) -> (String, Option<String>) {
    let Some(separator) = reference.rfind(':') else {
        return (reference.to_string(), None);
    };
    let plugin_path = &reference[separator + 1..];
    if !is_portable_relative_plugin_path(plugin_path) {
        return (reference.to_string(), None);
    }
    if let Some(scheme_idx) = reference.find("://") {
        let path_start = reference[scheme_idx + 3..]
            .find('/')
            .map(|i| i + scheme_idx + 3);
        if path_start.is_none() || separator < path_start.unwrap() {
            return (reference.to_string(), None);
        }
    } else if scp {
        // /^[^/@\s]+@[^:\s]+:/
        let bytes = reference.as_bytes();
        let mut at: Option<usize> = None;
        for (i, &b) in bytes.iter().enumerate() {
            let c = b as char;
            if c == '/' || c == '@' || c.is_whitespace() {
                if c == '@' {
                    at = Some(i);
                }
                if c != '@' {
                    break;
                }
            }
        }
        if let Some(at_idx) = at {
            let mut colon: Option<usize> = None;
            let mut ok = at_idx > 0;
            for (i, &b) in bytes.iter().enumerate().skip(at_idx + 1) {
                let c = b as char;
                if c == ':' {
                    colon = Some(i);
                    break;
                }
                if c.is_whitespace() {
                    ok = false;
                    break;
                }
            }
            if ok {
                if let Some(cidx) = colon {
                    if cidx > at_idx + 1 && separator == cidx {
                        return (reference.to_string(), None);
                    }
                }
            }
        }
    }
    (
        reference[..separator].to_string(),
        Some(plugin_path.to_string()),
    )
}

fn is_directory_source(source: &str) -> bool {
    // /^(\.\.?(?:[/\\]|$)|\/|~|[A-Za-z]:[/\\]|\\\\)/
    if source == "." || source == ".." || source == "~" {
        return true;
    }
    if source.starts_with("./")
        || source.starts_with(".\\")
        || source.starts_with("../")
        || source.starts_with("..\\")
    {
        return true;
    }
    if source.starts_with('/') || source.starts_with('~') {
        return true;
    }
    let b = source.as_bytes();
    if b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':' {
        if b.len() == 2 {
            return true;
        }
        if b[2] == b'/' || b[2] == b'\\' {
            return true;
        }
    }
    if source.starts_with("\\\\") {
        return true;
    }
    false
}

fn ref_obj_omit(kind: &str, source: String, plugin_path: Option<String>) -> Value {
    // TS returns undefined for missing pluginPath; JSON drops it. Mirror that.
    let mut o = serde_json::Map::new();
    o.insert("kind".to_string(), Value::String(kind.to_string()));
    o.insert("source".to_string(), Value::String(source));
    if let Some(p) = plugin_path {
        o.insert("pluginPath".to_string(), Value::String(p));
    }
    Value::Object(o)
}

pub fn parse_plugin_source_reference(reference: &str) -> Value {
    let prefix = if reference.starts_with("npm:") {
        Some("npm:")
    } else if reference.starts_with("github:") {
        Some("github:")
    } else if reference.starts_with("git:") && !reference.starts_with("git://") {
        Some("git:")
    } else {
        None
    };
    let source = match prefix {
        Some(p) => &reference[p.len()..],
        None => reference,
    };
    let scp = prefix != Some("npm:");
    let (parsed_source, plugin_path) = split_plugin_path(source, scp);
    if prefix.is_none() && is_directory_source(&parsed_source) {
        return ref_obj_omit("directory", parsed_source, plugin_path);
    }
    if parse_plugin_registry_reference(reference, None).is_some() {
        return ref_obj_omit("managed", reference.to_string(), None);
    }
    let full_source = format!("{}{}", prefix.unwrap_or(""), parsed_source);
    ref_obj_omit("managed", full_source, plugin_path)
}

pub fn format_plugin_source_reference(
    source: &str,
    plugin_path: Option<&str>,
) -> Result<String, String> {
    let Some(plugin_path) = plugin_path else {
        return Ok(source.to_string());
    };
    if !is_portable_relative_plugin_path(plugin_path) {
        return Err("Plugin path must be a portable path relative to the repository".to_string());
    }
    Ok(format!("{source}:{plugin_path}"))
}

fn url_host(url: &str) -> Option<String> {
    let lower = url.to_ascii_lowercase();
    let rest = if lower.starts_with("https://") {
        &url[8..]
    } else if lower.starts_with("http://") {
        &url[7..]
    } else {
        return None;
    };
    let mut end = rest.len();
    for (i, c) in rest.char_indices() {
        if c == '/' || c == '?' || c == '#' {
            end = i;
            break;
        }
    }
    let authority = &rest[..end];
    if authority.is_empty() || authority.contains('@') || authority.contains('\\') {
        return None;
    }
    // host[:port], lowercase host
    if authority.starts_with('[') {
        let rb = authority.find(']')?;
        let name = &authority[..=rb];
        let after = &authority[rb + 1..];
        if after.is_empty() {
            return Some(name.to_ascii_lowercase());
        }
        if after.starts_with(':') && after[1..].chars().all(|c| c.is_ascii_digit()) {
            let p: u32 = after[1..].parse().ok()?;
            if p > 65535 {
                return None;
            }
            let def = if lower.starts_with("https://") {
                443
            } else {
                80
            };
            if p as u16 == def {
                return Some(name.to_ascii_lowercase());
            }
            return Some(format!("{}:{}", name.to_ascii_lowercase(), p));
        }
        return None;
    }
    if let Some(i) = authority.rfind(':') {
        if !authority[i + 1..].is_empty() && authority[i + 1..].chars().all(|c| c.is_ascii_digit())
        {
            let host = authority[..i].to_ascii_lowercase();
            let p: u32 = authority[i + 1..].parse().ok()?;
            if p > 65535 {
                return None;
            }
            let def = if lower.starts_with("https://") {
                443
            } else {
                80
            };
            if p as u16 == def {
                return Some(host);
            }
            return Some(format!("{host}:{p}"));
        }
    }
    Some(authority.to_ascii_lowercase())
}

pub fn format_plugin_identity(identity: &Value) -> String {
    let kind = identity.get("kind").and_then(Value::as_str).unwrap_or("");
    if kind == "directory" {
        return identity
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
    }
    if let Some(registry) = identity.get("registry") {
        let url = registry.get("url").and_then(Value::as_str).unwrap_or("");
        let id = registry.get("id").and_then(Value::as_str).unwrap_or("");
        let host = url_host(url).unwrap_or_else(|| url.to_string());
        return format!("{host}/{id}");
    }
    let source = if kind == "npm" {
        format!(
            "npm:{}",
            identity
                .get("packageName")
                .and_then(Value::as_str)
                .unwrap_or("")
        )
    } else {
        format!(
            "git:{}",
            identity.get("remote").and_then(Value::as_str).unwrap_or("")
        )
    };
    match identity.get("pluginPath") {
        None => format!("{source}:undefined"),
        Some(v) if v.as_str() == Some(".") => source,
        Some(v) => format!(
            "{source}:{}",
            agents_kernel_js::js_text::js_value_to_string(v)
        ),
    }
}

pub fn format_plugin_installation(installation: &Value) -> String {
    let identity = installation.get("identity").cloned().unwrap_or(Value::Null);
    let id_str = format_plugin_identity(&identity);
    let kind = identity.get("kind").and_then(Value::as_str).unwrap_or("");
    let revision = if kind == "git" {
        installation
            .get("currentRevision")
            .and_then(Value::as_str)
            .map(|s| s.chars().take(12).collect::<String>())
    } else {
        installation
            .get("currentRevision")
            .and_then(Value::as_str)
            .map(|s| s.to_string())
    };
    match revision {
        Some(r) if !r.is_empty() => format!("{id_str} · {r}"),
        _ => id_str,
    }
}
