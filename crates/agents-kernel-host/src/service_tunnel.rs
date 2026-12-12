//! Pure service-tunnel slug/id helpers
//! (`packages/server/src/server/tunnels/service-tunnels.ts`).
//! Async open/close/list stays TS.

pub const SERVICE_TUNNEL_EXPOSURE_PREFIX: &str = "service:";
pub const MAX_TUNNEL_SLUG_LENGTH: usize = 63;

pub fn build_service_tunnel_exposure_id(workspace_id: &str, script_name: &str) -> String {
    format!("{SERVICE_TUNNEL_EXPOSURE_PREFIX}{workspace_id}:{script_name}")
}

pub fn parse_service_tunnel_exposure_id(exposure_id: &str) -> Option<(String, String)> {
    let rest = exposure_id.strip_prefix(SERVICE_TUNNEL_EXPOSURE_PREFIX)?;
    let sep = rest.find(':')?;
    if sep == 0 {
        return None;
    }
    let workspace_id = &rest[..sep];
    let script_name = &rest[sep + 1..];
    if workspace_id.is_empty() || script_name.is_empty() {
        return None;
    }
    Some((workspace_id.to_string(), script_name.to_string()))
}

pub fn to_tunnel_slug_label(value: &str) -> String {
    // ponytail: TS `String.normalize("NFKD")` + combining-mark strip; Rust std has no
    // Unicode normalization, so this is ASCII-folding approximation for ASCII labels.
    // Non-ASCII labels fall back to `untitled`-class handling via char filtering.
    let lowered = value.to_lowercase();
    let mut out = String::new();
    let mut last_dash = true; // suppress leading dashes like TS `^-+`
    for c in lowered.chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            out.push(c);
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    let trimmed = out.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "untitled".to_string()
    } else {
        trimmed
    }
}

fn fnv1a_hex(value: &str) -> String {
    let mut hash: u32 = 0x811c9dc5;
    for c in value.encode_utf16() {
        hash ^= c as u32;
        hash = hash.wrapping_mul(0x01000193);
    }
    format!("{hash:08x}")
}

pub fn build_service_tunnel_slug(
    script_name: &str,
    branch_name: Option<&str>,
    project_name: &str,
) -> String {
    let mut parts: Vec<String> = vec![to_tunnel_slug_label(script_name)];
    let branch = branch_name.map(|b| b.trim()).filter(|b| !b.is_empty());
    let is_default = branch.is_none() || branch == Some("main") || branch == Some("master");
    if !is_default {
        parts.push(to_tunnel_slug_label(branch.unwrap()));
    }
    parts.push(to_tunnel_slug_label(project_name));
    let combined = parts.join("--");
    if combined.chars().count() <= MAX_TUNNEL_SLUG_LENGTH {
        return combined;
    }
    let suffix = fnv1a_hex(&combined);
    let max_prefix = MAX_TUNNEL_SLUG_LENGTH.saturating_sub(suffix.len() + 2);
    let mut prefix_chars: Vec<char> = combined.chars().take(max_prefix).collect();
    while prefix_chars.last() == Some(&'-') {
        prefix_chars.pop();
    }
    let prefix: String = if prefix_chars.is_empty() {
        "svc".to_string()
    } else {
        prefix_chars.into_iter().collect()
    };
    format!("{prefix}--{suffix}")
}
