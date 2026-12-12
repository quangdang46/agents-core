//! Remote-key assembly port of `packages/server/src/server/project-key.ts`.
//!
//! seam: TS precomputes `selected_path` (realpath-aware relative) and
//! `canonical_local_path` (resolved + normalized). Rust does string assembly only.

use agents_kernel_forge::git_remote::{is_git_hub_host, parse_git_remote_location};

pub fn derive_project_key(
    root_path: &str,
    remote_url: Option<&str>,
    selected_path: Option<&str>,
    canonical_local_path: &str,
    server_id: Option<&str>,
) -> String {
    if let Some(remote_url) = remote_url {
        if let Some(remote) = parse_git_remote_location(remote_url) {
            let host = match &remote.port {
                Some(port) => format!("{}:{}", remote.host, port),
                None => remote.host.clone(),
            };
            let path = if is_git_hub_host(&remote.host) {
                remote.path.to_lowercase()
            } else {
                remote.path.clone()
            };
            let remote_key = format!("remote:{host}/{path}");
            return match selected_path {
                Some(sel) if !sel.is_empty() => {
                    format!("{}#subdir:{}", remote_key, sel.replace('\\', "/"))
                }
                _ => remote_key,
            };
        }
    }
    let _ = root_path;
    match server_id {
        Some(id) if !id.is_empty() => format!("host:{id}:{canonical_local_path}"),
        _ => canonical_local_path.to_string(),
    }
}

pub fn derive_project_grouping_display_name(
    root_path: &str,
    remote_url: Option<&str>,
    selected_path: Option<&str>,
) -> String {
    if let Some(sel) = selected_path {
        if !sel.is_empty() {
            return last_path_segment(root_path);
        }
    }
    if let Some(url) = remote_url {
        if let Some(remote) = parse_git_remote_location(url) {
            let segs: Vec<&str> = remote.path.split('/').filter(|s| !s.is_empty()).collect();
            if !segs.is_empty() {
                let start = if segs.len() >= 2 { segs.len() - 2 } else { 0 };
                let joined = segs[start..].join("/");
                if !joined.is_empty() {
                    return joined;
                }
            }
        }
    }
    last_path_segment(root_path)
}

pub fn last_path_segment(input: &str) -> String {
    let segs: Vec<&str> = input
        .split(|c: char| c == '/' || c == '\\')
        .filter(|s| !s.is_empty())
        .collect();
    segs.last()
        .map(|s| (*s).to_string())
        .unwrap_or_else(|| input.to_string())
}

pub fn looks_like_windows_path(value: &str) -> bool {
    let b = value.as_bytes();
    if b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && (b[2] == b'\\' || b[2] == b'/')
    {
        return true;
    }
    // /^[/\\]{2}[^/\\]+[/\\][^/\\]+/
    if b.len() >= 4 {
        let is_sep = |c: u8| c == b'/' || c == b'\\';
        if is_sep(b[0]) && is_sep(b[1]) {
            let mut i = 2usize;
            while i < b.len() && !is_sep(b[i]) {
                i += 1;
            }
            if i > 2 && i < b.len() {
                i += 1;
                if i < b.len() {
                    return true;
                }
            }
        }
    }
    false
}
