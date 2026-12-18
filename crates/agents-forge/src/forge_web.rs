//! Port of the pure parts of `packages/server/src/server/forge-web.ts`.
//!
//! `forgeWebForResolution` depends on `resolution.service.getReferenceRepository`
//! being present; at the napi boundary that is an explicit `has_lookup: bool`.
//! `resolveForgeWebReference` awaits an async lookup — the caller passes the
//! already-settled outcome (`Ok(Option<ref>)` / `Err`) explicitly, so the
//! retry bookkeeping stays pure. The retry delay is injected by the harness
//! (TS constant `REFERENCE_REPOSITORY_RETRY_MS = 60_000`).

use serde_json::{json, Value};

/// Strip credentials from a remote URL for cache storage:
/// userinfo (`https://user:token@host/...`, `https://token@host/...`,
/// scp-like `user:token@host:path`) and any query/fragment (token
/// carriers) are removed. Returns `None` when the URL carries no
/// credential — plain remotes, `ssh://git@host/...`, and scp-like
/// `git@host:path` (a login name, not a secret) keep their verbatim
/// form, so existing cache keys do not change.
fn stripped_credential_remote(remote_url: &str) -> Option<String> {
    let Some(scheme_end) = remote_url.find("://") else {
        return stripped_scp_remote(remote_url);
    };
    let scheme = &remote_url[..scheme_end];
    let rest = &remote_url[scheme_end + 3..];
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let tail = &rest[authority_end..];
    let (userinfo, host_port) = match authority.rfind('@') {
        Some(at) => (Some(&authority[..at]), &authority[at + 1..]),
        None => (None, authority),
    };
    let has_credential = match userinfo {
        Some(userinfo) => {
            userinfo.contains(':')
                || scheme.eq_ignore_ascii_case("http")
                || scheme.eq_ignore_ascii_case("https")
        }
        None => false,
    };
    let has_query = tail.contains(['?', '#']);
    if !has_credential && !has_query {
        return None;
    }
    let path_end = tail.find(['?', '#']).unwrap_or(tail.len());
    Some(format!("{scheme}://{host_port}{}", &tail[..path_end]))
}

/// Scp-like form (`[user[:password]@]host:path`, no scheme):
/// a `:` in the userinfo is a password/token and strips to
/// `host:path`, exactly like the URL form strips to
/// `scheme://host/path`; a bare login (`git@host:path`) and a
/// plain `host:path` keep their verbatim form. Query/fragment
/// token carriers strip either way.
fn stripped_scp_remote(remote_url: &str) -> Option<String> {
    let (userinfo, host_path) = match remote_url.rfind('@') {
        Some(at) => (Some(&remote_url[..at]), &remote_url[at + 1..]),
        None => (None, remote_url),
    };
    let colon = host_path.find(':')?;
    let host = &host_path[..colon];
    let path = &host_path[colon + 1..];
    // Not scp-like: empty host/path, or a `/`/`?`/`#` before
    // the colon means the `@` sat in a path segment, not in
    // an authority.
    if host.is_empty()
        || path.is_empty()
        || host.contains(['/', '?', '#'])
        || userinfo.is_some_and(|userinfo| userinfo.is_empty())
    {
        return None;
    }
    let has_credential = userinfo.is_some_and(|userinfo| userinfo.contains(':'));
    let has_query = path.contains(['?', '#']);
    if !has_credential && !has_query {
        return None;
    }
    let path_end = path.find(['?', '#']).unwrap_or(path.len());
    Some(format!("{host}:{}", &path[..path_end]))
}

/// Cache key for a forge-web entry. Plain remotes keep the
/// `forge\0remoteUrl` form; a credential-bearing remote is
/// keyed by its stripped form plus a hash of the full URL, so
/// the secret never lands in a cache key/entry while a
/// credential rotation still misses the cache and re-looks-up.
/// The hash is process-local cache identity only, never stored
/// or compared across processes.
pub fn forge_web_remote_key(forge: &str, remote_url: &str) -> String {
    match stripped_credential_remote(remote_url) {
        None => format!("{forge}\0{remote_url}"),
        Some(stripped) => {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            remote_url.hash(&mut hasher);
            format!("{forge}\0{stripped}#{:016x}", hasher.finish())
        }
    }
}

/// `forgeWebForResolution({ remoteUrl, resolution: {forge, host}, previous, nowMs }, hasLookup)`.
/// The stored entry carries the credential-stripped `remoteUrl`
/// (see [`forge_web_remote_key`]); the lookup itself still
/// receives the operator's original remote from the caller.
pub fn forge_web_for_resolution(
    remote_url: &str,
    forge: &str,
    host: &str,
    previous: Option<&Value>,
    now_ms: i64,
    has_lookup: bool,
) -> Value {
    let remote_key = forge_web_remote_key(forge, remote_url);
    if let Some(prev) = previous {
        if prev.get("remoteKey").and_then(Value::as_str) == Some(remote_key.as_str()) {
            return prev.clone();
        }
    }
    let stored_url =
        stripped_credential_remote(remote_url).unwrap_or_else(|| remote_url.to_string());
    json!({
        "remoteUrl": stored_url,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_remote_is_stripped_and_hashed_in_key_and_entry() {
        // Assembled fake credential, never a real secret shape.
        let fake = ["planted", "fake", "credential"].join("-");
        let remote = format!("https://user:{fake}@github.com/o/r.git");
        let entry = forge_web_for_resolution(&remote, "github", "github.com", None, 7, true);
        let rendered = entry.to_string();
        assert!(!rendered.contains(&fake), "secret in entry: {rendered}");
        assert_eq!(entry["remoteUrl"], "https://github.com/o/r.git");
        let key = entry["remoteKey"].as_str().unwrap();
        assert!(
            key.starts_with("github\0https://github.com/o/r.git#"),
            "{key}"
        );
        assert_eq!(key, forge_web_remote_key("github", &remote));

        // Same remote hits the cache; a rotated credential
        // misses (different hash) without storing either secret.
        let same =
            forge_web_for_resolution(&remote, "github", "github.com", Some(&entry), 9, false);
        assert_eq!(same, entry);
        let rotated = format!(
            "https://user:{}@github.com/o/r.git",
            ["other", "fake"].join("-")
        );
        assert_ne!(
            forge_web_remote_key("github", &rotated),
            forge_web_remote_key("github", &remote)
        );

        // Token-only userinfo and query-carried tokens strip too.
        let token_only = format!("https://{fake}@github.com/o/r.git?access_token={fake}");
        let entry = forge_web_for_resolution(&token_only, "github", "github.com", None, 7, true);
        assert!(!entry.to_string().contains(&fake), "{entry}");
        assert_eq!(entry["remoteUrl"], "https://github.com/o/r.git");
    }

    #[test]
    fn scp_credential_remote_is_stripped_and_hashed_in_key_and_entry() {
        // Scp-like user:token@host:path has no `://`, so it
        // used to bypass stripping entirely: the token landed
        // verbatim in the cache key and the stored entry.
        let fake = ["planted", "fake", "credential"].join("-");
        let remote = format!("user:{fake}@github.com:owner/repo.git");
        let entry = forge_web_for_resolution(&remote, "github", "github.com", None, 7, true);
        let rendered = entry.to_string();
        assert!(!rendered.contains(&fake), "secret in entry: {rendered}");
        assert_eq!(entry["remoteUrl"], "github.com:owner/repo.git");
        let key = entry["remoteKey"].as_str().unwrap();
        assert!(
            key.starts_with("github\0github.com:owner/repo.git#"),
            "{key}"
        );
        assert_eq!(key, forge_web_remote_key("github", &remote));

        // Same remote hits; a rotated token misses via the
        // hash, storing neither secret.
        let same =
            forge_web_for_resolution(&remote, "github", "github.com", Some(&entry), 9, false);
        assert_eq!(same, entry);
        let rotated = format!(
            "user:{}@github.com:owner/repo.git",
            ["other", "fake"].join("-")
        );
        assert_ne!(
            forge_web_remote_key("github", &rotated),
            forge_web_remote_key("github", &remote)
        );

        // Query/fragment token carriers strip on scp form too.
        let with_query = format!("user:{fake}@github.com:owner/repo.git?access_token={fake}");
        let entry = forge_web_for_resolution(&with_query, "github", "github.com", None, 7, true);
        assert!(!entry.to_string().contains(&fake), "{entry}");
        assert_eq!(entry["remoteUrl"], "github.com:owner/repo.git");
    }

    #[test]
    fn plain_and_ssh_login_remotes_keep_verbatim_key_and_entry() {
        for remote in [
            "https://github.com/o/r.git",
            "ssh://git@github.com/o/r.git",
            "git@github.com:o/r.git",
        ] {
            let entry = forge_web_for_resolution(remote, "github", "github.com", None, 7, true);
            assert_eq!(entry["remoteUrl"], remote);
            assert_eq!(entry["remoteKey"], format!("github\0{remote}"));
        }
    }
}
