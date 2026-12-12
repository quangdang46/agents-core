//! Pure helpers from `packages/protocol/src/plugin-registry.ts`.
//! Schemas/types stay TS-owned.

use agents_kernel_forge::git_remote::{
    is_git_hub_host, parse_git_hub_remote_identity, parse_git_remote_location,
};
use agents_kernel_js::js_text::js_trim;
use serde_json::{json, Map, Value};

const DEFAULT_PLUGIN_REGISTRY_URL: &str = "https://plugins.paseo.sh";

fn plugin_registry_id_valid(id: &str) -> bool {
    // ^[a-z0-9]+(?:-[a-z0-9]+)*\/[a-z0-9]+(?:-[a-z0-9]+)*$
    let mut parts = id.split('/');
    let (Some(owner), Some(name), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    is_slug_segment(owner) && is_slug_segment(name)
}

fn is_slug_segment(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let bytes = s.as_bytes();
    if bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
        return false;
    }
    let mut prev_dash = false;
    for &b in bytes {
        let ok = b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
        if !ok {
            return false;
        }
        if b == b'-' && prev_dash {
            return false;
        }
        prev_dash = b == b'-';
    }
    true
}

pub fn parse_plugin_registry_reference(source: &str, default_url: Option<&str>) -> Option<Value> {
    let default_url = default_url.unwrap_or(DEFAULT_PLUGIN_REGISTRY_URL);
    let segments: Vec<&str> = source.split('/').collect();
    if segments.len() == 2 && plugin_registry_id_valid(source) {
        let url = default_url.trim_end_matches('/').to_string();
        return Some(json!({"url": url, "id": source}));
    }
    if segments.len() != 3 {
        return None;
    }
    let host = segments[0];
    if host.is_empty() || !host.chars().any(|c| c == '.' || c == ':') {
        return None;
    }
    if host.chars().any(|c| matches!(c, '@' | '?' | '#' | '\\')) {
        return None;
    }
    let id = format!("{}/{}", segments[1], segments[2]);
    if !plugin_registry_id_valid(&id) {
        return None;
    }
    // Mirror new URL(`https://${host}`).origin for ASCII hosts.
    let origin = https_origin_from_host(host)?;
    Some(json!({"url": origin, "id": id}))
}

fn https_origin_from_host(host: &str) -> Option<String> {
    // Minimal: lowercase hostname, keep port unless default 443. Reject obvious bad chars.
    if host.is_empty() || host.chars().any(|c| c.is_whitespace() || c == '/') {
        return None;
    }
    // IPv6 in brackets
    if host.starts_with('[') {
        let end = host.find(']')?;
        let name = &host[..=end];
        let rest = &host[end + 1..];
        let port = parse_port_suffix(rest)?;
        let mut out = format!("https://{}", name.to_ascii_lowercase());
        if let Some(p) = port {
            if p != 443 {
                out.push_str(&format!(":{p}"));
            }
        }
        return Some(out);
    }
    let (name, port) = match host.rfind(':') {
        Some(i)
            if host[i + 1..].chars().all(|c| c.is_ascii_digit()) && !host[i + 1..].is_empty() =>
        {
            (&host[..i], parse_port_suffix(&host[i..])?)
        }
        Some(_) => (host, None), // colon in non-port position (unlikely given validation)
        None => (host, None),
    };
    if name.is_empty()
        || name
            .chars()
            .any(|c| matches!(c, '@' | '?' | '#' | '\\' | '/' | '[' | ']'))
    {
        return None;
    }
    let mut out = format!("https://{}", name.to_ascii_lowercase());
    if let Some(p) = port {
        if p != 443 {
            out.push_str(&format!(":{p}"));
        }
    }
    Some(out)
}

fn parse_port_suffix(rest: &str) -> Option<Option<u16>> {
    if rest.is_empty() {
        return Some(None);
    }
    if !rest.starts_with(':') {
        return None;
    }
    let p = &rest[1..];
    if p.is_empty() || !p.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let n: u32 = p.parse().ok()?;
    if n > 65535 {
        return None;
    }
    Some(Some(n as u16))
}

pub fn plugin_media_kind(url: &str) -> &'static str {
    // new URL(url).pathname.split(".").pop()?.toLowerCase() ?? ""
    let path = url_pathname(url).unwrap_or_else(|| url.to_string());
    let ext = path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    if ext == "mp4" || ext == "webm" {
        "video"
    } else {
        "image"
    }
}

fn url_pathname(url: &str) -> Option<String> {
    // Minimal: find scheme://authority/path
    let i = url.find("://")?;
    let rest = &url[i + 3..];
    let path_start = rest.find('/').unwrap_or(rest.len());
    let after = &rest[path_start..];
    let end = after.find(|c| c == '?' || c == '#').unwrap_or(after.len());
    Some(after[..end].to_string())
}

pub fn plugin_known_health_grade(grade: &str) -> Option<&'static str> {
    match grade {
        "excellent" => Some("excellent"),
        "good" => Some("good"),
        "fair" => Some("fair"),
        "low" => Some("low"),
        _ => None,
    }
}

pub fn plugin_known_review_status(status: &str) -> Option<&'static str> {
    match status {
        "passed" => Some("passed"),
        "passed_with_notes" => Some("passed_with_notes"),
        "unreviewed" => Some("unreviewed"),
        _ => None,
    }
}

pub fn plugin_health_score(grade: &str) -> i64 {
    match grade {
        "excellent" => 4,
        "good" => 3,
        "fair" => 2,
        "low" => 1,
        _ => 2,
    }
}

pub fn plugin_health_tone(grade: &str) -> &'static str {
    if grade == "excellent" || grade == "good" {
        "success"
    } else if grade == "low" {
        "danger"
    } else {
        "warning"
    }
}

pub fn plugin_review_tone(status: &str) -> &'static str {
    if status == "passed" {
        "success"
    } else if status == "passed_with_notes" {
        "warning"
    } else {
        "danger"
    }
}

pub fn plugin_review_note_count(listing: &Value, detail: Option<&Value>) -> i64 {
    if let Some(detail) = detail {
        if let Some(review) = detail.get("review") {
            if let Some(notes) = review.get("notes").and_then(Value::as_array) {
                return notes.len() as i64;
            }
        }
    }
    listing
        .get("scorecardSummary")
        .and_then(|s| s.get("review"))
        .and_then(|r| r.get("noteCount"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
}

pub fn plugin_scorecard_glance(listing: &Value, detail: Option<&Value>) -> Value {
    let health_grade = detail
        .and_then(|d| d.get("health"))
        .and_then(|h| h.get("grade"))
        .and_then(Value::as_str)
        .or_else(|| {
            listing
                .get("scorecardSummary")
                .and_then(|s| s.get("health"))
                .and_then(|h| h.get("grade"))
                .and_then(Value::as_str)
        });
    let review = detail.and_then(|d| d.get("review")).or_else(|| {
        listing
            .get("scorecardSummary")
            .and_then(|s| s.get("review"))
    });
    let mut out = Map::new();
    if let Some(grade) = health_grade {
        out.insert(
            "health".to_string(),
            json!({
                "grade": grade,
                "score": plugin_health_score(grade),
                "tone": plugin_health_tone(grade),
            }),
        );
    }
    if let Some(review) = review {
        let status = review.get("status").and_then(Value::as_str).unwrap_or("");
        let score = review.get("score").cloned().unwrap_or(Value::Null);
        out.insert(
            "review".to_string(),
            json!({
                "status": status,
                "score": score,
                "tone": plugin_review_tone(status),
            }),
        );
    }
    Value::Object(out)
}

pub fn plugin_safe_https_url(value: Option<&str>) -> Option<String> {
    let value = value?;
    if value.is_empty() {
        return None;
    }
    let u = parse_simple_https_url(value)?;
    Some(u.to_string_value())
}

pub fn plugin_safe_links(plugin: &Value) -> Vec<Value> {
    let mut links = Vec::new();
    let Some(arr) = plugin.get("links").and_then(Value::as_array) else {
        return links;
    };
    for entry in arr {
        let Some(url) = entry.get("url").and_then(Value::as_str) else {
            continue;
        };
        let Some(safe) = plugin_safe_https_url(Some(url)) else {
            continue;
        };
        let Some(label) = entry.get("label").and_then(Value::as_str) else {
            continue;
        };
        let mut o = Map::new();
        o.insert("label".to_string(), Value::String(label.to_string()));
        o.insert("url".to_string(), Value::String(safe));
        if let Some(icon) = entry.get("icon").and_then(Value::as_str) {
            o.insert("icon".to_string(), Value::String(icon.to_string()));
        }
        links.push(Value::Object(o));
    }
    links
}

#[derive(Clone, Debug)]
struct SimpleHttpsUrl {
    host: String,
    port: Option<u16>,
    path: String,
    search: String,
    hash: String,
    raw_host_for_case: String,
}

impl SimpleHttpsUrl {
    fn to_string_value(&self) -> String {
        let mut out = format!("https://{}", self.raw_host_for_case);
        if let Some(p) = self.port {
            if p != 443 {
                out.push_str(&format!(":{p}"));
            }
        }
        out.push_str(&self.path);
        out.push_str(&self.search);
        out.push_str(&self.hash);
        out
    }
    fn hostname_lower(&self) -> String {
        self.host.to_ascii_lowercase()
    }
}

fn parse_simple_https_url(value: &str) -> Option<SimpleHttpsUrl> {
    let lower = value.to_ascii_lowercase();
    if !lower.starts_with("https://") {
        return None;
    }
    let rest = &value[8..];
    let mut end = rest.len();
    for (i, c) in rest.char_indices() {
        if c == '/' || c == '?' || c == '#' {
            end = i;
            break;
        }
    }
    let authority = &rest[..end];
    let suffix = &rest[end..];
    if authority.is_empty()
        || authority.contains('@')
        || authority.contains('\\')
        || authority.contains(' ')
    {
        return None;
    }
    let (raw_host, port) = if authority.starts_with('[') {
        let rb = authority.find(']')?;
        let name = &authority[..=rb];
        let after = &authority[rb + 1..];
        (name.to_string(), parse_port_suffix(after).flatten())
    } else {
        match authority.rfind(':') {
            Some(i)
                if !authority[i + 1..].is_empty()
                    && authority[i + 1..].chars().all(|c| c.is_ascii_digit()) =>
            {
                let n: u32 = authority[i + 1..].parse().ok()?;
                if n > 65535 {
                    return None;
                }
                (authority[..i].to_string(), Some(n as u16))
            }
            Some(_) => return None,
            None => (authority.to_string(), None),
        }
    };
    if raw_host.is_empty() {
        return None;
    }
    let mut search = String::new();
    let mut hash = String::new();
    let mut cur = suffix;
    let path = if cur.starts_with('/') {
        let endp = cur.find(|c| c == '?' || c == '#').unwrap_or(cur.len());
        let p = cur[..endp].to_string();
        cur = &cur[endp..];
        p
    } else {
        "/".to_string()
    };
    if cur.starts_with('?') {
        let endq = cur.find('#').unwrap_or(cur.len());
        search = cur[..endq].to_string();
        cur = &cur[endq..];
    }
    if cur.starts_with('#') {
        hash = cur.to_string();
    }
    // JS URL normalizes hostname lowercase in toString()
    let host_norm = raw_host.to_ascii_lowercase();
    Some(SimpleHttpsUrl {
        host: host_norm.clone(),
        port,
        path,
        search,
        hash,
        raw_host_for_case: host_norm,
    })
}

fn funding_platform_alias(key: &str) -> Option<&'static str> {
    match key {
        "github" | "githubsponsors" | "gh" | "ghsponsors" => Some("github"),
        "kofi" => Some("kofi"),
        "buymeacoffee" | "bmc" => Some("buymeacoffee"),
        "opencollective" | "oc" => Some("opencollective"),
        "patreon" => Some("patreon"),
        "polar" | "polarsh" => Some("polar"),
        "liberapay" => Some("liberapay"),
        "paypal" | "paypalme" => Some("paypal"),
        _ => None,
    }
}

fn infer_funding_platform_from_url(url: &str) -> Option<&'static str> {
    let parsed = parse_simple_https_url(url)?;
    let host = parsed.hostname_lower();
    let host = host.strip_prefix("www.").unwrap_or(&host).to_string();
    let path = parsed.path.to_ascii_lowercase();
    if host == "github.com" {
        let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        return if segs.first().copied() == Some("sponsors") && segs.len() >= 2 {
            Some("github")
        } else {
            None
        };
    }
    if host == "ko-fi.com" {
        return Some("kofi");
    }
    if host == "buymeacoffee.com" || host == "buymeacoff.ee" {
        return Some("buymeacoffee");
    }
    if host == "opencollective.com" {
        return Some("opencollective");
    }
    if host == "patreon.com" {
        return Some("patreon");
    }
    if host == "polar.sh" {
        return Some("polar");
    }
    if host == "liberapay.com" {
        return Some("liberapay");
    }
    if host == "paypal.me" {
        return Some("paypal");
    }
    if host == "paypal.com"
        && (path.starts_with("/paypalme/")
            || path.starts_with("/donate")
            || path.starts_with("/cgi-bin/webscr"))
    {
        return Some("paypal");
    }
    None
}

pub fn normalize_plugin_funding_platform(
    platform: Option<&str>,
    url: Option<&str>,
) -> Option<&'static str> {
    let key = platform.map(js_trim).unwrap_or("");
    let key: String = key
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    if !key.is_empty() {
        if let Some(alias) = funding_platform_alias(&key) {
            return Some(alias);
        }
    }
    if let Some(url) = url {
        return infer_funding_platform_from_url(url);
    }
    None
}

fn canonical_funding_url_key(url: &str) -> String {
    let Some(parsed) = parse_simple_https_url(url) else {
        return url.to_string();
    };
    let hostname = parsed.hostname_lower();
    let hostname = hostname
        .strip_prefix("www.")
        .unwrap_or(&hostname)
        .to_string();
    let host = match parsed.port {
        Some(p) if p != 443 => format!("{hostname}:{p}"),
        _ => hostname.clone(),
    };
    let trimmed_path = parsed.path.trim_end_matches('/').to_string();
    let case_insensitive = matches!(
        hostname.as_str(),
        "github.com"
            | "ko-fi.com"
            | "buymeacoffee.com"
            | "buymeacoff.ee"
            | "opencollective.com"
            | "patreon.com"
            | "polar.sh"
            | "liberapay.com"
            | "paypal.me"
            | "paypal.com"
    );
    let path = if case_insensitive {
        trimmed_path.to_ascii_lowercase()
    } else {
        trimmed_path
    };
    format!("{}{}{}{}", host, path, parsed.search, parsed.hash)
}

pub fn plugin_funding_links(plugin: &Value) -> Vec<Value> {
    let mut seen: Vec<String> = Vec::new();
    let mut links: Vec<Value> = Vec::new();
    let Some(arr) = plugin.get("funding").and_then(Value::as_array) else {
        return links;
    };
    for entry in arr {
        let Some(url) = entry.get("url").and_then(Value::as_str) else {
            continue;
        };
        let Some(safe_url) = plugin_safe_https_url(Some(url)) else {
            continue;
        };
        let dedup = canonical_funding_url_key(&safe_url);
        if seen.iter().any(|s| s == &dedup) {
            continue;
        }
        seen.push(dedup);
        let platform = normalize_plugin_funding_platform(
            entry.get("platform").and_then(Value::as_str),
            Some(&safe_url),
        );
        let label = entry
            .get("label")
            .and_then(Value::as_str)
            .map(js_trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string());
        let mut o = Map::new();
        o.insert("url".to_string(), Value::String(safe_url));
        if let Some(p) = platform {
            o.insert("platform".to_string(), Value::String(p.to_string()));
        }
        if let Some(l) = label {
            o.insert("label".to_string(), Value::String(l));
        }
        links.push(Value::Object(o));
    }
    links
}

fn github_repo_slug(repository_url: &str) -> Option<String> {
    let location = parse_git_remote_location(repository_url)?;
    if !is_git_hub_host(&location.host) {
        return None;
    }
    let first_two: String = location
        .path
        .split('/')
        .take(2)
        .collect::<Vec<_>>()
        .join("/");
    let identity = parse_git_hub_remote_identity(&first_two)?;
    Some(identity.repo)
}

pub fn plugin_report_bug_url(repository_url: &str) -> Option<String> {
    let repo = github_repo_slug(repository_url)?;
    Some(format!("https://github.com/{repo}/issues/new"))
}

pub fn plugin_releases_url(repository_url: &str) -> Option<String> {
    let repo = github_repo_slug(repository_url)?;
    Some(format!("https://github.com/{repo}/releases"))
}

pub fn plugin_revision_destination_kind(revision: &Value) -> &'static str {
    let kind = revision.get("kind").and_then(Value::as_str).unwrap_or("");
    if kind == "npm" {
        return "npm";
    }
    if revision.get("tag").and_then(Value::as_str).is_some() {
        return "release";
    }
    if revision.get("commit").and_then(Value::as_str).is_some() {
        return "commit";
    }
    "source"
}

pub fn plugin_revision_badge(revision: &Value) -> String {
    let kind = revision.get("kind").and_then(Value::as_str).unwrap_or("");
    let tag = revision.get("tag").and_then(Value::as_str);
    let commit = revision.get("commit").and_then(Value::as_str);
    if kind == "git" {
        if let (Some(_tag), Some(commit)) = (tag, commit) {
            let short: String = commit.chars().take(7).collect();
            return format!("git · {short}");
        }
    }
    kind.to_string()
}

pub fn plugin_author_count(plugins: &[Value], owner: &str) -> i64 {
    let mut count: i64 = 0;
    for p in plugins {
        let Some(id) = p.get("id").and_then(Value::as_str) else {
            continue;
        };
        let p_owner = id.split('/').next().unwrap_or("");
        if p_owner == owner {
            count += 1;
        }
    }
    if count > 0 {
        count
    } else {
        1
    }
}

pub fn select_related_plugins(
    plugins: &[Value],
    current: &Value,
    limit: Option<i64>,
    installs_by_id: Option<&Value>,
) -> Vec<Value> {
    let limit = limit.unwrap_or(6).max(0) as usize;
    let current_id = current.get("id").and_then(Value::as_str).unwrap_or("");
    let current_owner = current_id.split('/').next().unwrap_or("");
    let current_categories: Vec<String> = current
        .get("categories")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();

    struct Scored {
        index: usize,
        relevance: i64,
        installs: i64,
        candidate: Value,
    }
    let mut scored: Vec<Scored> = Vec::new();
    for (index, candidate) in plugins.iter().enumerate() {
        let cid = candidate.get("id").and_then(Value::as_str).unwrap_or("");
        if cid == current_id {
            continue;
        }
        let mut shared: i64 = 0;
        if let Some(cats) = candidate.get("categories").and_then(Value::as_array) {
            for c in cats {
                if let Some(s) = c.as_str() {
                    if current_categories.iter().any(|x| x == s) {
                        shared += 1;
                    }
                }
            }
        }
        let cand_owner = cid.split('/').next().unwrap_or("");
        let same_owner: i64 = if cand_owner == current_owner { 1 } else { 0 };
        let installs = installs_by_id
            .and_then(|m| m.get(cid))
            .and_then(Value::as_i64)
            .or_else(|| candidate.get("installs").and_then(Value::as_i64))
            .unwrap_or(0);
        scored.push(Scored {
            index,
            relevance: shared * 4 + same_owner * 2,
            installs,
            candidate: candidate.clone(),
        });
    }
    scored.sort_by(|a, b| {
        b.relevance
            .cmp(&a.relevance)
            .then(b.installs.cmp(&a.installs))
            .then(a.index.cmp(&b.index))
    });
    scored
        .into_iter()
        .take(limit)
        .map(|s| s.candidate)
        .collect()
}

pub fn plugin_revisions(plugin: &Value) -> Vec<Value> {
    if let Some(history) = plugin.get("history").and_then(Value::as_array) {
        if !history.is_empty() {
            return history.clone();
        }
    }
    let repo_url = plugin
        .get("repository")
        .and_then(|r| r.get("url"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let repo_url = repo_url.trim_end_matches('/').to_string();
    let artifact = plugin.get("artifact");
    let artifact_kind = artifact
        .and_then(|a| a.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let updated_at = plugin.get("updatedAt").cloned().unwrap_or(Value::Null);
    let repo_commit = plugin
        .get("repository")
        .and_then(|r| r.get("commit"))
        .and_then(Value::as_str);
    if artifact_kind == "npm" {
        let pkg = artifact
            .and_then(|a| a.get("package"))
            .and_then(Value::as_str);
        let version = artifact
            .and_then(|a| a.get("version"))
            .and_then(Value::as_str);
        if let (Some(pkg), Some(version)) = (pkg, version) {
            let mut o = Map::new();
            o.insert("label".to_string(), Value::String(version.to_string()));
            o.insert("kind".to_string(), Value::String("npm".to_string()));
            o.insert("version".to_string(), Value::String(version.to_string()));
            if let Some(c) = repo_commit {
                o.insert("commit".to_string(), Value::String(c.to_string()));
            }
            o.insert("publishedAt".to_string(), updated_at);
            o.insert(
                "url".to_string(),
                Value::String(format!("https://www.npmjs.com/package/{pkg}/v/{version}")),
            );
            return vec![Value::Object(o)];
        }
    }
    let commit = artifact
        .and_then(|a| a.get("commit"))
        .and_then(Value::as_str)
        .or(repo_commit);
    let label = match commit {
        Some(c) => c.chars().take(7).collect::<String>(),
        None => artifact
            .and_then(|a| a.get("version"))
            .and_then(Value::as_str)
            .unwrap_or(artifact_kind)
            .to_string(),
    };
    let mut o = Map::new();
    o.insert("label".to_string(), Value::String(label));
    o.insert("kind".to_string(), Value::String(artifact_kind.to_string()));
    if let Some(c) = commit {
        o.insert("commit".to_string(), Value::String(c.to_string()));
    }
    o.insert("publishedAt".to_string(), updated_at);
    let url = match (commit, github_repo_slug(&repo_url)) {
        (Some(c), Some(slug)) => Some(Value::String(format!(
            "https://github.com/{slug}/commit/{c}"
        ))),
        _ => plugin_safe_https_url(Some(&repo_url)).map(Value::String),
    };
    if let Some(u) = url {
        o.insert("url".to_string(), u);
    }
    vec![Value::Object(o)]
}
