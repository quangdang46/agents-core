//! Pure checkout status payload projection
//! (`packages/server/src/server/checkout/status-projection.ts`).

use serde_json::{Map, Value};

fn val(obj: &Value, key: &str) -> Value {
    obj.get(key).cloned().unwrap_or(Value::Null)
}

fn set(m: &mut Map<String, Value>, key: &str, v: Value) {
    m.insert(key.to_string(), v);
}

pub fn build_checkout_status_payload_from_snapshot(
    cwd: &str,
    request_id: &str,
    snapshot: &Value,
) -> Result<Value, String> {
    let git = snapshot.get("git").ok_or("missing git")?;
    let is_git = git.get("isGit").and_then(|v| v.as_bool()).unwrap_or(false);
    if !is_git {
        let mut m = Map::new();
        set(&mut m, "cwd", Value::String(cwd.to_string()));
        set(&mut m, "isGit", Value::Bool(false));
        for k in [
            "repoRoot",
            "currentBranch",
            "isDirty",
            "baseRef",
            "aheadBehind",
            "upstreamRef",
            "aheadOfOrigin",
            "behindOfOrigin",
            "remoteUrl",
        ] {
            set(&mut m, k, Value::Null);
        }
        set(&mut m, "hasRemote", Value::Bool(false));
        set(&mut m, "isAgentsOwnedWorktree", Value::Bool(false));
        set(&mut m, "isPaseoOwnedWorktree", Value::Bool(false));
        set(&mut m, "error", Value::Null);
        set(&mut m, "requestId", Value::String(request_id.to_string()));
        return Ok(Value::Object(m));
    }
    if val(git, "repoRoot").is_null() || val(git, "isDirty").is_null() {
        return Err(
            "Workspace git snapshot is missing required checkout status fields".to_string(),
        );
    }
    let owned = git
        .get("isAgentsOwnedWorktree")
        .or_else(|| git.get("isPaseoOwnedWorktree"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if owned && (val(git, "mainRepoRoot").is_null() || val(git, "baseRef").is_null()) {
        return Err(
            "Workspace git snapshot is missing required worktree status fields".to_string(),
        );
    }
    let mut m = Map::new();
    set(&mut m, "cwd", Value::String(cwd.to_string()));
    set(&mut m, "isGit", Value::Bool(true));
    set(&mut m, "repoRoot", val(git, "repoRoot"));
    set(&mut m, "mainRepoRoot", val(git, "mainRepoRoot"));
    set(&mut m, "currentBranch", val(git, "currentBranch"));
    set(&mut m, "isDirty", val(git, "isDirty"));
    set(&mut m, "baseRef", val(git, "baseRef"));
    set(&mut m, "baseRefExact", val(git, "baseRefExact"));
    set(&mut m, "comparisonBaseRef", val(git, "comparisonBaseRef"));
    set(&mut m, "aheadBehind", val(git, "aheadBehind"));
    set(&mut m, "upstreamRef", val(git, "upstreamRef"));
    set(&mut m, "aheadOfOrigin", val(git, "aheadOfOrigin"));
    set(&mut m, "behindOfOrigin", val(git, "behindOfOrigin"));
    set(&mut m, "upstreamState", val(git, "upstreamState"));
    set(&mut m, "hasRemote", val(git, "hasRemote"));
    set(&mut m, "pullRemote", val(git, "pullRemote"));
    set(&mut m, "pushRemote", val(git, "pushRemote"));
    set(&mut m, "firstPushRemote", val(git, "firstPushRemote"));
    set(&mut m, "remoteUrl", val(git, "remoteUrl"));
    if let Some(fw) = snapshot.get("forgeWeb").filter(|v| !v.is_null()) {
        set(&mut m, "forgeWeb", fw.clone());
    }
    set(&mut m, "isAgentsOwnedWorktree", Value::Bool(owned));
    set(&mut m, "isPaseoOwnedWorktree", Value::Bool(owned));
    set(&mut m, "error", Value::Null);
    set(&mut m, "requestId", Value::String(request_id.to_string()));
    Ok(Value::Object(m))
}

pub fn normalize_checkout_pr_status_payload(status: Option<&Value>, forge: Option<&str>) -> Value {
    let Some(status) = status.filter(|v| !v.is_null()) else {
        return Value::Null;
    };
    let mut m = Map::new();
    if let Some(f) = forge.filter(|s| !s.is_empty()) {
        set(&mut m, "forge", Value::String(f.to_string()));
    }
    for k in [
        "number",
        "url",
        "title",
        "state",
        "repoOwner",
        "repoName",
        "baseRefName",
        "headRefName",
        "isMerged",
    ] {
        set(&mut m, k, val(status, k));
    }
    if let Some(v) = status.get("checksStatus") {
        if !v.is_null() {
            set(&mut m, "checksStatus", v.clone());
        }
    }
    if let Some(v) = status.get("reviewDecision") {
        if !v.is_null() {
            set(&mut m, "reviewDecision", v.clone());
        }
    }
    let is_draft = status
        .get("isDraft")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    set(&mut m, "isDraft", Value::Bool(is_draft));
    let mergeable = status
        .get("mergeable")
        .cloned()
        .filter(|v| !v.is_null())
        .unwrap_or_else(|| Value::String("UNKNOWN".to_string()));
    set(&mut m, "mergeable", mergeable);
    let checks = status
        .get("checks")
        .cloned()
        .filter(|v| !v.is_null())
        .unwrap_or_else(|| Value::Array(vec![]));
    set(&mut m, "checks", checks);
    let project_path = status
        .get("projectPath")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| {
            let owner = status.get("repoOwner").and_then(|v| v.as_str())?;
            let name = status.get("repoName").and_then(|v| v.as_str())?;
            Some(format!("{owner}/{name}"))
        });
    if let Some(pp) = project_path {
        set(&mut m, "projectPath", Value::String(pp));
    }
    if let Some(fs) = status.get("forgeSpecific").filter(|v| !v.is_null()) {
        set(&mut m, "forgeSpecific", fs.clone());
        if fs.get("forge").and_then(|v| v.as_str()) == Some("github") {
            if let Some(obj) = fs.as_object() {
                let mut github = obj.clone();
                github.remove("forge");
                set(&mut m, "github", Value::Object(github));
            }
        }
    }
    Value::Object(m)
}

pub fn build_checkout_pr_status_payload_from_snapshot(
    cwd: &str,
    request_id: &str,
    snapshot: &Value,
) -> Value {
    let forge_obj = snapshot.get("forge").cloned().unwrap_or(Value::Null);
    let forge = forge_obj
        .get("forge")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let mut m = Map::new();
    set(&mut m, "cwd", Value::String(cwd.to_string()));
    set(
        &mut m,
        "status",
        normalize_checkout_pr_status_payload(forge_obj.get("pullRequest"), forge.as_deref()),
    );
    set(
        &mut m,
        "githubFeaturesEnabled",
        val(&forge_obj, "featuresEnabled"),
    );
    set(&mut m, "authState", val(&forge_obj, "authState"));
    if let Some(f) = forge.as_ref().filter(|s| !s.is_empty()) {
        set(&mut m, "forge", Value::String(f.clone()));
    }
    let err = forge_obj.get("error").filter(|v| !v.is_null());
    match err {
        Some(e) => set(
            &mut m,
            "error",
            serde_json::json!({"code":"UNKNOWN","message": val(e,"message")}),
        ),
        None => set(&mut m, "error", Value::Null),
    }
    set(&mut m, "requestId", Value::String(request_id.to_string()));
    Value::Object(m)
}
