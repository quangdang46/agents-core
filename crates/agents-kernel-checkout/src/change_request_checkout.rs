//! Port of `packages/server/src/utils/change-request-checkout.ts`.
//!
//! `normalizeForgeOwnerForBranch` lowercases with full Unicode folding
//! (`toLowerCase`); the regex that follows is ASCII-only, so non-ASCII
//! folds simply fail validation, matching TS.

use serde_json::json;

/// `buildPullHeadCheckoutRefs`.
pub fn build_pull_head_checkout_refs(number: i64) -> Vec<serde_json::Value> {
    vec![
        json!({"remoteName": "origin", "remoteRef": format!("refs/pull/{number}/head")}),
        json!({"remoteName": "upstream", "remoteRef": format!("refs/pull/{number}/head")}),
    ]
}

/// `normalizeForgeOwnerForBranch`.
pub fn normalize_forge_owner_for_branch(owner: Option<&str>) -> Option<String> {
    let normalized = owner
        .map(agents_kernel_js::js_text::js_trim)
        .map(str::to_lowercase)
        .unwrap_or_default();
    let mut chars = normalized.chars();
    let valid_start = chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    let valid_rest = normalized
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '.' || c == '-');
    if !valid_start || !valid_rest || normalized.is_empty() {
        return None;
    }
    if normalized.contains("..") || normalized.ends_with('.') || normalized.ends_with(".lock") {
        return None;
    }
    Some(normalized)
}

/// `buildForkLocalBranchName`.
pub fn build_fork_local_branch_name(
    head_ref: &str,
    number: i64,
    is_cross_repository: bool,
    head_owner_login: Option<&str>,
    head_ref_kind: Option<&str>,
) -> String {
    let pull_ref_fallback = format!("pr-{number}");
    let head_segment: &str = if head_ref_kind == Some("pull-ref") {
        &pull_ref_fallback
    } else {
        head_ref
    };
    if !is_cross_repository {
        return head_segment.to_string();
    }
    match normalize_forge_owner_for_branch(head_owner_login) {
        None => {
            if head_segment == pull_ref_fallback {
                head_segment.to_string()
            } else {
                format!("{pull_ref_fallback}/{head_segment}")
            }
        }
        Some(owner) => format!("{owner}/{head_segment}"),
    }
}
