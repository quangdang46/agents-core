//! Port of `packages/protocol/src/branch-slug.ts`.
//!
//! JS `.length` counts UTF-16 code units, so the length checks count UTF-16
//! units, not Rust chars. After slugification the text is ASCII-only, where
//! the two coincide.

/// `MAX_SLUG_LENGTH`.
pub const MAX_SLUG_LENGTH: i64 = 50;

/// Result of `validateBranchSlug`; `error` is absent when valid, like the TS
/// object literal.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct BranchSlugValidation {
    pub valid: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn invalid(error: &str) -> BranchSlugValidation {
    BranchSlugValidation {
        valid: false,
        error: Some(error.to_string()),
    }
}

/// `validateBranchSlug` — check order and messages mirror TS exactly.
pub fn validate_branch_slug(slug: &str) -> BranchSlugValidation {
    if slug.is_empty() {
        return invalid("Branch name cannot be empty");
    }
    if slug.encode_utf16().count() > 100 {
        return invalid("Branch name too long (max 100 characters)");
    }
    // TS pattern `/^[a-z0-9-/]+$/`: the `-` between `9` and `/` is a literal
    // in JS (no `9`–`/` range), so the allowed set is a-z, 0-9, `-`, `/`.
    if !slug
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '/')
    {
        return invalid(
            "Branch name must contain only lowercase letters, numbers, hyphens, and forward slashes",
        );
    }
    if slug.starts_with('-') || slug.ends_with('-') {
        return invalid("Branch name cannot start or end with a hyphen");
    }
    if slug.contains("--") {
        return invalid("Branch name cannot have consecutive hyphens");
    }
    // A slug also names a worktree path under a root: a leading
    // slash would make `root.join(slug)` absolute and escape the
    // root, a trailing slash / empty segment (`a//b`) is not a
    // valid git ref component either, and a segment may not
    // start or end with a hyphen. Reject all of them here so
    // every consumer (branch name and path alike) is safe.
    if slug.starts_with('/') || slug.ends_with('/') || slug.contains("//") {
        return invalid("Branch name cannot start or end with a slash or contain empty segments");
    }
    if slug
        .split('/')
        .any(|segment| segment.starts_with('-') || segment.ends_with('-'))
    {
        return invalid("Branch name segments cannot start or end with a hyphen");
    }
    BranchSlugValidation {
        valid: true,
        error: None,
    }
}

/// `slugify` — lowercase, collapse each run of non `[a-z0-9]` chars to one
/// `-`, trim leading/trailing `-`, then apply the 50-char limit (cutting at
/// the last hyphen when it sits past the halfway point).
pub fn slugify(input: &str) -> String {
    let mut slug = String::new();
    let mut in_separator = false;
    for c in input.to_lowercase().chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            slug.push(c);
            in_separator = false;
        } else if !slug.is_empty() && !in_separator {
            slug.push('-');
            in_separator = true;
        }
    }
    let slug = slug.trim_end_matches('-');
    if slug.len() <= MAX_SLUG_LENGTH as usize {
        return slug.to_string();
    }
    let truncated = &slug[..MAX_SLUG_LENGTH as usize];
    match truncated.rfind('-') {
        Some(last) if (last as i64) > MAX_SLUG_LENGTH / 2 => truncated[..last].to_string(),
        _ => truncated.trim_end_matches('-').to_string(),
    }
}
