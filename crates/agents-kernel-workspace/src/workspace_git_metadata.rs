//! Port of `packages/server/src/server/workspace-git-metadata.ts`.
//!
//! `parseGitHubRepoFromRemote` delegates to the already-ported
//! `parse_git_hub_remote_url`; `slugify` to the ported `branch_slug`.
//! `posix_basename` mirrors `node:path` POSIX `basename` (the daemon runs
//! POSIX paths here; TS imports the platform `basename`).

use agents_kernel_forge::branch_slug::slugify;
use agents_kernel_forge::git_remote::parse_git_hub_remote_url;

/// `parseGitHubRepoFromRemote`.
pub fn parse_github_repo_from_remote(remote_url: &str) -> Option<String> {
    parse_git_hub_remote_url(remote_url).map(|identity| identity.repo)
}

/// `parseGitHubRepoNameFromRemote`: repo after the last `/`, or null.
pub fn parse_github_repo_name_from_remote(remote_url: &str) -> Option<String> {
    let repo = parse_github_repo_from_remote(remote_url)?;
    repo.rsplit('/')
        .next()
        .filter(|name| !name.is_empty())
        .map(str::to_string)
}

/// `basename` (POSIX): last segment after trimming trailing separators;
/// `"/"` and `""` yield `""` (node returns "" for both).
pub fn posix_basename(p: &str) -> &str {
    let trimmed = p.trim_end_matches('/');
    match trimmed.rfind('/') {
        Some(idx) => &trimmed[idx + 1..],
        None => trimmed,
    }
}

/// `deriveProjectSlug`.
pub fn derive_project_slug(cwd: &str, remote_url: Option<&str>) -> String {
    let github_repo_name = remote_url.and_then(parse_github_repo_name_from_remote);
    let source_name = github_repo_name
        .as_deref()
        .unwrap_or_else(|| posix_basename(cwd));
    let slug = slugify(source_name);
    if slug.is_empty() {
        "untitled".to_string()
    } else {
        slug
    }
}

/// `deriveProjectServiceSlug`: slug + first 8 hex chars of sha256(projectId).
pub fn derive_project_service_slug(project_id: &str, root_path: &str) -> String {
    let identity = &crate::sha256::sha256_hex(project_id.as_bytes())[..8];
    format!("{}-{}", derive_project_slug(root_path, None), identity)
}
