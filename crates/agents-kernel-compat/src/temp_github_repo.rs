//! Port of `packages/server/src/server/test-utils/temp-github-repo.ts`.
//! Random/time seams are explicit.

pub const TEMP_GITHUB_REPO_PREFIX: &str = "paseotmp-";

pub fn create_temp_github_repo_name(category: &str, now_ms: i64, rand_suffix: &str) -> String {
    format!("{TEMP_GITHUB_REPO_PREFIX}{category}-{now_ms}-{rand_suffix}")
}
