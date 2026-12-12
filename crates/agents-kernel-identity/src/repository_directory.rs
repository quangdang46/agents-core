//! Port of `packages/cli/src/commands/worktree/repository-directory.ts`.
//!
//! `cwd` falls back to `process.cwd()` in TS; the port takes the effective
//! cwd explicitly. An `instance` daemon target resolves the directory,
//! an `endpoint` target passes it through unchanged.

/// `resolveRepositoryDirectory`.
pub fn resolve_repository_directory(cwd: &str, is_instance: bool) -> String {
    if is_instance {
        agents_kernel_git::git_rev_parse_path::posix_resolve(cwd, "")
    } else {
        cwd.to_string()
    }
}
