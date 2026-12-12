//! WorkspaceGit status: the read-only git snapshot for one workspace
//! directory (`docs/file-observation.md` consumer). One implementation
//! shared by the daemon RPC and the MCP `workspace_status` tool; the
//! file observer refreshes through here instead of shelling out itself.

use crate::error::{AgentsError, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Git snapshot for one workspace directory. Field names are the wire
/// shape (`workspace.git.status` RPC, MCP `workspace_status` tool).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceGitStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub cwd: String,
    pub is_git_repository: bool,
    pub branch: Option<String>,
    pub head: Option<String>,
    pub modified_files: u64,
    pub untracked_files: u64,
    pub clean: bool,
}

fn git_output(cwd: &str, args: &[&str]) -> Option<String> {
    let mut command = std::process::Command::new("git");
    command.args(args).current_dir(cwd);
    // Read-only git must not take optional locks or refresh the index
    // on disk (kernel checkout contract).
    if let Some(env) = agents_kernel_checkout::checkout_git_utils::read_only_git_env().as_object() {
        for (key, value) in env {
            if let Some(value) = value.as_str() {
                command.env(key, value);
            }
        }
    }
    let output = command.output().ok()?;
    if output.status.success() {
        Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
    } else {
        None
    }
}

/// Read the git status snapshot for `cwd`. A non-git directory reports
/// `is_git_repository: false`; a missing directory is an error, never
/// a fabricated clean snapshot.
pub fn workspace_git_status(cwd: &str) -> Result<WorkspaceGitStatus> {
    workspace_git_status_for(None, cwd)
}

pub fn workspace_git_status_for(
    workspace_id: Option<String>,
    cwd: &str,
) -> Result<WorkspaceGitStatus> {
    if !Path::new(cwd).is_dir() {
        return Err(AgentsError::Other(format!(
            "cwd '{cwd}' is not a directory"
        )));
    }
    let branch = git_output(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]);
    let head = git_output(cwd, &["rev-parse", "--short", "HEAD"]);
    let porcelain = git_output(cwd, &["status", "--porcelain"]).unwrap_or_default();
    let mut modified_files = 0u64;
    let mut untracked_files = 0u64;
    for line in porcelain.lines() {
        if line.starts_with("??") {
            untracked_files += 1;
        } else if !line.trim().is_empty() {
            modified_files += 1;
        }
    }
    Ok(WorkspaceGitStatus {
        workspace_id,
        cwd: cwd.to_string(),
        is_git_repository: branch.is_some(),
        branch,
        head,
        modified_files,
        untracked_files,
        clean: modified_files == 0 && untracked_files == 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git(dir: &Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    #[test]
    fn status_for_real_git_repo_and_non_git_dir() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        let status = workspace_git_status(&cwd).unwrap();
        assert!(!status.is_git_repository);
        assert!(status.clean);

        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);
        let status = workspace_git_status_for(Some("ws-1".into()), &cwd).unwrap();
        assert!(status.is_git_repository);
        assert_eq!(status.workspace_id.as_deref(), Some("ws-1"));
        assert_eq!(status.branch.as_deref(), Some("main"));
        assert!(status.head.is_some());
        assert!(status.clean);

        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        std::fs::write(dir.path().join("new.txt"), "new\n").unwrap();
        let status = workspace_git_status(&cwd).unwrap();
        assert_eq!(status.modified_files, 1);
        assert_eq!(status.untracked_files, 1);
        assert!(!status.clean);
    }

    #[test]
    fn status_for_missing_dir_errors() {
        let err = workspace_git_status("/definitely/not/a/real/dir-xyz").unwrap_err();
        assert!(err.to_string().contains("is not a directory"));
    }
}
