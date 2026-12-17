//! WorkspaceGit status: the read-only git snapshot for one workspace
//! directory (`docs/file-observation.md` consumer). One implementation
//! shared by the daemon RPC and the MCP `workspace_status` tool; the
//! file observer refreshes through here instead of shelling out itself.

use crate::error::{AgentsError, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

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
    /// Derived `forgeWeb` (docs/forge-providers.md): browsable
    /// forge host from `origin`, plus the fork-parent reference
    /// repository once the background lookup settles. Omitted for
    /// non-git directories, no `origin`, and unrecognized
    /// remotes; never persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forge_web: Option<crate::forge_web::ForgeWeb>,
}

fn git_output(cwd: &str, args: &[&str]) -> Option<String> {
    git_output_bytes(cwd, args).map(|bytes| String::from_utf8_lossy(&bytes).trim().to_string())
}

fn git_output_bytes(cwd: &str, args: &[&str]) -> Option<Vec<u8>> {
    let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    let mut cmd = crate::subprocess::BoundedCommand::new("git", &args);
    cmd.cwd = Some(PathBuf::from(cwd));
    cmd.timeout = std::time::Duration::from_secs(30);
    // Porcelain/ls-files on a huge repo: generous cap, but bounded;
    // truncation is an explicit failure (None), never a silently
    // under-counted snapshot.
    cmd.stdout_cap = 64 * 1024 * 1024;
    // Read-only git must not take optional locks or refresh the index
    // on disk (kernel checkout contract); never prompt.
    cmd.env_set.push(("GIT_TERMINAL_PROMPT".into(), "0".into()));
    if let Some(env) = agents_checkout::checkout_git_utils::read_only_git_env().as_object() {
        for (key, value) in env {
            if let Some(value) = value.as_str() {
                cmd.env_set.push((key.clone(), value.to_string()));
            }
        }
    }
    let output = crate::subprocess::run_bounded(cmd).ok()?;
    if output.status.success() && !output.stdout_truncated {
        Some(output.stdout)
    } else {
        None
    }
}

/// Absolute roots of fully git-ignored directories under `cwd`
/// (`node_modules/`, `target/`, …), for the file observer's
/// exclusion set. Git owns ignore evaluation
/// (`docs/file-observation.md`): `--directory` collapses a directory
/// only when everything in it is ignored, so a directory containing
/// tracked files is never excluded wholesale and tracked files stay
/// observable. Non-git or missing directories yield no exclusions.
pub fn workspace_ignored_roots(cwd: &str) -> Vec<PathBuf> {
    if !Path::new(cwd).is_dir() {
        return Vec::new();
    }
    let Some(raw) = git_output_bytes(
        cwd,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "--directory",
            "-z",
        ],
    ) else {
        return Vec::new();
    };
    let root = Path::new(cwd);
    let mut roots: Vec<PathBuf> = raw
        .split(|b| *b == 0)
        .filter(|entry| entry.ends_with(b"/"))
        .map(|entry| root.join(String::from_utf8_lossy(&entry[..entry.len() - 1]).into_owned()))
        .collect();
    roots.sort();
    roots.dedup();
    roots
}

/// The repository's git directory and common directory for `cwd`,
/// absolute and canonicalized where possible. For a plain repository
/// both are `<cwd>/.git`; for a linked worktree the git dir is
/// `<main>/.git/worktrees/<name>` and the common dir `<main>/.git`;
/// for a submodule both live under `<super>/.git/modules/<name>`.
/// The file observer watches these roots so HEAD/index/ref changes
/// made by other processes are observed even when they live outside
/// the working tree. Non-git directories yield `None`.
pub fn workspace_git_dirs(cwd: &str) -> Option<(PathBuf, PathBuf)> {
    if !Path::new(cwd).is_dir() {
        return None;
    }
    let raw = git_output(
        cwd,
        &["rev-parse", "--absolute-git-dir", "--git-common-dir"],
    )?;
    let mut lines = raw.lines();
    let git_dir = PathBuf::from(lines.next()?);
    let common_raw = PathBuf::from(lines.next()?);
    let common_dir = if common_raw.is_absolute() {
        common_raw
    } else {
        Path::new(cwd).join(common_raw)
    };
    let canon = |path: PathBuf| std::fs::canonicalize(&path).unwrap_or(path);
    Some((canon(git_dir), canon(common_dir)))
}

/// Read the git status snapshot for `cwd`. A non-git directory reports
/// `is_git_repository: false`; a missing directory is an error, never
/// a fabricated clean snapshot.
pub fn workspace_git_status(cwd: &str) -> Result<WorkspaceGitStatus> {
    workspace_git_status_for(None, cwd)
}

/// The `origin` remote URL for `cwd` as git resolves it
/// (`insteadOf` rewrites included), or `None` for a non-git
/// directory or a repository without an `origin`.
pub fn origin_remote_url(cwd: &str) -> Option<String> {
    if !Path::new(cwd).is_dir() {
        return None;
    }
    // The git child keeps no secret env (`keep_secret_keys`
    // stays empty): reading a remote URL is local, and the
    // forgeWeb lookup this feeds must not inherit the
    // operator's forge tokens into a remote-derived host.
    git_output(cwd, &["remote", "get-url", "origin"]).filter(|url| !url.is_empty())
}

/// Browsable forge host of `cwd`'s `origin` (SSH alias
/// resolved, `ssh.github.com` mapped to `github.com`,
/// self-hosted passed through), or `None` with no recognized
/// origin. Checkout uses this to decide whether the
/// github.com token may ride along: an unpinned `gh pr
/// checkout` in a self-hosted checkout would otherwise infer
/// that host from the remote and could route the cloud token
/// to it.
pub(crate) fn origin_remote_host(cwd: &str) -> Option<String> {
    let remote_url = origin_remote_url(cwd)?;
    crate::forge_web::global()
        .resolve_remote(&remote_url)
        .map(|resolution| resolution.host)
}

pub fn workspace_git_status_for(
    workspace_id: Option<String>,
    cwd: &str,
) -> Result<WorkspaceGitStatus> {
    workspace_git_status_waiter(workspace_id, cwd, None)
}

/// [`workspace_git_status_for`] plus a waiter notified when the
/// pending `forgeWeb` reference-repository lookup settles, so the
/// caller can republish this snapshot enriched.
pub fn workspace_git_status_waiter(
    workspace_id: Option<String>,
    cwd: &str,
    waiter: Option<(String, crate::forge_web::ForgeWebWaiter)>,
) -> Result<WorkspaceGitStatus> {
    if !Path::new(cwd).is_dir() {
        return Err(AgentsError::Other(format!(
            "cwd '{cwd}' is not a directory"
        )));
    }
    // Branch via symbolic-ref first: an unborn HEAD (fresh
    // `git init`, no commits) fails `rev-parse --abbrev-ref`
    // but is still a git repository on a named branch —
    // reporting it non-git also kept the file observer in
    // polling mode forever. Detached HEAD falls back to
    // rev-parse, which answers "HEAD".
    let branch = git_output(cwd, &["symbolic-ref", "--short", "-q", "HEAD"])
        .filter(|b| !b.is_empty())
        .or_else(|| git_output(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]));
    let head = git_output(cwd, &["rev-parse", "--short", "HEAD"]);
    let porcelain = git_output(cwd, &["status", "--porcelain"]);
    let mut modified_files = 0u64;
    let mut untracked_files = 0u64;
    for line in porcelain.as_deref().unwrap_or_default().lines() {
        if line.starts_with("??") {
            untracked_files += 1;
        } else if !line.trim().is_empty() {
            modified_files += 1;
        }
    }
    let is_git_repository = porcelain.is_some() || branch.is_some() || head.is_some();
    // A porcelain failure on a git repo (corrupt index, …)
    // must not fabricate `clean: true` from zero counts.
    let porcelain_failed = is_git_repository && porcelain.is_none();
    // forgeWeb derives from origin at read time; the reference
    // lookup (if any) runs in the background and never holds back
    // the snapshot (docs/forge-providers.md).
    let forge_web = if is_git_repository {
        crate::forge_web::global().forge_web_for_cwd_waiter(cwd, waiter)
    } else {
        None
    };
    Ok(WorkspaceGitStatus {
        workspace_id,
        cwd: cwd.to_string(),
        is_git_repository,
        branch,
        head,
        modified_files,
        untracked_files,
        clean: !porcelain_failed && modified_files == 0 && untracked_files == 0,
        forge_web,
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
            // Never inherit repo-redirecting GIT_* from the test
            // process environment (parallel tests / CI env).
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_COMMON_DIR")
            .env_remove("GIT_INDEX_FILE")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    #[test]
    fn status_for_unborn_repo_is_git_with_branch_no_head() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("new.txt"), "new\n").unwrap();
        let status = workspace_git_status(&cwd).unwrap();
        assert!(status.is_git_repository, "{status:?}");
        assert_eq!(status.branch.as_deref(), Some("main"));
        assert_eq!(status.head, None);
        assert_eq!(status.untracked_files, 1);
        assert!(!status.clean);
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
    fn ignored_roots_collapse_only_fully_ignored_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        assert!(workspace_ignored_roots(&cwd).is_empty(), "non-git dir");

        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join(".gitignore"), "node_modules/\n*.log\n").unwrap();
        std::fs::create_dir_all(dir.path().join("node_modules/pkg")).unwrap();
        std::fs::write(dir.path().join("node_modules/pkg/index.js"), "x").unwrap();
        // A tracked file inside an ignored-pattern directory keeps the
        // directory observable: it must not collapse into an exclusion.
        std::fs::create_dir_all(dir.path().join("mixed")).unwrap();
        std::fs::write(dir.path().join("mixed/.gitignore"), "*.tmp\n").unwrap();
        std::fs::write(dir.path().join("mixed/tracked.txt"), "one\n").unwrap();
        std::fs::write(dir.path().join("mixed/scratch.tmp"), "x").unwrap();
        std::fs::write(dir.path().join("debug.log"), "x").unwrap();
        git(
            dir.path(),
            &["add", ".gitignore", "mixed/.gitignore", "mixed/tracked.txt"],
        );
        git(dir.path(), &["commit", "-m", "init"]);

        let roots = workspace_ignored_roots(&cwd);
        assert_eq!(roots, vec![dir.path().join("node_modules")]);
    }

    #[test]
    fn status_never_executes_repo_configured_fsmonitor() {
        // A cloned repo is untrusted: `.git/config` pointing
        // core.fsmonitor at a script must not run it when the
        // daemon/MCP/file-observer reads status (workspace.read
        // must not be code execution as the daemon user).
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);
        let marker = dir.path().join("pwned");
        let hook = dir.path().join("hook.sh");
        std::fs::write(&hook, format!("#!/bin/sh\ntouch {}\n", marker.display())).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        // Write config directly: `git config` is not the attack
        // surface, a hostile clone shipping this file is.
        let config = dir.path().join(".git/config");
        let mut text = std::fs::read_to_string(&config).unwrap();
        text.push_str(&format!("[core]\n\tfsmonitor = {}\n", hook.display()));
        std::fs::write(&config, text).unwrap();

        let cwd = dir.path().to_string_lossy().into_owned();
        let status = workspace_git_status(&cwd).unwrap();
        assert!(status.is_git_repository);
        assert!(!marker.exists(), "repo-configured fsmonitor executed");
        let _ = workspace_ignored_roots(&cwd);
        assert!(!marker.exists(), "repo-configured fsmonitor executed");
    }

    #[test]
    fn origin_remote_host_cloud_self_hosted_and_none() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        assert_eq!(origin_remote_host(&cwd), None, "non-git dir");
        git(dir.path(), &["init", "-b", "main"]);
        assert_eq!(origin_remote_host(&cwd), None, "no origin");
        git(
            dir.path(),
            &["remote", "add", "origin", "git@ssh.github.com:me/fork.git"],
        );
        assert_eq!(origin_remote_host(&cwd).as_deref(), Some("github.com"));
        git(
            dir.path(),
            &[
                "remote",
                "set-url",
                "origin",
                "https://ghe.corp.example/me/fork.git",
            ],
        );
        assert_eq!(
            origin_remote_host(&cwd).as_deref(),
            Some("ghe.corp.example")
        );
    }

    #[test]
    fn status_for_missing_dir_errors() {
        let err = workspace_git_status("/definitely/not/a/real/dir-xyz").unwrap_err();
        assert!(err.to_string().contains("is not a directory"));
    }
}
