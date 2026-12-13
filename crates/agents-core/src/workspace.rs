//! Projects, workspaces, and git worktrees.
//!
//! Ports `docs/data-model.md` §4–§5 (project registry, workspace registry)
//! and the placement rules in `docs/paseo-core-boundary.md`: a workspace is
//! a specific working directory within a project; `workspaceId` is an opaque
//! id and must never be parsed back into a path; `cwd` is the exact
//! execution directory, `worktreeRoot` the backing checkout root.

use crate::error::{AgentsError, Result};
use crate::ids::{new_project_id, new_workspace_id};
use crate::registry::write_json_atomic;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Project kind: git observation about `rootPath`, never a membership key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectKind {
    Git,
    NonGit,
}

/// One project record (`$HOME/projects/projects.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Project {
    pub project_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_key: Option<String>,
    pub root_path: String,
    pub kind: ProjectKind,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_icon_revision: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<DateTime<Utc>>,
}

impl Project {
    pub fn new(root_path: String) -> Self {
        let now = Utc::now();
        let display_name = PathBuf::from(&root_path)
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| root_path.clone());
        Project {
            project_id: new_project_id(),
            project_key: None,
            root_path,
            kind: ProjectKind::NonGit,
            display_name,
            custom_name: None,
            custom_icon_revision: None,
            created_at: now,
            updated_at: now,
            archived_at: None,
        }
    }

    pub fn name(&self) -> &str {
        self.custom_name.as_deref().unwrap_or(&self.display_name)
    }
}

/// How a workspace's directory is backed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceKind {
    LocalCheckout,
    Worktree,
    Directory,
}

/// One workspace record (`$HOME/projects/workspaces.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Workspace {
    pub workspace_id: String,
    pub project_id: String,
    pub cwd: String,
    pub kind: WorkspaceKind,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_branch: Option<String>,
    #[serde(default)]
    pub is_paseo_owned_worktree: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_repo_root: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    #[serde(default)]
    pub metadata: HashMap<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<bool>,
}

impl Workspace {
    pub fn new(project_id: String, cwd: String, kind: WorkspaceKind) -> Self {
        Self::with_id(new_workspace_id(), project_id, cwd, kind)
    }

    /// Workspace with a caller-assigned id (idempotent creation
    /// journals the assigned id before the record exists).
    pub fn with_id(
        workspace_id: String,
        project_id: String,
        cwd: String,
        kind: WorkspaceKind,
    ) -> Self {
        let now = Utc::now();
        let display_name = PathBuf::from(&cwd)
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| cwd.clone());
        Workspace {
            workspace_id,
            project_id,
            cwd,
            kind,
            display_name,
            title: None,
            branch: None,
            worktree_root: None,
            base_branch: None,
            is_paseo_owned_worktree: false,
            main_repo_root: None,
            created_at: now,
            updated_at: now,
            archived_at: None,
            labels: None,
            metadata: HashMap::new(),
            pinned_at: None,
            background: None,
        }
    }

    pub fn name(&self) -> &str {
        self.title.as_deref().unwrap_or(&self.display_name)
    }

    pub fn is_archived(&self) -> bool {
        self.archived_at.is_some()
    }
}

/// JSON registries for projects and workspaces.
#[derive(Debug)]
pub struct WorkspaceRegistry {
    home: PathBuf,
    pub projects: Vec<Project>,
    pub workspaces: Vec<Workspace>,
}

impl WorkspaceRegistry {
    pub fn new(home: impl Into<PathBuf>) -> Self {
        WorkspaceRegistry {
            home: home.into(),
            projects: Vec::new(),
            workspaces: Vec::new(),
        }
    }

    fn projects_path(&self) -> PathBuf {
        self.home.join("projects").join("projects.json")
    }

    fn workspaces_path(&self) -> PathBuf {
        self.home.join("projects").join("workspaces.json")
    }

    pub fn load(&mut self) -> Result<()> {
        self.projects = load_json_file(&self.projects_path())?;
        self.workspaces = load_json_file(&self.workspaces_path())?;
        Ok(())
    }

    pub fn save(&self) -> Result<()> {
        write_json_atomic(&self.projects_path(), &self.projects)?;
        write_json_atomic(&self.workspaces_path(), &self.workspaces)?;
        Ok(())
    }

    /// Find an active project by exact root (idempotent open), or create one.
    pub fn find_or_create_project(&mut self, root_path: &str) -> Result<Project> {
        if let Some(p) = self
            .projects
            .iter()
            .find(|p| p.root_path == root_path && p.archived_at.is_none())
        {
            return Ok(p.clone());
        }
        let project = Project::new(root_path.to_string());
        self.projects.push(project.clone());
        self.save()?;
        Ok(project)
    }

    pub fn get_project(&self, project_id: &str) -> Option<&Project> {
        self.projects.iter().find(|p| p.project_id == project_id)
    }

    pub fn create_workspace(
        &mut self,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
    ) -> Result<Workspace> {
        self.create_workspace_detailed(project_id, cwd, kind, None, HashMap::new())
    }

    /// Create a workspace whose backing checkout root and
    /// provenance metadata are known up front (for example a
    /// worktree created through a plugin worktree manager).
    /// `cwd` stays the exact execution directory.
    pub fn create_workspace_detailed(
        &mut self,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
        worktree_root: Option<String>,
        metadata: HashMap<String, Value>,
    ) -> Result<Workspace> {
        self.create_workspace_detailed_with_id(
            new_workspace_id(),
            project_id,
            cwd,
            kind,
            worktree_root,
            metadata,
        )
    }

    /// Detailed creation with a caller-assigned workspace id.
    #[allow(clippy::too_many_arguments)]
    pub fn create_workspace_detailed_with_id(
        &mut self,
        workspace_id: String,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
        worktree_root: Option<String>,
        metadata: HashMap<String, Value>,
    ) -> Result<Workspace> {
        if self.get_project(project_id).is_none() {
            return Err(AgentsError::ProjectNotFound(project_id.to_string()));
        }
        let mut ws = Workspace::with_id(workspace_id, project_id.to_string(), cwd, kind);
        ws.worktree_root = worktree_root;
        ws.metadata = metadata;
        self.workspaces.push(ws.clone());
        self.save()?;
        Ok(ws)
    }

    /// Native core-owned worktree record: recovery facts
    /// (branch/base/main root) persist so archive can remove and
    /// recovery can recreate the backing checkout.
    #[allow(clippy::too_many_arguments)]
    pub fn create_workspace_worktree(
        &mut self,
        project_id: &str,
        cwd: String,
        worktree_root: String,
        branch: String,
        base_branch: Option<String>,
        main_repo_root: String,
    ) -> Result<Workspace> {
        if self.get_project(project_id).is_none() {
            return Err(AgentsError::ProjectNotFound(project_id.to_string()));
        }
        let mut ws = Workspace::new(project_id.to_string(), cwd, WorkspaceKind::Worktree);
        ws.worktree_root = Some(worktree_root);
        ws.branch = Some(branch);
        ws.base_branch = base_branch;
        ws.main_repo_root = Some(main_repo_root);
        ws.is_paseo_owned_worktree = true;
        self.workspaces.push(ws.clone());
        self.save()?;
        Ok(ws)
    }

    /// Clear `archivedAt` (workspace unarchive/recovery).
    pub fn unarchive_workspace(&mut self, workspace_id: &str) -> Result<Workspace> {
        let ws = self
            .workspaces
            .iter_mut()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        ws.archived_at = None;
        ws.updated_at = Utc::now();
        let out = ws.clone();
        self.save()?;
        Ok(out)
    }

    pub fn get_workspace(&self, workspace_id: &str) -> Option<&Workspace> {
        self.workspaces
            .iter()
            .find(|w| w.workspace_id == workspace_id)
    }

    pub fn list_workspaces(&self, include_archived: bool) -> Vec<&Workspace> {
        self.list_workspaces_filtered(include_archived, true)
    }

    /// Discovery list: background workspaces are excluded unless
    /// `include_background` (docs/agent-lifecycle.md). Internal
    /// lifecycle callers keep using `list_workspaces`.
    pub fn list_workspaces_filtered(
        &self,
        include_archived: bool,
        include_background: bool,
    ) -> Vec<&Workspace> {
        self.workspaces
            .iter()
            .filter(|w| include_archived || !w.is_archived())
            .filter(|w| include_background || w.background != Some(true))
            .collect()
    }

    pub fn set_workspace_background(
        &mut self,
        workspace_id: &str,
        background: bool,
    ) -> Result<Workspace> {
        let ws = self
            .workspaces
            .iter_mut()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        ws.background = Some(background);
        ws.updated_at = Utc::now();
        let out = ws.clone();
        self.save()?;
        Ok(out)
    }

    /// Set or clear the user-visible title override (`title: null`
    /// in the data model means "use `displayName`"). A blank title
    /// clears the override instead of persisting an empty name.
    pub fn set_workspace_title(
        &mut self,
        workspace_id: &str,
        title: Option<&str>,
    ) -> Result<Workspace> {
        let ws = self
            .workspaces
            .iter_mut()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        ws.title = title
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(str::to_string);
        ws.updated_at = Utc::now();
        let out = ws.clone();
        self.save()?;
        Ok(out)
    }

    /// Replace the plugin-owned metadata object wholesale
    /// (`workspace.metadata.update.request`). The daemon validates
    /// shape/size; the core never reads a key.
    pub fn set_workspace_metadata(
        &mut self,
        workspace_id: &str,
        metadata: HashMap<String, Value>,
    ) -> Result<Workspace> {
        let ws = self
            .workspaces
            .iter_mut()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        ws.metadata = metadata;
        ws.updated_at = Utc::now();
        let out = ws.clone();
        self.save()?;
        Ok(out)
    }

    /// Archive a workspace (soft delete). Agents keep their `workspaceId`;
    /// history must not infer workspace lifecycle from agent state.
    pub fn archive_workspace(&mut self, workspace_id: &str) -> Result<Workspace> {
        let ws = self
            .workspaces
            .iter_mut()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        ws.archived_at = Some(Utc::now());
        ws.updated_at = Utc::now();
        let out = ws.clone();
        self.save()?;
        Ok(out)
    }
}

fn load_json_file<T: Default + for<'de> Deserialize<'de>>(path: &Path) -> Result<T> {
    match crate::read_to_string_capped(path, crate::MAX_STATE_FILE_BYTES) {
        Ok(text) => Ok(serde_json::from_str(&text)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(e.into()),
    }
}

// ---------------------------------------------------------------------------
// Git helpers (ports of small pure units)
// ---------------------------------------------------------------------------

/// Parsed git remote: `git@github.com:owner/repo.git` or an https URL.
///
/// Converged onto the contract-tested kernel parser
/// (`agents-forge::git_remote`); this wrapper only splits the
/// normalized remote path into owner/repo. Kernel semantics win over
/// the old local copy: any scp user (not just `git@`), explicit
/// ports are parsed instead of leaking into the host, hosts are
/// normalized, and malformed remotes the old copy accepted (extra
/// path segments still yield owner + first repo segment, matching
/// the kernel path normalization) follow the kernel contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitRemote {
    pub host: String,
    pub owner: String,
    pub repo: String,
}

pub fn parse_git_remote(url: &str) -> Option<GitRemote> {
    let location = agents_forge::git_remote::parse_git_remote_location(url)?;
    let path = location.path.trim_matches('/');
    let (owner, repo) = path.split_once('/')?;
    let repo = repo.split('/').next()?;
    if owner.is_empty() || repo.is_empty() {
        return None;
    }
    Some(GitRemote {
        host: location.host,
        owner: owner.to_string(),
        repo: repo.to_string(),
    })
}

/// Validate a git branch slug. Converged onto the kernel
/// `validate_branch_slug`: lowercase letters, digits, hyphens and
/// slashes only (uppercase, underscores and dots are invalid), no
/// leading/trailing or consecutive hyphens, max 100 characters.
pub fn is_valid_branch_slug(slug: &str) -> bool {
    agents_forge::branch_slug::validate_branch_slug(slug).valid
}

/// Slugify free text into a branch-safe slug. Converged onto the
/// kernel `slugify`: 50-char limit (the old local copy used 100),
/// truncating at the last hyphen past the halfway point.
pub fn slugify_branch(text: &str) -> String {
    agents_forge::branch_slug::slugify(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_remote_parses_both_shapes() {
        assert_eq!(
            parse_git_remote("git@github.com:quangdang46/agents-core.git"),
            Some(GitRemote {
                host: "github.com".into(),
                owner: "quangdang46".into(),
                repo: "agents-core".into(),
            })
        );
        assert_eq!(
            parse_git_remote("https://github.com/quangdang46/agents-core"),
            Some(GitRemote {
                host: "github.com".into(),
                owner: "quangdang46".into(),
                repo: "agents-core".into(),
            })
        );
        assert_eq!(parse_git_remote("not-a-remote"), None);
        assert_eq!(parse_git_remote("https://github.com/only-owner"), None);
        // Kernel semantics: explicit ssh port does not leak into the
        // host, and any scp user is accepted, not just `git@`.
        assert_eq!(
            parse_git_remote("ssh://git@github.com:2222/quangdang46/agents-core.git"),
            Some(GitRemote {
                host: "github.com".into(),
                owner: "quangdang46".into(),
                repo: "agents-core".into(),
            })
        );
        assert_eq!(
            parse_git_remote("deploy@git.example.com:team/app.git")
                .map(|r| (r.host, r.owner, r.repo)),
            Some(("git.example.com".into(), "team".into(), "app".into()))
        );
    }

    #[test]
    fn branch_slug_rules() {
        assert!(is_valid_branch_slug("feature/add-login"));
        assert!(is_valid_branch_slug("fix-1"));
        assert!(!is_valid_branch_slug(""));
        assert!(!is_valid_branch_slug("a..b"));
        assert!(!is_valid_branch_slug("-lead"));
        assert!(!is_valid_branch_slug("trail."));
        assert_eq!(
            slugify_branch("Fix the Failing Test!"),
            "fix-the-failing-test"
        );
        assert_eq!(slugify_branch("  spaced   out  "), "spaced-out");
        // Kernel semantics: uppercase/underscore/dot invalid,
        // consecutive hyphens invalid, slugify caps at 50 chars.
        assert!(!is_valid_branch_slug("Feature/Add_Login"));
        assert!(!is_valid_branch_slug("fix--1"));
        let long = slugify_branch(
            "a very long branch name that keeps going well past fifty characters for sure",
        );
        assert!(long.len() <= 50, "slug too long: {long}");
        assert!(is_valid_branch_slug(&long));
    }

    #[test]
    fn registry_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let mut reg = WorkspaceRegistry::new(dir.path());
        let project = reg.find_or_create_project("/tmp/work").unwrap();
        let again = reg.find_or_create_project("/tmp/work").unwrap();
        assert_eq!(project.project_id, again.project_id); // idempotent
        let ws = reg
            .create_workspace(
                &project.project_id,
                "/tmp/work".into(),
                WorkspaceKind::LocalCheckout,
            )
            .unwrap();
        assert!(ws.workspace_id.starts_with("wks_"));
        let mut reg2 = WorkspaceRegistry::new(dir.path());
        reg2.load().unwrap();
        assert_eq!(reg2.workspaces.len(), 1);
        reg2.archive_workspace(&ws.workspace_id).unwrap();
        assert_eq!(reg2.list_workspaces(false).len(), 0);
        assert_eq!(reg2.list_workspaces(true).len(), 1);
    }
}
