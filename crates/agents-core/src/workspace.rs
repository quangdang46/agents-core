//! Projects, workspaces, and git worktrees.
//!
//! Implements `docs/data-model.md` §4–§5 (project registry, workspace
//! registry) and its placement rules: a workspace is
//! a specific working directory within a project; `workspaceId` is an opaque
//! id and must never be parsed back into a path; `cwd` is the exact
//! execution directory, `worktreeRoot` the backing checkout root.

use crate::commit_gate::{claim_guard, CommitGuard};
use crate::error::{AgentsError, Result};
use crate::ids::{new_project_id, new_workspace_id};
use crate::registry::{write_json_atomic, write_json_atomic_capped};
use agents_workspace::workspace_labels::{
    normalize_workspace_label_name, workspace_label_key, WORKSPACE_LABEL_COLORS,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

/// Canonical absolute form of a workspace/project path: a
/// relative path ("." from `workspace create .`) must never be
/// stored as-is — later status/git reads would resolve it
/// against whatever process cwd happens to be current.
/// Existing paths canonicalize (symlinks resolved); missing
/// paths still absolutize lexically against the caller's cwd.
pub fn canonical_workspace_path(path: &str) -> String {
    let raw = PathBuf::from(path);
    if let Ok(canonical) = std::fs::canonicalize(&raw) {
        return canonical.to_string_lossy().into_owned();
    }
    let absolute = if raw.is_absolute() {
        raw
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(raw)
    };
    let mut out = PathBuf::new();
    for component in absolute.components() {
        use std::path::Component::*;
        match component {
            CurDir => {}
            ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out.to_string_lossy().into_owned()
}

/// Project kind: git observation about `rootPath`, never a membership key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectKind {
    Git,
    NonGit,
}

/// One project record (`$HOME/projects/projects.json`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Project {
    pub project_id: String,
    /// `string | null` in the data model: serialized explicitly,
    /// never omitted, so a round trip cannot turn null into absent.
    #[serde(default)]
    pub project_key: Option<String>,
    pub root_path: String,
    pub kind: ProjectKind,
    pub display_name: String,
    #[serde(default)]
    pub custom_name: Option<String>,
    #[serde(default)]
    pub custom_icon_revision: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub archived_at: Option<DateTime<Utc>>,
    /// Unknown fields preserved through load/save (a newer peer's
    /// additions, `untrustedSource`-style provenance on workspaces):
    /// dropping them on the next save would silently lose state
    /// this build does not model yet.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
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
            extra: Map::new(),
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
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Workspace {
    pub workspace_id: String,
    pub project_id: String,
    pub cwd: String,
    pub kind: WorkspaceKind,
    pub display_name: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub worktree_root: Option<String>,
    #[serde(default)]
    pub base_branch: Option<String>,
    // Persisted/wire key is `isAgentsOwnedWorktree`; the legacy
    // `isPaseoOwnedWorktree` spelling is read as an alias.
    #[serde(
        default,
        rename = "isAgentsOwnedWorktree",
        alias = "isPaseoOwnedWorktree"
    )]
    pub is_agents_owned_worktree: bool,
    #[serde(default)]
    pub main_repo_root: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub archived_at: Option<DateTime<Utc>>,
    /// `string[]?`: missing means unlabelled, so `None` stays
    /// omitted (unlike the `| null` fields above, which serialize
    /// explicit nulls).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    #[serde(default)]
    pub metadata: HashMap<String, Value>,
    #[serde(default)]
    pub pinned_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<bool>,
    /// Informational ancestry: the caller's workspace when an
    /// agent-scoped creation made this workspace
    /// (docs/agent-lifecycle.md). Absent for unscoped/existing
    /// workspaces; never inferred from directories or branches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_workspace_id: Option<String>,
    /// Unknown fields preserved through load/save; see
    /// [`Project::extra`]. `untrustedSource` rides here until it is
    /// modeled.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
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
            is_agents_owned_worktree: false,
            main_repo_root: None,
            created_at: now,
            updated_at: now,
            archived_at: None,
            labels: None,
            metadata: HashMap::new(),
            pinned_at: None,
            background: None,
            parent_workspace_id: None,
            extra: Map::new(),
        }
    }

    pub fn name(&self) -> &str {
        self.title.as_deref().unwrap_or(&self.display_name)
    }

    pub fn is_archived(&self) -> bool {
        self.archived_at.is_some()
    }
}

/// Wire view of a workspace for daemon/MCP responses:
/// `metadata` is plugin-owned opaque data and `extra` carries
/// unknown fields from newer peers — either may hold
/// secret-named values (apiKey, env, Bearer/sk- text), so the
/// read view is redacted like agent/schedule views. The stored
/// record keeps the real values.
pub fn workspace_wire_json(workspace: &Workspace) -> Value {
    let mut value = serde_json::to_value(workspace).unwrap_or(Value::Null);
    crate::redact::redact_secret_values(&mut value);
    value
}

/// One shared host-local label definition
/// (`projects/workspace-labels.json`, docs/data-model.md). The
/// display name is stored normalized (kernel
/// `normalizeWorkspaceLabelName`: whitespace collapsed/trimmed);
/// identity is the case-insensitive kernel key. `color` is one of
/// the ten kernel identity colours, stored in canonical spelling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkspaceLabel {
    pub name: String,
    pub color: String,
    /// Unknown fields preserved through load/save, like
    /// [`Project::extra`].
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The ten label colours clients may pick from (kernel order).
pub fn workspace_label_colors() -> &'static [&'static str] {
    &WORKSPACE_LABEL_COLORS
}

/// Cap on one label's normalized display name, in bytes.
/// Labels are short sidebar tags; 128 B matches the daemon's
/// other short-name bounds and keeps a catalog entry (and every
/// assignment copying its display name) small. Enforced on
/// create/rename/assignment lookup and, for a planted catalog,
/// by `catalog_is_valid` (over-cap freezes writes like a
/// duplicate or bad colour).
pub const MAX_WORKSPACE_LABEL_NAME_BYTES: usize = 128;

/// Sanity cap on catalog entries. Matches the
/// `workspace.labels.set` per-request entry cap (1024): a
/// catalog larger than any single assignment request is
/// planted/corrupt, not a sidebar tag set. Creating past it
/// refuses `resource_limit`; a planted over-cap catalog
/// freezes writes via `catalog_is_valid`.
pub const MAX_WORKSPACE_LABEL_CATALOG_ENTRIES: usize = 1024;

/// Cap on one label's preserved unknown fields (`extra`),
/// retained-charged per node (`crate::retained_len_capped`).
/// A newer peer's additions ride through load/save, but a
/// planted multi-MiB `extra` must not pin memory or bloat
/// every catalog response: 4 KiB retained per label bounds
/// the whole 1024-entry catalog's extras near the 4 MiB
/// state-file cap. Over-cap planted extras freeze writes
/// via `catalog_is_valid`, like duplicates/bad colours.
pub const MAX_WORKSPACE_LABEL_EXTRA_RETAINED_BYTES: usize = 4 * 1024;

/// Borrowed 256-byte echo cap (char boundary), the daemon's
/// `echo_id_capped` bound: a caller-supplied colour/name
/// echoed into an error is never copied back whole.
fn label_echo_capped(value: &str) -> &str {
    if value.len() <= 256 {
        return value;
    }
    let mut end = 256;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

/// Normalize a requested label name (kernel rules); empty after
/// normalization is invalid, never a nameless catalog entry.
fn normalized_label_name(raw: &str) -> Result<String> {
    let name = normalize_workspace_label_name(raw);
    if name.is_empty() {
        return Err(AgentsError::WorkspaceLabelInvalid(
            "label name is empty".into(),
        ));
    }
    if name.len() > MAX_WORKSPACE_LABEL_NAME_BYTES {
        return Err(AgentsError::WorkspaceLabelInvalid(format!(
            "label name must be at most {MAX_WORKSPACE_LABEL_NAME_BYTES} bytes"
        )));
    }
    Ok(name)
}

/// Normalize a requested colour to its canonical kernel spelling
/// (trimmed, case-insensitive); anything outside the ten identity
/// colours is invalid.
fn normalized_label_color(raw: &str) -> Result<String> {
    // No identity colour is longer than 7 bytes; refuse a
    // longer trimmed value without lowercasing a frame-sized
    // string just to reject it. The echo is capped either way.
    let trimmed = raw.trim();
    let wanted = if trimmed.len() <= 32 {
        trimmed.to_lowercase()
    } else {
        String::new()
    };
    WORKSPACE_LABEL_COLORS
        .iter()
        .find(|color| **color == wanted)
        .map(|color| color.to_string())
        .ok_or_else(|| {
            AgentsError::WorkspaceLabelInvalid(format!(
                "color '{}' is not one of: {}",
                label_echo_capped(raw),
                WORKSPACE_LABEL_COLORS.join(", ")
            ))
        })
}

/// Before/after images of one compound label commit: the whole
/// catalog and the whole workspace registry, so recovery never has
/// to guess which assignments a rename/delete touched.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LabelImages {
    labels: Vec<WorkspaceLabel>,
    workspaces: Vec<Workspace>,
}

/// `projects/workspace-labels.transaction.json`: a `prepared`
/// marker is rolled back on recovery; flipping it to `committed`
/// (one atomic write, after both data files) is the durable commit
/// point (docs/data-model.md).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LabelTransaction {
    phase: String,
    before: LabelImages,
    after: LabelImages,
}

/// Write points a test can fail to prove rollback/freeze. Compiled
/// in only for tests; production writes never consult it.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum LabelFault {
    PreparedMarker,
    Catalog,
    Workspaces,
    CommitMarker,
    RollbackCatalog,
    RollbackWorkspaces,
}

/// Owned read model of the registry's committed in-memory
/// state: the three collections plus the write-freeze flags,
/// cloned under the registry lock after a load, refresh, or
/// mutation completes. Pure reads serve from the last
/// published snapshot, so a read never queues behind a
/// writer's flock wait; the snapshot a reader holds is one
/// complete committed state, never a mix of two.
#[derive(Debug, Clone, Default)]
pub struct WorkspaceSnapshot {
    pub projects: Vec<Project>,
    pub workspaces: Vec<Workspace>,
    pub labels: Vec<WorkspaceLabel>,
    frozen: bool,
    frozen_external: bool,
}

impl WorkspaceSnapshot {
    pub fn is_frozen(&self) -> bool {
        self.frozen || self.frozen_external
    }

    /// Same refusal the registry's write gate returns, so a
    /// read-side preflight observes the freeze the next
    /// mutation would hit.
    pub fn ensure_not_frozen(&self) -> Result<()> {
        if self.is_frozen() {
            return Err(AgentsError::WorkspaceLabelStorageUncertain);
        }
        Ok(())
    }

    pub fn get_project(&self, project_id: &str) -> Option<&Project> {
        self.projects.iter().find(|p| p.project_id == project_id)
    }

    pub fn get_workspace(&self, workspace_id: &str) -> Option<&Workspace> {
        self.workspaces
            .iter()
            .find(|w| w.workspace_id == workspace_id)
    }

    pub fn list_workspaces(&self, include_archived: bool) -> Vec<&Workspace> {
        self.list_workspaces_filtered(include_archived, true)
    }

    pub fn list_workspaces_filtered(
        &self,
        include_archived: bool,
        include_background: bool,
    ) -> Vec<&Workspace> {
        filter_workspaces(&self.workspaces, include_archived, include_background)
    }

    pub fn list_labels(&self) -> Vec<WorkspaceLabel> {
        self.labels.clone()
    }
}

fn filter_workspaces(
    workspaces: &[Workspace],
    include_archived: bool,
    include_background: bool,
) -> Vec<&Workspace> {
    workspaces
        .iter()
        .filter(|w| include_archived || !w.is_archived())
        .filter(|w| include_background || w.background != Some(true))
        .collect()
}

/// JSON registries for projects and workspaces, plus the shared
/// workspace label catalog.
#[derive(Debug)]
pub struct WorkspaceRegistry {
    home: PathBuf,
    pub projects: Vec<Project>,
    pub workspaces: Vec<Workspace>,
    pub labels: Vec<WorkspaceLabel>,
    /// A compound label commit in *this* instance could not be
    /// determined or rolled back: every registry write refuses
    /// with `workspace_label_storage_uncertain` until a primary
    /// restart performs recovery. Reads stay available on the
    /// last acknowledged cache.
    frozen: bool,
    /// An external cause observed on disk: a prepared/corrupt
    /// label transaction another process left (or is still
    /// running), or a semantically invalid label catalog.
    /// Unlike `frozen`, this clears itself once a refresh under
    /// the registry flock finds the cause gone — a CLI label
    /// transaction that merely raced a daemon read-refresh must
    /// not freeze daemon workspace writes until restart.
    frozen_external: bool,
    /// Last on-disk state this instance loaded or wrote, per
    /// collection. A save merges against the fresh disk state:
    /// entries changed here since the baseline win, unchanged
    /// entries take the disk version, disk-only entries (created
    /// by the daemon/CLI sharing this home) are preserved, and
    /// baseline entries missing here were deleted here. Without
    /// this, a secondary CLI persisting its stale whole-file
    /// copy silently erased the daemon's newer workspaces.
    baseline_projects: Vec<Project>,
    baseline_workspaces: Vec<Workspace>,
    baseline_labels: Vec<WorkspaceLabel>,
    /// Held cross-process flock (`projects/registry.lock`) plus
    /// reentrancy depth: label methods refresh under the lock,
    /// then their commit re-enters save/commit paths.
    held_lock: Option<agents_fs::file_lock::FileLock>,
    write_depth: usize,
    #[cfg(test)]
    label_faults: HashSet<LabelFault>,
}

impl WorkspaceRegistry {
    pub fn new(home: impl Into<PathBuf>) -> Self {
        WorkspaceRegistry {
            home: home.into(),
            projects: Vec::new(),
            workspaces: Vec::new(),
            labels: Vec::new(),
            frozen: false,
            frozen_external: false,
            baseline_projects: Vec::new(),
            baseline_workspaces: Vec::new(),
            baseline_labels: Vec::new(),
            held_lock: None,
            write_depth: 0,
            #[cfg(test)]
            label_faults: HashSet::new(),
        }
    }

    fn projects_path(&self) -> PathBuf {
        self.home.join("projects").join("projects.json")
    }

    fn workspaces_path(&self) -> PathBuf {
        self.home.join("projects").join("workspaces.json")
    }

    fn labels_path(&self) -> PathBuf {
        self.home.join("projects").join("workspace-labels.json")
    }

    fn label_transaction_path(&self) -> PathBuf {
        self.home
            .join("projects")
            .join("workspace-labels.transaction.json")
    }

    pub fn is_frozen(&self) -> bool {
        self.frozen || self.frozen_external
    }

    /// Clone the committed in-memory state for lock-free
    /// reads (see [`WorkspaceSnapshot`]). Callers publish the
    /// result after a load, refresh, or mutation completes;
    /// the clone cost is the writer's, like the baseline
    /// clones loads and saves already pay.
    pub fn snapshot(&self) -> WorkspaceSnapshot {
        WorkspaceSnapshot {
            projects: self.projects.clone(),
            workspaces: self.workspaces.clone(),
            labels: self.labels.clone(),
            frozen: self.frozen,
            frozen_external: self.frozen_external,
        }
    }

    /// Gate every registry write on the freeze, checked before any
    /// in-memory mutation so reads never show unacknowledged state.
    pub fn ensure_not_frozen(&self) -> Result<()> {
        if self.is_frozen() {
            return Err(AgentsError::WorkspaceLabelStorageUncertain);
        }
        Ok(())
    }

    fn catalog_is_valid(labels: &[WorkspaceLabel]) -> bool {
        if labels.len() > MAX_WORKSPACE_LABEL_CATALOG_ENTRIES {
            return false;
        }
        let mut keys = HashSet::new();
        labels.iter().all(|label| {
            // Stored names are normalized on write, so the
            // stored-length check is the over-cap parity for
            // a planted entry (a whitespace-padded giant whose
            // normalized form is small is still not a name this
            // build would have written).
            let normalized = normalize_workspace_label_name(&label.name);
            !normalized.is_empty()
                && label.name.len() <= MAX_WORKSPACE_LABEL_NAME_BYTES
                && normalized.len() <= MAX_WORKSPACE_LABEL_NAME_BYTES
                && WORKSPACE_LABEL_COLORS.contains(&label.color.as_str())
                && crate::retained_len_capped(
                    &label.extra,
                    MAX_WORKSPACE_LABEL_EXTRA_RETAINED_BYTES,
                ) <= MAX_WORKSPACE_LABEL_EXTRA_RETAINED_BYTES
                && keys.insert(workspace_label_key(&label.name))
        })
    }

    /// Primary load: recover a leftover label transaction before
    /// anything is served, then load projects/workspaces/catalog.
    /// A prepared transaction rolls back to its before images (a
    /// request rejected before the commit point cannot take effect
    /// after restart); a committed marker only gets its cleanup
    /// retried — the current data files already hold the commit
    /// and stale after-images are never reapplied over later
    /// mutations. A corrupt transaction, a failed rollback, or a
    /// semantically invalid catalog (duplicate keys, bad colour)
    /// loads the current files for reads and freezes writes.
    /// Read the label transaction marker, capped like other state
    /// files (it holds two images of two capped files, hence 4x).
    /// `Ok(None)` = no marker; `Ok(Some(None))` = present but
    /// unreadable/corrupt/oversized, which freezes writes rather
    /// than guessing an outcome.
    fn read_label_transaction(&self) -> Result<Option<Option<LabelTransaction>>> {
        match crate::read_to_string_capped(
            &self.label_transaction_path(),
            4 * crate::MAX_STATE_FILE_BYTES,
        ) {
            Ok(text) => Ok(Some(serde_json::from_str(&text).ok())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => Ok(Some(None)),
            Err(e) => Err(e.into()),
        }
    }

    fn registry_lock_path(&self) -> PathBuf {
        self.home.join("projects").join("registry.lock")
    }

    /// Primary load with recovery, serialized cross-process
    /// under the registry flock (bounded wait, same budget as
    /// write sections): a prepared marker may belong to a label
    /// transaction another process is still committing under
    /// that flock, and rolling it back from here would corrupt
    /// the commit in flight. Recovery and the file load happen
    /// inside the lock so no writer can interleave either.
    /// Reentrant when this instance already holds the flock.
    pub fn load(&mut self) -> Result<()> {
        self.load_with_lock_wait(std::time::Duration::from_secs(10))
    }

    fn load_with_lock_wait(&mut self, wait: std::time::Duration) -> Result<()> {
        if self.write_depth > 0 {
            return self.load_recovering();
        }
        let _lock = agents_fs::file_lock::FileLock::acquire(&self.registry_lock_path(), wait)?;
        self.load_recovering()
    }

    fn load_recovering(&mut self) -> Result<()> {
        self.frozen = false;
        self.frozen_external = false;
        match self.read_label_transaction()? {
            Some(Some(txn)) if txn.phase == "prepared" => {
                let rolled_back = write_json_atomic(&self.labels_path(), &txn.before.labels)
                    .and_then(|()| {
                        write_json_atomic(&self.workspaces_path(), &txn.before.workspaces)
                    })
                    .and_then(|()| {
                        match agents_fs::atomic_file::remove_file_durable(
                            &self.label_transaction_path(),
                        ) {
                            Ok(()) => Ok(()),
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                            Err(e) => Err(AgentsError::from(e)),
                        }
                    });
                if let Err(e) = rolled_back {
                    eprintln!(
                        "warning: workspace label transaction rollback failed ({e}); \
                         registry writes are frozen until the transaction is recovered"
                    );
                    self.frozen_external = true;
                }
            }
            Some(Some(txn)) if txn.phase == "committed" => {
                // Both data files were written before the commit
                // point; only marker cleanup remains.
                let _ = agents_fs::atomic_file::remove_file_durable(&self.label_transaction_path());
            }
            Some(_) => {
                eprintln!(
                    "warning: unreadable workspace label transaction; \
                     registry writes are frozen until the transaction is recovered"
                );
                self.frozen_external = true;
            }
            None => {}
        }
        self.load_files()
    }

    /// Secondary/read-only load: a pure read that performs no
    /// recovery and writes nothing to a home the primary daemon
    /// owns. A prepared or corrupt transaction found here freezes
    /// writes (its outcome belongs to the primary's recovery); a
    /// committed marker is inert because the data files are truth.
    pub fn load_read_only(&mut self) -> Result<()> {
        self.frozen = false;
        self.frozen_external = false;
        match self.read_label_transaction()? {
            Some(Some(txn)) if txn.phase == "committed" => {}
            Some(_) => self.frozen_external = true,
            None => {}
        }
        self.load_files()
    }

    fn load_files(&mut self) -> Result<()> {
        self.projects = load_json_file(&self.projects_path())?;
        self.workspaces = load_json_file(&self.workspaces_path())?;
        self.labels = load_json_file(&self.labels_path())?;
        self.baseline_projects = self.projects.clone();
        self.baseline_workspaces = self.workspaces.clone();
        self.baseline_labels = self.labels.clone();
        if !Self::catalog_is_valid(&self.labels) {
            eprintln!(
                "warning: workspace label catalog is invalid (duplicate names or bad colour); \
                 registry writes are frozen until the catalog is fixed"
            );
            self.frozen_external = true;
        }
        Ok(())
    }

    /// Enter a write section: flock across processes, then
    /// merge the fresh disk state into memory (see the
    /// baseline fields). Reentrant for composed operations.
    fn begin_write(&mut self) -> Result<()> {
        if self.write_depth > 0 {
            self.write_depth += 1;
            return Ok(());
        }
        // Only this instance's own uncertain commit blocks
        // before the flock: an external freeze (another
        // process's label transaction, a since-fixed catalog)
        // is re-evaluated by the refresh under the flock below,
        // which clears it when the cause is gone.
        if self.frozen {
            return Err(AgentsError::WorkspaceLabelStorageUncertain);
        }
        self.held_lock = Some(agents_fs::file_lock::FileLock::acquire(
            &self.registry_lock_path(),
            std::time::Duration::from_secs(10),
        )?);
        self.write_depth = 1;
        let refreshed = self.refresh_from_disk(true);
        if let Err(e) = refreshed {
            self.end_write();
            return Err(e);
        }
        if let Err(e) = self.ensure_not_frozen() {
            self.end_write();
            return Err(e);
        }
        Ok(())
    }

    fn end_write(&mut self) {
        self.write_depth = self.write_depth.saturating_sub(1);
        if self.write_depth == 0 {
            self.held_lock = None;
        }
    }

    /// Public merge-refresh for primary read visibility;
    /// returns workspace ids that appeared from disk. This
    /// refresh takes no flock, so a prepared label transaction
    /// it observes may be a CLI rename/delete still in flight:
    /// the merge is skipped for this pass (reads serve the last
    /// acknowledged cache) and writes are *not* frozen — the
    /// next refresh, or the next write's refresh under the
    /// flock, merges the committed result. Freezing here made
    /// one raced CLI label edit freeze daemon workspace writes
    /// until restart.
    pub fn refresh_external(&mut self) -> Result<Vec<String>> {
        let before: std::collections::HashSet<String> = self
            .workspaces
            .iter()
            .map(|w| w.workspace_id.clone())
            .collect();
        self.refresh_from_disk(false)?;
        Ok(self
            .workspaces
            .iter()
            .map(|w| w.workspace_id.clone())
            .filter(|id| !before.contains(id))
            .collect())
    }

    /// Merge fresh disk collections into memory.
    /// `under_lock` is the write path (`begin_write` holds the
    /// registry flock, so no label transaction can be in
    /// flight): a prepared/corrupt marker there is a leftover
    /// whose outcome belongs to primary recovery, merging over
    /// it could resurrect rolled-back assignments, and writes
    /// freeze (`frozen_external`) until a later locked refresh
    /// finds the marker gone. Without the lock the marker may
    /// be a live transaction: skip the merge, freeze nothing.
    fn refresh_from_disk(&mut self, under_lock: bool) -> Result<()> {
        match self.read_label_transaction()? {
            Some(Some(txn)) if txn.phase == "committed" => {
                if under_lock {
                    // Data files already hold the commit; only
                    // marker cleanup remains.
                    let _ =
                        agents_fs::atomic_file::remove_file_durable(&self.label_transaction_path());
                }
            }
            Some(_) => {
                if under_lock {
                    self.frozen_external = true;
                }
                return Ok(());
            }
            None => {}
        }
        let disk_projects: Vec<Project> = load_json_file(&self.projects_path())?;
        let disk_workspaces: Vec<Workspace> = load_json_file(&self.workspaces_path())?;
        let disk_labels: Vec<WorkspaceLabel> = load_json_file(&self.labels_path())?;
        self.projects = merge_entries(
            &self.projects,
            &self.baseline_projects,
            &disk_projects,
            |p| p.project_id.clone(),
        );
        self.workspaces = merge_entries(
            &self.workspaces,
            &self.baseline_workspaces,
            &disk_workspaces,
            |w| w.workspace_id.clone(),
        );
        self.labels = merge_entries(&self.labels, &self.baseline_labels, &disk_labels, |l| {
            workspace_label_key(&l.name)
        });
        self.baseline_projects = disk_projects;
        self.baseline_workspaces = disk_workspaces;
        self.baseline_labels = disk_labels;
        // The external freeze tracks the disk cause, not this
        // instance: a valid catalog with no transaction marker
        // clears a freeze an earlier pass (or load) recorded,
        // an invalid catalog (re)freezes until it is fixed.
        self.frozen_external = !Self::catalog_is_valid(&self.labels);
        Ok(())
    }

    pub fn save(&mut self) -> Result<()> {
        self.begin_write()?;
        let result = (|| {
            write_json_atomic(&self.projects_path(), &self.projects)?;
            write_json_atomic(&self.workspaces_path(), &self.workspaces)?;
            self.baseline_projects = self.projects.clone();
            self.baseline_workspaces = self.workspaces.clone();
            Ok(())
        })();
        if result.is_err() {
            // Roll back to the last durable baseline in memory
            // and best-effort on disk (the first file may have
            // landed): a caller that mutated before save must
            // not ack-on-retry a change that never persisted,
            // and the two files must not split-brain.
            let projects = self.baseline_projects.clone();
            let workspaces = self.baseline_workspaces.clone();
            let disk_rollback = write_json_atomic(&self.projects_path(), &projects)
                .and_then(|()| write_json_atomic(&self.workspaces_path(), &workspaces));
            if disk_rollback.is_err() {
                self.frozen_external = true;
            }
            self.projects = projects;
            self.workspaces = workspaces;
        }
        self.end_write();
        result
    }

    #[cfg(test)]
    fn fail_at(&self, point: LabelFault) -> Result<()> {
        if self.label_faults.contains(&point) {
            return Err(AgentsError::storage(format!(
                "injected label fault at {point:?}"
            )));
        }
        Ok(())
    }

    /// One serialized compound commit of catalog + assignments
    /// (rename/delete). The in-memory state swaps only after the
    /// committed marker lands, so a rejected request leaves reads
    /// on the last acknowledged cache. Any failure before the
    /// commit point attempts a rollback to the before images; if
    /// the durable state cannot be determined or restored, the
    /// registry freezes and the caller gets
    /// `workspace_label_storage_uncertain`. Marker cleanup after
    /// the commit point is best-effort: a leftover committed
    /// marker is inert and cleaned by the next recovery.
    fn commit_label_images(
        &mut self,
        after_labels: Vec<WorkspaceLabel>,
        after_workspaces: Vec<Workspace>,
    ) -> Result<()> {
        self.begin_write()?;
        let result = self.commit_label_images_locked(after_labels, after_workspaces);
        self.end_write();
        result
    }

    fn commit_label_images_locked(
        &mut self,
        after_labels: Vec<WorkspaceLabel>,
        after_workspaces: Vec<Workspace>,
    ) -> Result<()> {
        self.ensure_not_frozen()?;
        let txn = LabelTransaction {
            phase: "prepared".to_string(),
            before: LabelImages {
                labels: self.labels.clone(),
                workspaces: self.workspaces.clone(),
            },
            after: LabelImages {
                labels: after_labels,
                workspaces: after_workspaces,
            },
        };
        let attempt = (|| -> Result<()> {
            #[cfg(test)]
            self.fail_at(LabelFault::PreparedMarker)?;
            write_json_atomic_capped(
                &self.label_transaction_path(),
                &txn,
                4 * crate::MAX_STATE_FILE_BYTES,
            )?;
            #[cfg(test)]
            self.fail_at(LabelFault::Catalog)?;
            write_json_atomic(&self.labels_path(), &txn.after.labels)?;
            #[cfg(test)]
            self.fail_at(LabelFault::Workspaces)?;
            write_json_atomic(&self.workspaces_path(), &txn.after.workspaces)?;
            #[cfg(test)]
            self.fail_at(LabelFault::CommitMarker)?;
            let committed = LabelTransaction {
                phase: "committed".to_string(),
                ..txn.clone()
            };
            write_json_atomic_capped(
                &self.label_transaction_path(),
                &committed,
                4 * crate::MAX_STATE_FILE_BYTES,
            )?;
            Ok(())
        })();
        if let Err(e) = attempt {
            let rollback = (|| -> Result<()> {
                #[cfg(test)]
                self.fail_at(LabelFault::RollbackCatalog)?;
                write_json_atomic(&self.labels_path(), &txn.before.labels)?;
                #[cfg(test)]
                self.fail_at(LabelFault::RollbackWorkspaces)?;
                write_json_atomic(&self.workspaces_path(), &txn.before.workspaces)?;
                match agents_fs::atomic_file::remove_file_durable(&self.label_transaction_path()) {
                    Ok(()) => Ok(()),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(e) => Err(e.into()),
                }
            })();
            return match rollback {
                Ok(()) => Err(e),
                Err(_) => {
                    self.frozen = true;
                    Err(AgentsError::WorkspaceLabelStorageUncertain)
                }
            };
        }
        self.labels = txn.after.labels;
        self.workspaces = txn.after.workspaces;
        self.baseline_labels = self.labels.clone();
        self.baseline_workspaces = self.workspaces.clone();
        let _ = agents_fs::atomic_file::remove_file_durable(&self.label_transaction_path());
        Ok(())
    }

    /// Catalog-only write (create/recolour): one atomic file, no
    /// transaction. In-memory swaps only after the write lands.
    fn commit_catalog(&mut self, after_labels: Vec<WorkspaceLabel>) -> Result<()> {
        self.begin_write()?;
        let result = (|| {
            #[cfg(test)]
            self.fail_at(LabelFault::Catalog)?;
            write_json_atomic(&self.labels_path(), &after_labels)?;
            self.labels = after_labels;
            self.baseline_labels = self.labels.clone();
            Ok(())
        })();
        self.end_write();
        result
    }

    fn label_index(&self, name: &str) -> Option<usize> {
        let key = workspace_label_key(name);
        self.labels
            .iter()
            .position(|label| workspace_label_key(&label.name) == key)
    }

    pub fn list_labels(&self) -> Vec<WorkspaceLabel> {
        self.labels.clone()
    }

    /// Create a catalog label. Names are normalized (kernel) and
    /// unique case-insensitively; definitions remain after their
    /// last assignment, so creation never touches workspaces.
    pub fn create_label(&mut self, name: &str, color: &str) -> Result<WorkspaceLabel> {
        self.create_label_gated(name, color, None)
    }

    /// [`Self::create_label`] with a commit guard claimed
    /// inside the registry flock (see
    /// [`Self::set_workspace_title_gated`]).
    pub fn create_label_gated(
        &mut self,
        name: &str,
        color: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<WorkspaceLabel> {
        self.begin_write()?;
        let result = self.create_label_locked(name, color, guard);
        self.end_write();
        result
    }

    fn create_label_locked(
        &mut self,
        name: &str,
        color: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<WorkspaceLabel> {
        self.ensure_not_frozen()?;
        let name = normalized_label_name(name)?;
        let color = normalized_label_color(color)?;
        if self.label_index(&name).is_some() {
            return Err(AgentsError::WorkspaceLabelAlreadyExists(name));
        }
        if self.labels.len() >= MAX_WORKSPACE_LABEL_CATALOG_ENTRIES {
            return Err(AgentsError::ResourceLimit(format!(
                "workspace label catalog is full ({MAX_WORKSPACE_LABEL_CATALOG_ENTRIES} entries)"
            )));
        }
        let label = WorkspaceLabel {
            name,
            color,
            extra: Map::new(),
        };
        let mut after = self.labels.clone();
        after.push(label.clone());
        claim_guard(guard)?;
        self.commit_catalog(after)?;
        Ok(label)
    }

    /// Edit a label in one commit: a new name, a new colour, or
    /// both, so the two fields cannot land half-applied. A rename
    /// (any display-name change, including case-only) rewrites
    /// every assignment through the compound commit; a rename onto
    /// an existing name is refused rather than merged; a
    /// recolour-only edit is catalog-only.
    pub fn update_label(
        &mut self,
        name: &str,
        new_name: Option<&str>,
        new_color: Option<&str>,
    ) -> Result<WorkspaceLabel> {
        self.update_label_gated(name, new_name, new_color, None)
    }

    /// [`Self::update_label`] with a commit guard claimed
    /// inside the registry flock (see
    /// [`Self::set_workspace_title_gated`]).
    pub fn update_label_gated(
        &mut self,
        name: &str,
        new_name: Option<&str>,
        new_color: Option<&str>,
        guard: Option<&CommitGuard>,
    ) -> Result<WorkspaceLabel> {
        self.begin_write()?;
        let result = self.update_label_locked(name, new_name, new_color, guard);
        self.end_write();
        result
    }

    fn update_label_locked(
        &mut self,
        name: &str,
        new_name: Option<&str>,
        new_color: Option<&str>,
        guard: Option<&CommitGuard>,
    ) -> Result<WorkspaceLabel> {
        self.ensure_not_frozen()?;
        if new_name.is_none() && new_color.is_none() {
            return Err(AgentsError::WorkspaceLabelInvalid(
                "update requires a new name, a new colour, or both".into(),
            ));
        }
        let index = self.label_index(name).ok_or_else(|| {
            AgentsError::WorkspaceLabelNotFound(label_echo_capped(name).to_string())
        })?;
        let old = self.labels[index].clone();
        let edited_name = match new_name {
            Some(raw) => normalized_label_name(raw)?,
            None => old.name.clone(),
        };
        let edited_color = match new_color {
            Some(raw) => normalized_label_color(raw)?,
            None => old.color.clone(),
        };
        if workspace_label_key(&edited_name) != workspace_label_key(&old.name)
            && self.label_index(&edited_name).is_some()
        {
            return Err(AgentsError::WorkspaceLabelAlreadyExists(edited_name));
        }
        let edited = WorkspaceLabel {
            name: edited_name,
            color: edited_color,
            extra: old.extra.clone(),
        };
        let mut after_labels = self.labels.clone();
        after_labels[index] = edited.clone();
        claim_guard(guard)?;
        if edited.name == old.name {
            self.commit_catalog(after_labels)?;
        } else {
            let old_key = workspace_label_key(&old.name);
            let mut after_workspaces = self.workspaces.clone();
            for workspace in &mut after_workspaces {
                if let Some(assigned) = &mut workspace.labels {
                    let mut changed = false;
                    for entry in assigned.iter_mut() {
                        if workspace_label_key(entry) == old_key {
                            *entry = edited.name.clone();
                            changed = true;
                        }
                    }
                    if changed {
                        workspace.updated_at = Utc::now();
                    }
                }
            }
            self.commit_label_images(after_labels, after_workspaces)?;
        }
        Ok(edited)
    }

    /// Delete a catalog label and strip it from every assignment,
    /// through the compound commit.
    pub fn delete_label(&mut self, name: &str) -> Result<WorkspaceLabel> {
        self.delete_label_gated(name, None)
    }

    /// [`Self::delete_label`] with a commit guard claimed
    /// inside the registry flock (see
    /// [`Self::set_workspace_title_gated`]).
    pub fn delete_label_gated(
        &mut self,
        name: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<WorkspaceLabel> {
        self.begin_write()?;
        let result = self.delete_label_locked(name, guard);
        self.end_write();
        result
    }

    fn delete_label_locked(
        &mut self,
        name: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<WorkspaceLabel> {
        self.ensure_not_frozen()?;
        let index = self.label_index(name).ok_or_else(|| {
            AgentsError::WorkspaceLabelNotFound(label_echo_capped(name).to_string())
        })?;
        let removed = self.labels[index].clone();
        let mut after_labels = self.labels.clone();
        after_labels.remove(index);
        let key = workspace_label_key(&removed.name);
        let mut after_workspaces = self.workspaces.clone();
        for workspace in &mut after_workspaces {
            if let Some(assigned) = &mut workspace.labels {
                let before_len = assigned.len();
                assigned.retain(|entry| workspace_label_key(entry) != key);
                if assigned.len() != before_len {
                    workspace.updated_at = Utc::now();
                    if assigned.is_empty() {
                        workspace.labels = None;
                    }
                }
            }
        }
        claim_guard(guard)?;
        self.commit_label_images(after_labels, after_workspaces)?;
        Ok(removed)
    }

    /// Replace one workspace's label assignment wholesale. Every
    /// name must exist in the catalog (looked up case-insensitively
    /// after normalization); the stored names are the catalog
    /// display names, deduplicated in request order. An empty
    /// assignment is unlabelled (`labels` absent).
    pub fn set_workspace_labels(
        &mut self,
        workspace_id: &str,
        names: &[String],
    ) -> Result<Workspace> {
        self.set_workspace_labels_gated(workspace_id, names, None)
    }

    /// [`Self::set_workspace_labels`] with a commit guard
    /// claimed inside the registry flock (see
    /// [`Self::set_workspace_title_gated`]).
    pub fn set_workspace_labels_gated(
        &mut self,
        workspace_id: &str,
        names: &[String],
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.set_workspace_labels_locked(workspace_id, names, guard);
        self.end_write();
        result
    }

    fn set_workspace_labels_locked(
        &mut self,
        workspace_id: &str,
        names: &[String],
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        // One key -> display map for the whole request: the
        // per-name catalog scan recomputed every catalog
        // key for every requested name (1024 x 1024 key
        // normalizations at the caps), and the assigned
        // dedupe scanned linearly too. First catalog entry
        // per key wins, as `label_index` found it; request
        // order, display names, and error precedence
        // (normalize, then unknown, per name in order;
        // workspace lookup last) are unchanged.
        let mut catalog: HashMap<String, &str> = HashMap::with_capacity(self.labels.len());
        for label in &self.labels {
            catalog
                .entry(workspace_label_key(&label.name))
                .or_insert(label.name.as_str());
        }
        let mut assigned: Vec<String> = Vec::new();
        let mut assigned_keys: HashSet<String> = HashSet::new();
        for raw in names {
            let normalized = normalized_label_name(raw)?;
            let key = workspace_label_key(&normalized);
            let display = catalog
                .get(&key)
                .ok_or_else(|| AgentsError::WorkspaceLabelNotFound(normalized.clone()))?;
            if assigned_keys.insert(key) {
                assigned.push((*display).to_string());
            }
        }
        let mut after_workspaces = self.workspaces.clone();
        let workspace = after_workspaces
            .iter_mut()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        workspace.labels = if assigned.is_empty() {
            None
        } else {
            Some(assigned)
        };
        workspace.updated_at = Utc::now();
        let out = workspace.clone();
        claim_guard(guard)?;
        // Single-file write: swap in-memory only after it lands.
        write_json_atomic(&self.workspaces_path(), &after_workspaces)?;
        self.workspaces = after_workspaces;
        self.baseline_workspaces = self.workspaces.clone();
        Ok(out)
    }

    /// Pin or unpin a workspace (`pinnedAt`: pin stamps now,
    /// unpin clears to explicit null). Re-pinning an already
    /// pinned workspace keeps the original timestamp so a retry
    /// cannot reorder the sidebar; a no-change set writes nothing.
    pub fn set_workspace_pinned(&mut self, workspace_id: &str, pinned: bool) -> Result<Workspace> {
        self.set_workspace_pinned_gated(workspace_id, pinned, None)
    }

    /// [`Self::set_workspace_pinned`] with a commit guard
    /// claimed inside the registry flock (see
    /// [`Self::set_workspace_title_gated`]). Even a no-change
    /// pin claims: the caller answers from this result, so a
    /// revoked session must not be waved through as a success.
    pub fn set_workspace_pinned_gated(
        &mut self,
        workspace_id: &str,
        pinned: bool,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.set_workspace_pinned_locked(workspace_id, pinned, guard);
        self.end_write();
        result
    }

    fn set_workspace_pinned_locked(
        &mut self,
        workspace_id: &str,
        pinned: bool,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        let index = self
            .workspaces
            .iter()
            .position(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        claim_guard(guard)?;
        let workspace = &mut self.workspaces[index];
        let changed = pinned != workspace.pinned_at.is_some();
        if changed {
            workspace.pinned_at = pinned.then(Utc::now);
            workspace.updated_at = Utc::now();
        }
        let out = workspace.clone();
        if changed {
            self.save()?;
        }
        Ok(out)
    }

    /// Find an active project by exact root (idempotent open), or create one.
    pub fn find_or_create_project(&mut self, root_path: &str) -> Result<Project> {
        self.find_or_create_project_gated(root_path, None)
    }

    /// [`Self::find_or_create_project`] with a commit guard
    /// claimed inside the registry flock: this is the first
    /// commit point of a gated `workspace.create`, so a
    /// session evicted/attenuated, or a handler aborted,
    /// while queued on the flock (up to 10s) creates no
    /// project and proceeds no further (`permission_denied`).
    /// The claim also lands when the project already exists:
    /// the create's later worktree/workspace commit points
    /// recheck the epoch, and a handler abort after this
    /// claim lets the detached unit finish instead of
    /// stranding a project with no workspace. `None` is the
    /// unguarded local/CLI/MCP path.
    pub fn find_or_create_project_gated(
        &mut self,
        root_path: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<Project> {
        self.begin_write()?;
        let result = self.find_or_create_project_locked(root_path, guard);
        self.end_write();
        result
    }

    fn find_or_create_project_locked(
        &mut self,
        root_path: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<Project> {
        let root_path = &canonical_workspace_path(root_path);
        if let Some(p) = self
            .projects
            .iter()
            .find(|p| &p.root_path == root_path && p.archived_at.is_none())
        {
            claim_guard(guard)?;
            return Ok(p.clone());
        }
        self.ensure_not_frozen()?;
        claim_guard(guard)?;
        let project = Project::new(root_path.clone());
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
            None,
            None,
        )
    }

    /// Detailed creation with a caller-assigned workspace id.
    /// Idempotent on the id: `begin_write` refreshed from disk,
    /// so an id another process (or an earlier attempt of this
    /// one) already created returns that record instead of
    /// pushing a duplicate row with the same id. The caller
    /// (idempotency receipt hash) owns payload equality.
    #[allow(clippy::too_many_arguments)]
    pub fn create_workspace_detailed_with_id(
        &mut self,
        workspace_id: String,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
        worktree_root: Option<String>,
        metadata: HashMap<String, Value>,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
    ) -> Result<Workspace> {
        self.create_workspace_detailed_with_id_gated(
            workspace_id,
            project_id,
            cwd,
            kind,
            worktree_root,
            metadata,
            background,
            parent_workspace_id,
            None,
        )
    }

    /// [`Self::create_workspace_detailed_with_id`] with a
    /// commit guard claimed inside the registry flock, after
    /// the disk refresh and existence/project checks and
    /// before any mutation: the workspace commit point of a
    /// gated `workspace.create`. A session evicted/
    /// attenuated while the create queued on the flock, cut
    /// a worktree, or waited on a plugin manager refuses
    /// here (`permission_denied`) and the caller rolls the
    /// worktree/receipt back instead of recording a
    /// workspace under revoked authority; a handler abort
    /// before the first claim refuses the same way, and an
    /// abort after an earlier claim lets the detached unit
    /// record the workspace. The claim also lands on the
    /// idempotent-existing return, so an evicted retry does
    /// not hand back the record. `None` is the unguarded
    /// local/CLI/MCP path.
    #[allow(clippy::too_many_arguments)]
    pub fn create_workspace_detailed_with_id_gated(
        &mut self,
        workspace_id: String,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
        worktree_root: Option<String>,
        metadata: HashMap<String, Value>,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.create_workspace_detailed_with_id_locked(
            workspace_id,
            project_id,
            cwd,
            kind,
            worktree_root,
            metadata,
            background,
            parent_workspace_id,
            guard,
        );
        self.end_write();
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn create_workspace_detailed_with_id_locked(
        &mut self,
        workspace_id: String,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
        worktree_root: Option<String>,
        metadata: HashMap<String, Value>,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        if let Some(existing) = self.get_workspace(&workspace_id) {
            claim_guard(guard)?;
            return Ok(existing.clone());
        }
        if self.get_project(project_id).is_none() {
            return Err(AgentsError::ProjectNotFound(project_id.to_string()));
        }
        claim_guard(guard)?;
        let mut ws = Workspace::with_id(
            workspace_id,
            project_id.to_string(),
            canonical_workspace_path(&cwd),
            kind,
        );
        ws.worktree_root = worktree_root.map(|root| canonical_workspace_path(&root));
        ws.metadata = metadata;
        ws.background = background;
        ws.parent_workspace_id = parent_workspace_id;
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
        self.create_workspace_worktree_with_id(
            new_workspace_id(),
            project_id,
            cwd,
            worktree_root,
            branch,
            base_branch,
            main_repo_root,
            None,
            None,
        )
    }

    /// [`Self::create_workspace_worktree`] with a caller-assigned
    /// id (idempotency receipt) and creation-time background.
    /// Idempotent on the id like
    /// [`Self::create_workspace_detailed_with_id`].
    #[allow(clippy::too_many_arguments)]
    pub fn create_workspace_worktree_with_id(
        &mut self,
        workspace_id: String,
        project_id: &str,
        cwd: String,
        worktree_root: String,
        branch: String,
        base_branch: Option<String>,
        main_repo_root: String,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
    ) -> Result<Workspace> {
        self.create_workspace_worktree_with_id_gated(
            workspace_id,
            project_id,
            cwd,
            worktree_root,
            branch,
            base_branch,
            main_repo_root,
            background,
            parent_workspace_id,
            None,
        )
    }

    /// [`Self::create_workspace_worktree_with_id`] with a
    /// commit guard claimed inside the registry flock (see
    /// [`Self::create_workspace_detailed_with_id_gated`]):
    /// eviction/attenuation between the native `git worktree
    /// add` and this record refuses here and the caller
    /// rolls the checkout back, leaving no orphan worktree
    /// or workspace.
    #[allow(clippy::too_many_arguments)]
    pub fn create_workspace_worktree_with_id_gated(
        &mut self,
        workspace_id: String,
        project_id: &str,
        cwd: String,
        worktree_root: String,
        branch: String,
        base_branch: Option<String>,
        main_repo_root: String,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.create_workspace_worktree_locked(
            workspace_id,
            project_id,
            cwd,
            worktree_root,
            branch,
            base_branch,
            main_repo_root,
            background,
            parent_workspace_id,
            guard,
        );
        self.end_write();
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn create_workspace_worktree_locked(
        &mut self,
        workspace_id: String,
        project_id: &str,
        cwd: String,
        worktree_root: String,
        branch: String,
        base_branch: Option<String>,
        main_repo_root: String,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        if let Some(existing) = self.get_workspace(&workspace_id) {
            claim_guard(guard)?;
            return Ok(existing.clone());
        }
        if self.get_project(project_id).is_none() {
            return Err(AgentsError::ProjectNotFound(project_id.to_string()));
        }
        claim_guard(guard)?;
        let mut ws = Workspace::with_id(
            workspace_id,
            project_id.to_string(),
            canonical_workspace_path(&cwd),
            WorkspaceKind::Worktree,
        );
        ws.worktree_root = Some(canonical_workspace_path(&worktree_root));
        ws.branch = Some(branch);
        ws.base_branch = base_branch;
        ws.main_repo_root = Some(canonical_workspace_path(&main_repo_root));
        ws.is_agents_owned_worktree = true;
        ws.background = background;
        ws.parent_workspace_id = parent_workspace_id;
        self.workspaces.push(ws.clone());
        self.save()?;
        Ok(ws)
    }

    /// Clear `archivedAt` (workspace unarchive/recovery).
    pub fn unarchive_workspace(&mut self, workspace_id: &str) -> Result<Workspace> {
        self.unarchive_workspace_gated(workspace_id, None)
    }

    /// [`Self::unarchive_workspace`] with a commit guard
    /// claimed inside the registry flock, after the disk
    /// refresh and existence check and before any mutation:
    /// the workspace commit point of a gated restore. A
    /// session evicted/attenuated while the restore queued
    /// on the lane/flock or recreated the worktree refuses
    /// here (`permission_denied`) and the caller rolls the
    /// recreated checkout back instead of unarchiving under
    /// revoked authority. `None` is the unguarded
    /// local/CLI path.
    pub fn unarchive_workspace_gated(
        &mut self,
        workspace_id: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.unarchive_workspace_locked(workspace_id, guard);
        self.end_write();
        result
    }

    fn unarchive_workspace_locked(
        &mut self,
        workspace_id: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        let index = self
            .workspaces
            .iter()
            .position(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        claim_guard(guard)?;
        let ws = &mut self.workspaces[index];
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
        filter_workspaces(&self.workspaces, include_archived, include_background)
    }

    pub fn set_workspace_background(
        &mut self,
        workspace_id: &str,
        background: bool,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.set_workspace_background_locked(workspace_id, background);
        self.end_write();
        result
    }

    fn set_workspace_background_locked(
        &mut self,
        workspace_id: &str,
        background: bool,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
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
    pub fn set_workspace_parent(
        &mut self,
        workspace_id: &str,
        parent_workspace_id: &str,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.set_workspace_parent_locked(workspace_id, parent_workspace_id);
        self.end_write();
        result
    }

    fn set_workspace_parent_locked(
        &mut self,
        workspace_id: &str,
        parent_workspace_id: &str,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        if workspace_id == parent_workspace_id {
            return Err(AgentsError::InvalidConfig(
                "workspace cannot be its own parent".into(),
            ));
        }
        let ws = self
            .workspaces
            .iter_mut()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        // Ancestry is recorded once at creation; never rewritten.
        if ws.parent_workspace_id.is_none() {
            ws.parent_workspace_id = Some(parent_workspace_id.to_string());
            ws.updated_at = Utc::now();
        }
        let out = ws.clone();
        self.save()?;
        Ok(out)
    }

    pub fn set_workspace_title(
        &mut self,
        workspace_id: &str,
        title: Option<&str>,
    ) -> Result<Workspace> {
        self.set_workspace_title_gated(workspace_id, title, None)
    }

    /// [`Self::set_workspace_title`] with a commit guard
    /// claimed inside the registry flock, after the disk
    /// refresh and existence/validation checks and before
    /// any in-memory or durable mutation: a session
    /// evicted/attenuated, or a handler aborted, while this
    /// write queued on the flock (up to 10s) commits nothing
    /// (`permission_denied`) instead of retitling under
    /// revoked `workspace.manage`/`hub.execute` authority.
    /// The label catalog/assignment, pin, and metadata
    /// gated variants claim at the same point in their own
    /// locked bodies. `None` is the unguarded local/CLI path.
    pub fn set_workspace_title_gated(
        &mut self,
        workspace_id: &str,
        title: Option<&str>,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.set_workspace_title_locked(workspace_id, title, guard);
        self.end_write();
        result
    }

    fn set_workspace_title_locked(
        &mut self,
        workspace_id: &str,
        title: Option<&str>,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        let index = self
            .workspaces
            .iter()
            .position(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        claim_guard(guard)?;
        let ws = &mut self.workspaces[index];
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
        self.set_workspace_metadata_gated(workspace_id, metadata, None)
    }

    /// [`Self::set_workspace_metadata`] with a commit guard
    /// claimed inside the registry flock (see
    /// [`Self::set_workspace_title_gated`]).
    pub fn set_workspace_metadata_gated(
        &mut self,
        workspace_id: &str,
        metadata: HashMap<String, Value>,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.set_workspace_metadata_locked(workspace_id, metadata, guard);
        self.end_write();
        result
    }

    fn set_workspace_metadata_locked(
        &mut self,
        workspace_id: &str,
        metadata: HashMap<String, Value>,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        let index = self
            .workspaces
            .iter()
            .position(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        claim_guard(guard)?;
        let ws = &mut self.workspaces[index];
        ws.metadata = metadata;
        ws.updated_at = Utc::now();
        let out = ws.clone();
        self.save()?;
        Ok(out)
    }

    /// Archive a workspace (soft delete). Agents keep their `workspaceId`;
    /// history must not infer workspace lifecycle from agent state.
    pub fn archive_workspace(&mut self, workspace_id: &str) -> Result<Workspace> {
        self.archive_workspace_gated(workspace_id, None)
    }

    /// [`Self::archive_workspace`] with a commit guard
    /// claimed inside the registry flock, after the disk
    /// refresh and existence check and before any mutation:
    /// the workspace commit point of a gated archive. A
    /// session evicted/attenuated while the archive queued
    /// on the lane/flock or cascaded into its agents refuses
    /// here (`permission_denied`) and the caller rolls the
    /// stamped agents back instead of archiving under
    /// revoked authority. `None` is the unguarded
    /// local/CLI path.
    pub fn archive_workspace_gated(
        &mut self,
        workspace_id: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.begin_write()?;
        let result = self.archive_workspace_locked(workspace_id, guard);
        self.end_write();
        result
    }

    fn archive_workspace_locked(
        &mut self,
        workspace_id: &str,
        guard: Option<&CommitGuard>,
    ) -> Result<Workspace> {
        self.ensure_not_frozen()?;
        let index = self
            .workspaces
            .iter()
            .position(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        claim_guard(guard)?;
        let ws = &mut self.workspaces[index];
        ws.archived_at = Some(Utc::now());
        ws.updated_at = Utc::now();
        let out = ws.clone();
        self.save()?;
        Ok(out)
    }
}

/// Three-way merge of one registry collection (see the
/// baseline fields on [`WorkspaceRegistry`]). Identity is
/// `key`; change detection compares serialized form, so no
/// `PartialEq` is needed on the record types.
fn merge_entries<T: Clone + PartialEq>(
    memory: &[T],
    baseline: &[T],
    disk: &[T],
    key: impl Fn(&T) -> String,
) -> Vec<T> {
    // Direct struct equality instead of serializing baseline
    // and memory entries to Value trees per write: every
    // field (including preserved extras) is Eq-comparable,
    // and alias spellings/timestamp formats already collapse
    // to the same value at parse time.
    let baseline_by_key: std::collections::HashMap<String, &T> =
        baseline.iter().map(|e| (key(e), e)).collect();
    let memory_by_key: std::collections::HashMap<String, &T> =
        memory.iter().map(|e| (key(e), e)).collect();
    let disk_keys: std::collections::HashSet<String> = disk.iter().map(&key).collect();
    let mut out = Vec::new();
    for disk_entry in disk {
        let k = key(disk_entry);
        match memory_by_key.get(&k) {
            // Deleted here since baseline: stays deleted.
            None if baseline_by_key.contains_key(&k) => {}
            // Changed here since baseline: local edit wins.
            Some(local) if baseline_by_key.get(&k) != Some(local) => {
                out.push((*local).clone());
            }
            // Unchanged here (or unknown locally): disk wins.
            _ => out.push(disk_entry.clone()),
        }
    }
    for local in memory {
        let k = key(local);
        if disk_keys.contains(&k) {
            continue;
        }
        // New here, or changed here while deleted on disk:
        // keep. Unchanged here and deleted on disk: deletion
        // by the other process wins.
        if baseline_by_key.get(&k) != Some(&local) {
            out.push(local.clone());
        }
    }
    out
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
    fn merge_entries_struct_equality_matrix() {
        // (id, value) rows: local-changed wins, disk wins when
        // unchanged, deleted-here stays deleted, new-local
        // kept, unchanged deleted-on-disk drops, duplicate
        // disk keys of a deleted-here id both stay deleted.
        let row = |id: &str, v: i64| (id.to_string(), v);
        let baseline = vec![row("a", 1), row("b", 1), row("c", 1), row("d", 1)];
        let memory = vec![row("a", 2), row("b", 1), row("e", 1)];
        let disk = vec![row("a", 1), row("b", 9), row("c", 1), row("c", 1)];
        let merged = merge_entries(&memory, &baseline, &disk, |r| r.0.clone());
        assert_eq!(merged, vec![row("a", 2), row("b", 9), row("e", 1)]);
    }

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
    fn workspace_create_canonicalizes_relative_path() {
        // Dogfood39: `workspace create .` stored cwd="." and
        // later status resolved against the reader's cwd.
        let dir = tempfile::tempdir().unwrap();
        let mut reg = WorkspaceRegistry::new(dir.path());
        let project = reg.find_or_create_project(".").unwrap();
        assert!(
            Path::new(&project.root_path).is_absolute(),
            "{}",
            project.root_path
        );
        assert_eq!(project.root_path, canonical_workspace_path("."),);
        let ws = reg
            .create_workspace(&project.project_id, ".".into(), WorkspaceKind::Directory)
            .unwrap();
        assert_eq!(ws.cwd, project.root_path);
        assert_ne!(ws.cwd, ".");
        // Relative subpath absolutizes lexically when missing.
        let missing = canonical_workspace_path("no-such-dir-xyz/sub");
        assert!(Path::new(&missing).is_absolute(), "{missing}");
        assert!(missing.ends_with("no-such-dir-xyz/sub"), "{missing}");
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
    #[test]
    fn stale_registry_save_preserves_other_process_entries() {
        // Daemon + secondary CLI registries on one home: the
        // stale instance's whole-file save must merge, not
        // erase, entries the other created or edited meanwhile.
        let dir = tempfile::tempdir().unwrap();
        let mut daemon = WorkspaceRegistry::new(dir.path());
        let project = daemon.find_or_create_project("/tmp/work").unwrap();
        let ws_a = daemon
            .create_workspace(
                &project.project_id,
                "/tmp/work".into(),
                WorkspaceKind::LocalCheckout,
            )
            .unwrap();

        let mut cli = WorkspaceRegistry::new(dir.path());
        cli.load_read_only().unwrap();

        // Daemon creates another workspace and retitles A.
        let ws_b = daemon
            .create_workspace(
                &project.project_id,
                "/tmp/work2".into(),
                WorkspaceKind::LocalCheckout,
            )
            .unwrap();
        daemon
            .set_workspace_title(&ws_a.workspace_id, Some("daemon title"))
            .unwrap();

        // Stale CLI pins A: B and the daemon title survive.
        cli.set_workspace_pinned(&ws_a.workspace_id, true).unwrap();
        let mut check = WorkspaceRegistry::new(dir.path());
        check.load_read_only().unwrap();
        assert_eq!(check.workspaces.len(), 2);
        let a = check.get_workspace(&ws_a.workspace_id).unwrap();
        assert_eq!(a.title.as_deref(), Some("daemon title"));
        assert!(a.pinned_at.is_some());
        assert!(check.get_workspace(&ws_b.workspace_id).is_some());

        // Labels likewise: a label created by the daemon after
        // the CLI loaded survives the CLI creating its own.
        daemon.create_label("urgent", "red").unwrap();
        cli.create_label("later", "blue").unwrap();
        let mut check = WorkspaceRegistry::new(dir.path());
        check.load_read_only().unwrap();
        let names: Vec<&str> = check.labels.iter().map(|l| l.name.as_str()).collect();
        assert!(names.contains(&"urgent"), "{names:?}");
        assert!(names.contains(&"later"), "{names:?}");
    }

    #[test]
    fn parent_workspace_recorded_once_and_persisted() {
        let dir = tempfile::tempdir().unwrap();
        let mut reg = WorkspaceRegistry::new(dir.path());
        let project = reg.find_or_create_project("/tmp/work").unwrap();
        let parent = reg
            .create_workspace(
                &project.project_id,
                "/tmp/work".into(),
                WorkspaceKind::LocalCheckout,
            )
            .unwrap();
        let child = reg
            .create_workspace(
                &project.project_id,
                "/tmp/work2".into(),
                WorkspaceKind::LocalCheckout,
            )
            .unwrap();
        assert!(child.parent_workspace_id.is_none());
        let child = reg
            .set_workspace_parent(&child.workspace_id, &parent.workspace_id)
            .unwrap();
        assert_eq!(
            child.parent_workspace_id.as_deref(),
            Some(parent.workspace_id.as_str())
        );
        // Recorded once: a later stamp does not rewrite ancestry.
        let child = reg
            .set_workspace_parent(&child.workspace_id, "wks_other")
            .unwrap();
        assert_eq!(
            child.parent_workspace_id.as_deref(),
            Some(parent.workspace_id.as_str())
        );
        assert!(reg
            .set_workspace_parent(&child.workspace_id, &child.workspace_id)
            .is_err());
        let mut reg2 = WorkspaceRegistry::new(dir.path());
        reg2.load().unwrap();
        let loaded = reg2
            .list_workspaces(true)
            .into_iter()
            .find(|w| w.workspace_id == child.workspace_id)
            .unwrap();
        assert_eq!(
            loaded.parent_workspace_id.as_deref(),
            Some(parent.workspace_id.as_str())
        );
    }
    fn registry_with_workspace(dir: &tempfile::TempDir) -> (WorkspaceRegistry, String) {
        let mut reg = WorkspaceRegistry::new(dir.path());
        let project = reg.find_or_create_project("/tmp/work").unwrap();
        let ws = reg
            .create_workspace(
                &project.project_id,
                "/tmp/work".into(),
                WorkspaceKind::LocalCheckout,
            )
            .unwrap();
        (reg, ws.workspace_id)
    }

    #[test]
    fn extra_fields_and_explicit_nulls_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let projects_dir = dir.path().join("projects");
        std::fs::create_dir_all(&projects_dir).unwrap();
        std::fs::write(
            projects_dir.join("projects.json"),
            serde_json::json!([{
                "projectId": "prj_1", "projectKey": null, "rootPath": "/tmp/work",
                "kind": "git", "displayName": "work", "customName": null,
                "customIconRevision": null,
                "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
                "archivedAt": null, "futureProjectField": {"nested": [1, null]}
            }])
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            projects_dir.join("workspaces.json"),
            serde_json::json!([{
                "workspaceId": "wks_1", "projectId": "prj_1", "cwd": "/tmp/work",
                "kind": "local_checkout", "displayName": "work", "title": null,
                "branch": null, "worktreeRoot": null, "baseBranch": null,
                "isPaseoOwnedWorktree": false, "mainRepoRoot": null,
                "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
                "archivedAt": null, "metadata": {}, "pinnedAt": null,
                "untrustedSource": {"kind": "change_request", "forge": "github",
                    "number": 7, "headRepository": "fork/work"},
                "futureWorkspaceField": "kept"
            }])
            .to_string(),
        )
        .unwrap();
        let mut reg = WorkspaceRegistry::new(dir.path());
        reg.load().unwrap();
        // A mutation save must not drop unknown fields or turn
        // explicit nulls into absent keys.
        reg.set_workspace_pinned("wks_1", true).unwrap();
        let projects: Value = serde_json::from_str(
            &std::fs::read_to_string(projects_dir.join("projects.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            projects[0]["futureProjectField"],
            serde_json::json!({"nested": [1, null]})
        );
        for field in [
            "projectKey",
            "customName",
            "customIconRevision",
            "archivedAt",
        ] {
            assert!(
                projects[0][field].is_null(),
                "{field} must stay explicit null"
            );
        }
        let workspaces: Value = serde_json::from_str(
            &std::fs::read_to_string(projects_dir.join("workspaces.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(workspaces[0]["futureWorkspaceField"], "kept");
        assert_eq!(workspaces[0]["untrustedSource"]["number"], 7);
        for field in [
            "title",
            "branch",
            "worktreeRoot",
            "baseBranch",
            "mainRepoRoot",
            "archivedAt",
        ] {
            assert!(
                workspaces[0][field].is_null(),
                "{field} must stay explicit null"
            );
        }
        assert!(workspaces[0]["pinnedAt"].is_string());
        // `labels` is `string[]?`: absent stays absent.
        assert!(workspaces[0].get("labels").is_none());
        // Unpin restores the explicit null.
        let ws = reg.set_workspace_pinned("wks_1", false).unwrap();
        assert_eq!(serde_json::to_value(&ws).unwrap()["pinnedAt"], Value::Null);
        // Re-pin keeps the first timestamp (retry cannot reorder).
        let first = reg.set_workspace_pinned("wks_1", true).unwrap().pinned_at;
        let again = reg.set_workspace_pinned("wks_1", true).unwrap().pinned_at;
        assert_eq!(first, again);
        assert!(first.is_some());
    }

    #[test]
    fn label_catalog_uniqueness_assignment_rename_delete() {
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        // Kernel normalization: whitespace collapsed/trimmed,
        // colour canonicalized case-insensitively.
        let label = reg.create_label("  Needs   Review ", " VIOLET ").unwrap();
        assert_eq!(label.name, "Needs Review");
        assert_eq!(label.color, "violet");
        // Case-insensitive uniqueness.
        assert!(matches!(
            reg.create_label("needs review", "sky"),
            Err(AgentsError::WorkspaceLabelAlreadyExists(_))
        ));
        assert!(matches!(
            reg.create_label("Other", "chartreuse"),
            Err(AgentsError::WorkspaceLabelInvalid(_))
        ));
        assert!(matches!(
            reg.create_label("   ", "sky"),
            Err(AgentsError::WorkspaceLabelInvalid(_))
        ));
        reg.create_label("Blocked", "red").unwrap();
        // Assignment stores catalog display names, deduplicated;
        // unknown names are refused.
        let ws = reg
            .set_workspace_labels(
                &wid,
                &[
                    "needs  review".to_string(),
                    "BLOCKED".to_string(),
                    "Blocked".to_string(),
                ],
            )
            .unwrap();
        assert_eq!(
            ws.labels.as_deref(),
            Some(&["Needs Review".to_string(), "Blocked".to_string()][..])
        );
        assert!(matches!(
            reg.set_workspace_labels(&wid, &["ghost".to_string()]),
            Err(AgentsError::WorkspaceLabelNotFound(_))
        ));
        // Rename onto an existing name is refused, not merged.
        assert!(matches!(
            reg.update_label("Blocked", Some("needs review"), None),
            Err(AgentsError::WorkspaceLabelAlreadyExists(_))
        ));
        // Rename + recolour in one commit rewrites assignments.
        let edited = reg
            .update_label("needs review", Some("Ready"), Some("emerald"))
            .unwrap();
        assert_eq!(edited.name, "Ready");
        assert_eq!(edited.color, "emerald");
        assert_eq!(
            reg.get_workspace(&wid).unwrap().labels.as_deref(),
            Some(&["Ready".to_string(), "Blocked".to_string()][..])
        );
        // Case-only rename also rewrites the stored display name.
        reg.update_label("Ready", Some("READY"), None).unwrap();
        assert_eq!(
            reg.get_workspace(&wid).unwrap().labels.as_deref(),
            Some(&["READY".to_string(), "Blocked".to_string()][..])
        );
        // Recolour-only is catalog-only and leaves assignments.
        reg.update_label("blocked", None, Some("amber")).unwrap();
        assert_eq!(reg.list_labels()[1].color, "amber");
        // Empty edit and unknown label are errors.
        assert!(matches!(
            reg.update_label("READY", None, None),
            Err(AgentsError::WorkspaceLabelInvalid(_))
        ));
        assert!(matches!(
            reg.delete_label("ghost"),
            Err(AgentsError::WorkspaceLabelNotFound(_))
        ));
        // Delete strips assignments; clearing the last one makes
        // the workspace unlabelled (field absent).
        reg.delete_label("READY").unwrap();
        assert_eq!(
            reg.get_workspace(&wid).unwrap().labels.as_deref(),
            Some(&["Blocked".to_string()][..])
        );
        reg.delete_label("blocked").unwrap();
        assert_eq!(reg.get_workspace(&wid).unwrap().labels, None);
        assert!(reg.list_labels().is_empty());
        // Catalog + assignments survive a reload; no transaction
        // marker is left behind.
        assert!(!dir
            .path()
            .join("projects/workspace-labels.transaction.json")
            .exists());
        let mut reg2 = WorkspaceRegistry::new(dir.path());
        reg2.load().unwrap();
        assert!(reg2.list_labels().is_empty());
        assert_eq!(reg2.get_workspace(&wid).unwrap().labels, None);
    }

    #[test]
    fn label_assignment_error_precedence_and_order() {
        // The HashMap catalog lookup must keep the scan's
        // observable order: per name in request order,
        // normalize errors and unknown names surface at
        // their position, and both beat the workspace
        // lookup; duplicates (exact and normalized forms)
        // collapse to the first display name in place.
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        reg.create_label("Alpha", "red").unwrap();
        reg.create_label("Beta", "sky").unwrap();
        let ws = reg
            .set_workspace_labels(
                &wid,
                &[
                    "beta".to_string(),
                    " ALPHA ".to_string(),
                    "Beta".to_string(),
                    "alpha".to_string(),
                ],
            )
            .unwrap();
        assert_eq!(
            ws.labels.as_deref(),
            Some(&["Beta".to_string(), "Alpha".to_string()][..])
        );
        // Unknown before blank: the unknown name errors.
        assert!(matches!(
            reg.set_workspace_labels(&wid, &["ghost".to_string(), "  ".to_string()]),
            Err(AgentsError::WorkspaceLabelNotFound(name)) if name == "ghost"
        ));
        // Blank before unknown: the normalize error wins.
        assert!(matches!(
            reg.set_workspace_labels(&wid, &["  ".to_string(), "ghost".to_string()]),
            Err(AgentsError::WorkspaceLabelInvalid(_))
        ));
        // Label errors beat an unknown workspace id.
        assert!(matches!(
            reg.set_workspace_labels("no-such-workspace", &["ghost".to_string()]),
            Err(AgentsError::WorkspaceLabelNotFound(_))
        ));
        assert!(matches!(
            reg.set_workspace_labels("no-such-workspace", &["Alpha".to_string()]),
            Err(AgentsError::WorkspaceNotFound(_))
        ));
        // A failed assignment leaves the stored one intact.
        assert_eq!(
            reg.get_workspace(&wid).unwrap().labels.as_deref(),
            Some(&["Beta".to_string(), "Alpha".to_string()][..])
        );
    }

    #[test]
    fn label_rename_crash_recovery_prepared_rolls_back() {
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        reg.create_label("Old", "sky").unwrap();
        reg.set_workspace_labels(&wid, &["Old".to_string()])
            .unwrap();
        // Simulate a crash mid-rename: prepared marker written and
        // the catalog after-image landed, workspaces did not.
        let txn = LabelTransaction {
            phase: "prepared".to_string(),
            before: LabelImages {
                labels: reg.labels.clone(),
                workspaces: reg.workspaces.clone(),
            },
            after: LabelImages {
                labels: vec![WorkspaceLabel {
                    name: "New".into(),
                    color: "sky".into(),
                    extra: Map::new(),
                }],
                workspaces: reg
                    .workspaces
                    .iter()
                    .cloned()
                    .map(|mut w| {
                        w.labels = Some(vec!["New".into()]);
                        w
                    })
                    .collect(),
            },
        };
        write_json_atomic(&reg.label_transaction_path(), &txn).unwrap();
        write_json_atomic(&reg.labels_path(), &txn.after.labels).unwrap();
        drop(reg);
        let mut recovered = WorkspaceRegistry::new(dir.path());
        recovered.load().unwrap();
        assert!(!recovered.is_frozen());
        assert_eq!(recovered.list_labels()[0].name, "Old");
        assert_eq!(
            recovered.get_workspace(&wid).unwrap().labels.as_deref(),
            Some(&["Old".to_string()][..])
        );
        assert!(!recovered.label_transaction_path().exists());
    }

    #[cfg(unix)]
    #[test]
    fn load_recovery_waits_for_registry_flock_and_is_bounded() {
        // A prepared marker under a held registry flock belongs
        // to a label transaction still in flight in another
        // process: primary load must not roll it back from
        // underneath the committer. It waits (bounded), then
        // recovers once the flock is released.
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, _wid) = registry_with_workspace(&dir);
        reg.create_label("Old", "sky").unwrap();
        let txn = LabelTransaction {
            phase: "prepared".to_string(),
            before: LabelImages {
                labels: reg.labels.clone(),
                workspaces: reg.workspaces.clone(),
            },
            after: LabelImages {
                labels: Vec::new(),
                workspaces: Vec::new(),
            },
        };
        write_json_atomic(&reg.label_transaction_path(), &txn).unwrap();
        let lock_path = reg.registry_lock_path();
        drop(reg);

        let held = agents_fs::file_lock::FileLock::try_acquire(&lock_path)
            .unwrap()
            .expect("test holds the registry flock");
        let mut blocked = WorkspaceRegistry::new(dir.path());
        let err = blocked
            .load_with_lock_wait(std::time::Duration::from_millis(50))
            .unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
        assert!(
            blocked.label_transaction_path().exists(),
            "no rollback while another process holds the flock"
        );
        drop(held);

        let mut recovered = WorkspaceRegistry::new(dir.path());
        recovered.load().unwrap();
        assert!(!recovered.is_frozen());
        assert_eq!(recovered.list_labels()[0].name, "Old");
        assert!(!recovered.label_transaction_path().exists());
    }

    #[test]
    fn label_committed_marker_never_reapplies_stale_images() {
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        reg.create_label("New", "sky").unwrap();
        reg.set_workspace_labels(&wid, &["New".to_string()])
            .unwrap();
        // Committed marker from the rename, then a later registry
        // mutation (title) that the stale after-image lacks.
        let txn = LabelTransaction {
            phase: "committed".to_string(),
            before: LabelImages {
                labels: Vec::new(),
                workspaces: Vec::new(),
            },
            after: LabelImages {
                labels: reg.labels.clone(),
                workspaces: reg.workspaces.clone(),
            },
        };
        write_json_atomic(&reg.label_transaction_path(), &txn).unwrap();
        reg.set_workspace_title(&wid, Some("Later title")).unwrap();
        drop(reg);
        let mut recovered = WorkspaceRegistry::new(dir.path());
        recovered.load().unwrap();
        assert!(!recovered.is_frozen());
        assert_eq!(recovered.list_labels()[0].name, "New");
        assert_eq!(
            recovered.get_workspace(&wid).unwrap().title.as_deref(),
            Some("Later title")
        );
        assert!(!recovered.label_transaction_path().exists());
    }

    #[test]
    fn label_rename_failure_rolls_back_and_freeze_on_uncertain() {
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        reg.create_label("Old", "sky").unwrap();
        reg.set_workspace_labels(&wid, &["Old".to_string()])
            .unwrap();
        // Failure before the commit point with a working rollback:
        // the request is rejected, state stays at the before
        // image, the marker is gone, and a retry succeeds.
        reg.label_faults.insert(LabelFault::Workspaces);
        assert!(reg.update_label("Old", Some("New"), None).is_err());
        assert!(!reg.is_frozen());
        assert_eq!(reg.list_labels()[0].name, "Old");
        assert!(!reg.label_transaction_path().exists());
        let mut reloaded = WorkspaceRegistry::new(dir.path());
        reloaded.load().unwrap();
        assert_eq!(reloaded.list_labels()[0].name, "Old");
        reg.label_faults.clear();
        reg.update_label("Old", Some("New"), None).unwrap();
        assert_eq!(
            reg.get_workspace(&wid).unwrap().labels.as_deref(),
            Some(&["New".to_string()][..])
        );
        // Failure whose rollback also fails: uncertain, frozen.
        // Reads keep the last acknowledged cache; every write —
        // label or not — refuses with the uncertain error.
        reg.label_faults.insert(LabelFault::Workspaces);
        reg.label_faults.insert(LabelFault::RollbackCatalog);
        assert!(matches!(
            reg.update_label("New", Some("Newer"), None),
            Err(AgentsError::WorkspaceLabelStorageUncertain)
        ));
        assert!(reg.is_frozen());
        assert_eq!(reg.list_labels()[0].name, "New");
        assert!(matches!(
            reg.create_label("Other", "red"),
            Err(AgentsError::WorkspaceLabelStorageUncertain)
        ));
        assert!(matches!(
            reg.set_workspace_pinned(&wid, true),
            Err(AgentsError::WorkspaceLabelStorageUncertain)
        ));
        assert!(matches!(
            reg.set_workspace_title(&wid, Some("Nope")),
            Err(AgentsError::WorkspaceLabelStorageUncertain)
        ));
        assert!(reg.get_workspace(&wid).is_some());
        // Restart recovery rolls the prepared transaction back
        // and unfreezes.
        drop(reg);
        let mut recovered = WorkspaceRegistry::new(dir.path());
        recovered.load().unwrap();
        assert!(!recovered.is_frozen());
        assert_eq!(recovered.list_labels()[0].name, "New");
        assert_eq!(
            recovered.get_workspace(&wid).unwrap().labels.as_deref(),
            Some(&["New".to_string()][..])
        );
    }

    #[test]
    fn label_prepared_transaction_freezes_read_only_load() {
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        reg.create_label("Old", "sky").unwrap();
        let txn = LabelTransaction {
            phase: "prepared".to_string(),
            before: LabelImages {
                labels: reg.labels.clone(),
                workspaces: reg.workspaces.clone(),
            },
            after: LabelImages {
                labels: Vec::new(),
                workspaces: Vec::new(),
            },
        };
        write_json_atomic(&reg.label_transaction_path(), &txn).unwrap();
        drop(reg);
        // A secondary/read-only load performs no recovery: the
        // marker stays and writes freeze until the primary runs.
        let mut secondary = WorkspaceRegistry::new(dir.path());
        secondary.load_read_only().unwrap();
        assert!(secondary.is_frozen());
        assert!(secondary.label_transaction_path().exists());
        assert!(matches!(
            secondary.set_workspace_pinned(&wid, true),
            Err(AgentsError::WorkspaceLabelStorageUncertain)
        ));
        // Corrupt transaction: primary load freezes instead of
        // guessing, reads still available.
        std::fs::write(secondary.label_transaction_path(), "{not json").unwrap();
        let mut primary = WorkspaceRegistry::new(dir.path());
        primary.load().unwrap();
        assert!(primary.is_frozen());
        assert_eq!(primary.list_labels()[0].name, "Old");
    }

    #[test]
    fn refresh_racing_cli_label_transaction_does_not_freeze_writes() {
        // P1: the daemon's read-refresh takes no flock, so it can
        // observe a CLI label rename mid-transaction (prepared
        // marker, after-image catalog). That must skip one merge
        // pass, never freeze daemon workspace writes until
        // restart.
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        reg.create_label("Old", "sky").unwrap();
        let txn = LabelTransaction {
            phase: "prepared".to_string(),
            before: LabelImages {
                labels: reg.labels.clone(),
                workspaces: reg.workspaces.clone(),
            },
            after: LabelImages {
                labels: vec![WorkspaceLabel {
                    name: "New".into(),
                    color: "sky".into(),
                    extra: Map::new(),
                }],
                workspaces: reg.workspaces.clone(),
            },
        };
        write_json_atomic(&reg.label_transaction_path(), &txn).unwrap();
        write_json_atomic(&reg.labels_path(), &txn.after.labels).unwrap();
        // Daemon read-refresh races the in-flight transaction.
        reg.refresh_external().unwrap();
        assert!(!reg.is_frozen(), "raced refresh must not freeze");
        assert_eq!(reg.list_labels()[0].name, "Old", "merge skipped");
        // CLI commits and removes the marker; the next refresh
        // merges the rename and writes work.
        std::fs::remove_file(reg.label_transaction_path()).unwrap();
        reg.refresh_external().unwrap();
        assert_eq!(reg.list_labels()[0].name, "New");
        reg.set_workspace_pinned(&wid, true).unwrap();
    }

    #[test]
    fn leftover_label_transaction_freezes_until_recovered_then_unfreezes() {
        // A prepared marker still present under the flock is a
        // leftover (its writer is gone): writes freeze. Once
        // recovery removes it, the next write unfreezes itself
        // instead of staying frozen until restart.
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        reg.create_label("Old", "sky").unwrap();
        let txn = LabelTransaction {
            phase: "prepared".to_string(),
            before: LabelImages {
                labels: reg.labels.clone(),
                workspaces: reg.workspaces.clone(),
            },
            after: LabelImages {
                labels: Vec::new(),
                workspaces: Vec::new(),
            },
        };
        write_json_atomic(&reg.label_transaction_path(), &txn).unwrap();
        assert!(matches!(
            reg.set_workspace_pinned(&wid, true),
            Err(AgentsError::WorkspaceLabelStorageUncertain)
        ));
        assert!(reg.is_frozen());
        // Primary recovery: rollback + marker removal.
        std::fs::remove_file(reg.label_transaction_path()).unwrap();
        reg.set_workspace_pinned(&wid, true).unwrap();
        assert!(!reg.is_frozen());
        // Corrupt marker: same freeze-while-present contract.
        std::fs::write(reg.label_transaction_path(), "{not json").unwrap();
        assert!(reg.set_workspace_pinned(&wid, false).is_err());
        std::fs::remove_file(reg.label_transaction_path()).unwrap();
        reg.set_workspace_pinned(&wid, false).unwrap();
        assert!(!reg.is_frozen());
    }

    #[test]
    fn invalid_label_catalog_unfreezes_when_fixed_on_disk() {
        // A hand-edited catalog typo (bad colour) freezes writes
        // while present; fixing the file unfreezes on the next
        // refresh/write instead of requiring a daemon restart.
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, _wid) = registry_with_workspace(&dir);
        reg.create_label("Old", "sky").unwrap();
        let bad = vec![WorkspaceLabel {
            name: "Old".into(),
            color: "chartreuse".into(),
            extra: Map::new(),
        }];
        write_json_atomic(&reg.labels_path(), &bad).unwrap();
        reg.refresh_external().unwrap();
        assert!(reg.is_frozen());
        assert!(reg.create_label("Other", "red").is_err());
        let fixed = vec![WorkspaceLabel {
            name: "Old".into(),
            color: "sky".into(),
            extra: Map::new(),
        }];
        write_json_atomic(&reg.labels_path(), &fixed).unwrap();
        reg.create_label("Other", "red").unwrap();
        assert!(!reg.is_frozen());
        assert_eq!(reg.list_labels().len(), 2);
    }
    #[test]
    fn label_name_and_color_caps() {
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, wid) = registry_with_workspace(&dir);
        // At cap passes; one byte over (after normalization)
        // is invalid on create, rename, and assignment lookup.
        let at_cap = "a".repeat(MAX_WORKSPACE_LABEL_NAME_BYTES);
        reg.create_label(&at_cap, "red").unwrap();
        let over = "b".repeat(MAX_WORKSPACE_LABEL_NAME_BYTES + 1);
        assert!(matches!(
            reg.create_label(&over, "red"),
            Err(AgentsError::WorkspaceLabelInvalid(_))
        ));
        assert!(matches!(
            reg.update_label(&at_cap, Some(&over), None),
            Err(AgentsError::WorkspaceLabelInvalid(_))
        ));
        assert!(matches!(
            reg.set_workspace_labels(&wid, std::slice::from_ref(&over)),
            Err(AgentsError::WorkspaceLabelInvalid(_))
        ));
        // Whitespace padding does not count: normalization
        // runs before the cap.
        reg.create_label(&format!("  {}  ", "c".repeat(100)), "sky")
            .unwrap();
        // Hostile colour: echo capped at 256 bytes, never the
        // whole frame-sized value.
        let hostile = "x".repeat(100_000);
        let err = reg.create_label("Other", &hostile).unwrap_err();
        let message = err.to_string();
        assert!(message.len() < 512, "echo unbounded: {}", message.len());
        assert!(message.contains(&"x".repeat(256)));
        assert!(!message.contains(&"x".repeat(257)));
        // Hostile unknown name on update/delete: same cap.
        let err = reg.delete_label(&hostile).unwrap_err();
        assert!(err.to_string().len() < 320, "{}", err.to_string().len());
    }

    #[test]
    fn planted_over_cap_catalog_freezes_writes_like_duplicate_or_bad_colour() {
        let valid = |name: String| WorkspaceLabel {
            name,
            color: "sky".into(),
            extra: Map::new(),
        };
        // Direct validity parity: duplicate, bad colour,
        // over-cap name, over-cap extra, over-cap count.
        assert!(WorkspaceRegistry::catalog_is_valid(&[valid("A".into())]));
        assert!(!WorkspaceRegistry::catalog_is_valid(&[
            valid("A".into()),
            valid("a".into())
        ]));
        let mut bad_colour = valid("A".into());
        bad_colour.color = "chartreuse".into();
        assert!(!WorkspaceRegistry::catalog_is_valid(&[bad_colour]));
        assert!(!WorkspaceRegistry::catalog_is_valid(&[valid(
            "a".repeat(MAX_WORKSPACE_LABEL_NAME_BYTES + 1)
        )]));
        let mut fat_extra = valid("A".into());
        fat_extra.extra.insert(
            "blob".into(),
            Value::String("x".repeat(MAX_WORKSPACE_LABEL_EXTRA_RETAINED_BYTES)),
        );
        assert!(!WorkspaceRegistry::catalog_is_valid(&[fat_extra]));
        let many: Vec<WorkspaceLabel> = (0..=MAX_WORKSPACE_LABEL_CATALOG_ENTRIES)
            .map(|i| valid(format!("label-{i}")))
            .collect();
        assert!(!WorkspaceRegistry::catalog_is_valid(&many));
        assert!(WorkspaceRegistry::catalog_is_valid(
            &many[..MAX_WORKSPACE_LABEL_CATALOG_ENTRIES]
        ));

        // Planted on disk: writes freeze while present and
        // unfreeze once fixed, exactly like the bad-colour
        // catalog above.
        for planted in [
            vec![valid("a".repeat(MAX_WORKSPACE_LABEL_NAME_BYTES + 1))],
            vec![{
                let mut label = valid("Fat".into());
                label
                    .extra
                    .insert("blob".into(), Value::String("x".repeat(64 * 1024)));
                label
            }],
            many,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (mut reg, _wid) = registry_with_workspace(&dir);
            reg.create_label("Old", "sky").unwrap();
            write_json_atomic(&reg.labels_path(), &planted).unwrap();
            reg.refresh_external().unwrap();
            assert!(reg.is_frozen(), "planted over-cap catalog must freeze");
            assert!(matches!(
                reg.create_label("Other", "red"),
                Err(AgentsError::WorkspaceLabelStorageUncertain)
            ));
            write_json_atomic(&reg.labels_path(), &[valid("Old".into())]).unwrap();
            reg.create_label("Other", "red").unwrap();
            assert!(!reg.is_frozen());
        }
    }

    #[test]
    fn label_catalog_full_refuses_create_with_resource_limit() {
        let dir = tempfile::tempdir().unwrap();
        let (mut reg, _wid) = registry_with_workspace(&dir);
        let full: Vec<WorkspaceLabel> = (0..MAX_WORKSPACE_LABEL_CATALOG_ENTRIES)
            .map(|i| WorkspaceLabel {
                name: format!("label-{i}"),
                color: "sky".into(),
                extra: Map::new(),
            })
            .collect();
        write_json_atomic(&reg.labels_path(), &full).unwrap();
        reg.refresh_external().unwrap();
        assert!(!reg.is_frozen(), "at-cap catalog is valid");
        assert!(matches!(
            reg.create_label("one-more", "red"),
            Err(AgentsError::ResourceLimit(_))
        ));
        // A duplicate still reports already-exists, not full.
        assert!(matches!(
            reg.create_label("label-0", "red"),
            Err(AgentsError::WorkspaceLabelAlreadyExists(_))
        ));
        // Delete frees a slot again.
        reg.delete_label("label-0").unwrap();
        reg.create_label("one-more", "red").unwrap();
    }
}
