//! Skills controller + transaction (issue #5).
//!
//! Single-writer owner for skill convergence: every operation runs
//! recovery first, then the frozen plan, inside a filesystem
//! transaction that snapshots managed skill directories before applying
//! and rolls back byte-for-byte on failure. Selection persists in
//! `config.json` at `agents.skills.selection` and is only written when
//! the converged status has no remaining operations.
//!
//! Transaction layout: `$HOME/skills-transaction/` with
//! `transaction.json` (`{owner, phase, roots, entries}`) and
//! `backup/<root-index>/<skill>/…` copies. Phases: `capturing`
//! (snapshot in progress; a crash here changed nothing, recovery just
//! discards) then `converging` (applying; a crash here rolls back from
//! the snapshot). Roots are recorded as explicit paths, so backup
//! indices never depend on install-root ordering across versions.

use crate::commit_gate::{claim_guard, CommitGuard};
use crate::config::DaemonConfig;
use crate::config_store::DaemonConfigStore;
use crate::skills::{
    auto_update_installed_skills, coerce_skill_selection, create_private_dest, get_skills_status,
    install_skills, list_managed_skill_names, resolve_skill_targets, scan_skill_tree,
    uninstall_skills, SkillSelection, SkillTargets, SkillsStatus, SKILL_TREE_CAPS,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

const TRANSACTION_DIR: &str = "skills-transaction";
const TRANSACTION_OWNER: &str = "agents-skills-transaction";
const LEGACY_TRANSACTION_OWNER: &str = "paseo-skills-transaction";
const MAX_ATTEMPTS: usize = 3;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillsSnapshot {
    pub state: String,
    pub operations: Vec<Value>,
    pub available: Vec<String>,
    pub installed: Vec<String>,
    pub selection: SkillSelection,
    pub requires_confirmation: bool,
}

fn snapshot(
    status: &SkillsStatus,
    selection: &SkillSelection,
    requires_confirmation: bool,
) -> SkillsSnapshot {
    SkillsSnapshot {
        state: match status.state {
            crate::skills::SkillsState::NotInstalled => "not-installed",
            crate::skills::SkillsState::UpToDate => "up-to-date",
            crate::skills::SkillsState::Drift => "drift",
        }
        .to_string(),
        operations: status
            .ops
            .iter()
            .map(|op| {
                let kind = match op {
                    crate::skills::SkillOp::Add { .. } => "add",
                    crate::skills::SkillOp::Update { .. } => "update",
                    crate::skills::SkillOp::Delete { .. } => "delete",
                };
                serde_json::json!({ "type": kind, "name": op.name() })
            })
            .collect(),
        available: status.available.clone(),
        installed: status.installed.clone(),
        selection: selection.clone(),
        requires_confirmation,
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct TransactionManifest {
    owner: String,
    phase: String,
    roots: Vec<String>,
    /// `[root_index, skill_name]` pairs that existed at capture time.
    entries: Vec<(usize, String)>,
    /// Every managed name scanned, so rollback also removes dirs the
    /// transaction created.
    managed: Vec<String>,
    /// Pending selection for `save_selection`, recorded before
    /// the config store so recovery can redo it (see
    /// `storing-selection` phase). Absent in older manifests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    selection: Option<SkillSelection>,
}

fn io(context: &str, e: std::io::Error) -> crate::AgentsError {
    crate::AgentsError::Io(std::io::Error::new(e.kind(), format!("{context}: {e}")))
}

/// Copy one skill tree (transaction backup capture and
/// rollback restore). The whole tree is scanned against
/// [`SKILL_TREE_CAPS`] before the destination is created, so
/// an over-cap tree — sparse multi-GB file, extreme depth,
/// entry flood — fails closed with nothing copied instead of
/// filling the backup first. Each file copy is then bounded
/// to its scanned length: a file that grows between scan and
/// copy errors instead of exceeding the budget.
fn copy_dir(src: &Path, dst: &Path) -> crate::Result<()> {
    use std::io::Read;
    let mut entries = scan_skill_tree(src, SKILL_TREE_CAPS)?;
    // Parents before children, deterministic order.
    entries.sort_by(|a, b| (a.depth, &a.rel).cmp(&(b.depth, &b.rel)));
    std::fs::create_dir_all(dst).map_err(|e| io("create backup dir", e))?;
    for entry in &entries {
        let from = src.join(&entry.rel);
        let to = dst.join(&entry.rel);
        if entry.is_dir {
            std::fs::create_dir_all(&to).map_err(|e| io("create backup dir", e))?;
            continue;
        }
        if let Some(parent) = to.parent() {
            std::fs::create_dir_all(parent).map_err(|e| io("create backup dir", e))?;
        }
        let mut source = crate::open_regular_file(&from).map_err(|e| io("copy skill file", e))?;
        let permissions = source
            .metadata()
            .map_err(|e| io("copy skill file", e))?
            .permissions();
        // Owner-only during the copy (0600 Unix, tightening a
        // pre-existing loose dest); source mode applied below
        // once the bytes are complete.
        let mut dest = create_private_dest(&to).map_err(|e| io("copy skill file", e))?;
        // One byte past the scanned length detects growth.
        let copied = std::io::copy(&mut source.by_ref().take(entry.len + 1), &mut dest)
            .map_err(|e| io("copy skill file", e))?;
        if copied != entry.len {
            let _ = std::fs::remove_file(&to);
            return Err(crate::AgentsError::Other(format!(
                "skill file {} changed size during backup copy",
                from.display()
            )));
        }
        dest.set_permissions(permissions)
            .map_err(|e| io("copy skill file", e))?;
    }
    // Symlinks/special files were counted by the scan but are
    // not copied or followed: managed skills are plain files,
    // and following links could escape the skill directory.
    Ok(())
}

struct Transaction {
    dir: PathBuf,
    manifest: TransactionManifest,
}

impl Transaction {
    fn roots(targets: &SkillTargets) -> Vec<String> {
        let mut roots = targets.install_dirs.clone();
        roots.push(targets.codex_dir.clone());
        roots
    }

    fn begin(
        home: &Path,
        targets: &SkillTargets,
        selection: Option<SkillSelection>,
    ) -> crate::Result<Transaction> {
        let dir = home.join(TRANSACTION_DIR);
        if dir.exists() {
            // A previous transaction never finished: recover it first.
            Self::recover(home, &|_| Ok(()))?;
            if dir.exists() {
                // Foreign or corrupt transaction dir: merging
                // into its stale backup (or deleting it on
                // commit) could destroy data this controller
                // does not own. Refuse and name the path.
                return Err(crate::AgentsError::Other(format!(
                    "skills transaction directory {} is foreign or corrupt;                      refusing to overwrite it",
                    dir.display()
                )));
            }
        }
        let roots = Self::roots(targets);
        let managed = list_managed_skill_names(&targets.source_dir);
        let mut manifest = TransactionManifest {
            owner: TRANSACTION_OWNER.to_string(),
            phase: "capturing".to_string(),
            roots: roots.clone(),
            entries: Vec::new(),
            managed: managed.clone(),
            selection: selection.clone(),
        };
        agents_fs::ensure_private_dir(&dir).map_err(|e| io("create transaction", e))?;
        agents_fs::ensure_private_dir(&dir.join("backup"))
            .map_err(|e| io("create transaction", e))?;
        let txn = Transaction {
            dir,
            manifest: TransactionManifest {
                owner: manifest.owner.clone(),
                phase: manifest.phase.clone(),
                roots: roots.clone(),
                entries: Vec::new(),
                managed: managed.clone(),
                selection,
            },
        };
        txn.write_manifest()?;
        for (index, root) in roots.iter().enumerate() {
            for name in &managed {
                let skill_dir = Path::new(root).join(name);
                if skill_dir.is_dir() && !skill_dir.is_symlink() {
                    copy_dir(
                        &skill_dir,
                        &txn.dir.join("backup").join(index.to_string()).join(name),
                    )?;
                    manifest.entries.push((index, name.clone()));
                }
            }
        }
        manifest.phase = "converging".to_string();
        let txn = Transaction {
            dir: txn.dir,
            manifest,
        };
        txn.write_manifest()?;
        Ok(txn)
    }

    fn write_manifest(&self) -> crate::Result<()> {
        // Atomic: a torn manifest reads as foreign/corrupt in
        // recovery, which would strand the transaction dir and
        // its stale backup for the next begin to trip over.
        // Propagate a serialize failure instead of writing
        // an empty manifest as success: recovery reads an
        // empty/corrupt manifest as foreign and strands the
        // transaction dir (see above).
        let text = serde_json::to_string_pretty(&self.manifest)?;
        agents_fs::atomic_file::write_file_atomic_private(
            &self.dir.join("transaction.json"),
            text.as_bytes(),
        )
        .map_err(|e| io("write transaction manifest", e))
    }

    fn commit(mut self) -> crate::Result<()> {
        // Mark committed before deleting: a crash mid-delete
        // must not make recovery roll back a converged install
        // from the partial backup.
        self.manifest.phase = "committed".to_string();
        self.write_manifest()?;
        agents_fs::atomic_file::remove_dir_all_durable(&self.dir)
            .map_err(|e| io("remove transaction", e))
    }

    /// Record that convergence finished and the selection
    /// store is about to happen. Crash after this marker:
    /// recovery redoes the store instead of rolling back, so
    /// config and installed skills cannot diverge.
    fn mark_storing_selection(&mut self) -> crate::Result<()> {
        self.manifest.phase = "storing-selection".to_string();
        self.write_manifest()
    }

    fn rollback(mut self) -> crate::Result<()> {
        Self::restore(&self.dir, &self.manifest)?;
        // Marker before delete: crash mid-delete must not
        // re-restore from a partial backup.
        self.manifest.phase = "rolled-back".to_string();
        self.write_manifest()?;
        agents_fs::atomic_file::remove_dir_all_durable(&self.dir)
            .map_err(|e| io("remove transaction", e))
    }

    fn restore(dir: &Path, manifest: &TransactionManifest) -> crate::Result<()> {
        // Preflight: every captured backup must still exist
        // before anything installed is removed, or a partial
        // backup would silently lose skills.
        for (index, name) in &manifest.entries {
            let backup = dir.join("backup").join(index.to_string()).join(name);
            if !backup.is_dir() {
                return Err(crate::AgentsError::Other(format!(
                    "skills transaction backup for {name} is missing; refusing rollback"
                )));
            }
        }
        let captured: std::collections::HashSet<(usize, &str)> = manifest
            .entries
            .iter()
            .map(|(index, name)| (*index, name.as_str()))
            .collect();
        for (index, root) in manifest.roots.iter().enumerate() {
            for name in &manifest.managed {
                let skill_dir = Path::new(root).join(name);
                let is_captured = captured.contains(&(index, name.as_str()));
                match std::fs::symlink_metadata(&skill_dir) {
                    Ok(info) if info.is_dir() => {
                        // Captured original or a directory the
                        // transaction created: remove either way,
                        // then restore the backup if there is one.
                        agents_fs::atomic_file::remove_dir_all_durable(&skill_dir)
                            .map_err(|e| io("rollback remove skill", e))?;
                    }
                    Ok(_) if is_captured => {
                        // A captured directory was replaced by a
                        // link/file mid-transaction: remove the
                        // replacement so the backup can land.
                        agents_fs::atomic_file::remove_file_durable(&skill_dir)
                            .map_err(|e| io("rollback remove skill file", e))?;
                    }
                    // An uncaptured link or non-directory was
                    // never captured and sync refuses to write
                    // through it, so it predates the transaction:
                    // rollback must not delete what it never owned
                    // (deleting it would defeat the sync refusal
                    // that triggered this rollback). Missing (or
                    // an unstatable parent) needs nothing either.
                    Ok(_) => {}
                    Err(e)
                        if is_captured
                            && !matches!(
                                e.kind(),
                                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                            ) =>
                    {
                        return Err(io("rollback stat skill", e));
                    }
                    Err(_) => {}
                }
                if is_captured {
                    let backup = dir.join("backup").join(index.to_string()).join(name);
                    if backup.is_dir() {
                        copy_dir(&backup, &skill_dir)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Recover an interrupted transaction, if any. Foreign
    /// directories (wrong owner) are left untouched;
    /// `store_selection` redoes a pending selection store.
    pub fn recover(
        home: &Path,
        store_selection: &dyn Fn(&SkillSelection) -> crate::Result<()>,
    ) -> crate::Result<bool> {
        let dir = home.join(TRANSACTION_DIR);
        if !dir.exists() {
            return Ok(false);
        }
        let manifest_path = dir.join("transaction.json");
        let text = match crate::read_to_string_capped(&manifest_path, crate::MAX_STATE_FILE_BYTES) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Orphan from a crash between creating the dir
                // and writing the manifest: discard only our
                // own shape (empty backup/ and/or atomic temp),
                // anything else is foreign.
                if Self::is_orphan_shape(&dir) {
                    agents_fs::atomic_file::remove_dir_all_durable(&dir)
                        .map_err(|e| io("remove orphan transaction", e))?;
                    return Ok(true);
                }
                return Ok(false);
            }
            Err(e) => return Err(e.into()),
        };
        let mut manifest: TransactionManifest = serde_json::from_str(&text).map_err(|e| {
            crate::AgentsError::Other(format!(
                "skills transaction manifest is corrupt ({e}); refusing recovery"
            ))
        })?;
        if manifest.owner != TRANSACTION_OWNER && manifest.owner != LEGACY_TRANSACTION_OWNER {
            return Ok(false);
        }
        match manifest.phase.as_str() {
            // Nothing applied / already converged / already
            // rolled back: discard only.
            "capturing" | "committed" | "rolled-back" => {}
            "converging" => {
                Self::restore(&dir, &manifest)?;
                manifest.phase = "rolled-back".to_string();
                let txn = Transaction {
                    dir: dir.clone(),
                    manifest,
                };
                txn.write_manifest()?;
            }
            "storing-selection" => {
                let Some(selection) = manifest.selection.clone() else {
                    return Err(crate::AgentsError::Other(
                        "skills transaction in storing-selection without a selection; refusing recovery"
                            .to_string(),
                    ));
                };
                store_selection(&selection)?;
                manifest.phase = "committed".to_string();
                let txn = Transaction {
                    dir: dir.clone(),
                    manifest,
                };
                txn.write_manifest()?;
            }
            other => {
                return Err(crate::AgentsError::Other(format!(
                    "skills transaction phase {other:?} is unknown; refusing recovery"
                )));
            }
        }
        agents_fs::atomic_file::remove_dir_all_durable(&dir)
            .map_err(|e| io("remove recovered transaction", e))?;
        Ok(true)
    }

    fn is_orphan_shape(dir: &Path) -> bool {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name == "backup" {
                let empty = std::fs::read_dir(entry.path())
                    .map(|mut it| it.next().is_none())
                    .unwrap_or(false);
                if !empty {
                    return false;
                }
            } else if !(name.starts_with(".transaction.json.") && name.ends_with(".tmp")) {
                return false;
            }
        }
        true
    }
}

/// Single-writer skills owner. Mutations serialize on one
/// in-process lock plus a cross-process flock on
/// `$HOME/skills.lock` (daemon and CLI each construct their own
/// controller; without the flock their transactions share one
/// `skills-transaction/` dir and can roll back each other's
/// convergence) and recover interrupted transactions before
/// operating. `status()` is the exception: it takes the
/// locks only when they are free (recovering then, as
/// before) and otherwise serves the last committed snapshot
/// published by the latest completed operation, so a pure
/// read never queues behind a convergence.
pub struct SkillsController {
    home: PathBuf,
    targets: SkillTargets,
    /// Config writes go through the store's sparse patch, so
    /// persisting a selection writes only
    /// `agents.skills.selection` — never a typed whole-file
    /// save that materializes defaults into `config.json`.
    config_store: DaemonConfigStore,
    lock: Mutex<()>,
    /// Last committed snapshot, published under `lock` after
    /// every completed operation (status full path and each
    /// successful mutation). Read lock-free by `status()`
    /// under contention.
    published: RwLock<Option<Arc<SkillsSnapshot>>>,
}

impl SkillsController {
    /// `user_home` is where install roots live (`~/.agents/skills` …);
    /// `home` is the core home holding `config.json` and the
    /// transaction directory. `source_dir` is the bundled skills source.
    pub fn new(home: PathBuf, user_home: &Path, source_dir: &Path) -> Self {
        SkillsController {
            targets: resolve_skill_targets(user_home, source_dir),
            config_store: DaemonConfigStore::new(&home),
            home,
            lock: Mutex::new(()),
            published: RwLock::new(None),
        }
    }

    /// Cross-process exclusion for every operation that can
    /// recover/apply/roll back a transaction. Bounded wait:
    /// convergence copies skill dirs, so allow a slow holder
    /// to finish instead of failing the contender outright.
    fn file_lock(&self) -> crate::Result<agents_fs::file_lock::FileLock> {
        crate::config::ensure_core_home(&self.home).map_err(|e| io("create core home", e))?;
        Ok(agents_fs::file_lock::FileLock::acquire(
            &self.home.join("skills.lock"),
            std::time::Duration::from_secs(60),
        )?)
    }

    /// Non-blocking [`Self::file_lock`]: `Ok(None)` when
    /// another holder (in this or another process) owns the
    /// flock.
    fn try_file_lock(&self) -> crate::Result<Option<agents_fs::file_lock::FileLock>> {
        crate::config::ensure_core_home(&self.home).map_err(|e| io("create core home", e))?;
        Ok(agents_fs::file_lock::FileLock::try_acquire(
            &self.home.join("skills.lock"),
        )?)
    }

    fn load_config(&self) -> crate::Result<DaemonConfig> {
        let path = self.home.join("config.json");
        match crate::read_to_string_capped(&path, crate::MAX_STATE_FILE_BYTES) {
            Ok(text) => Ok(serde_json::from_str(&text)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(DaemonConfig::default()),
            Err(e) => Err(e.into()),
        }
    }

    fn patch_config(&self, patch: Value) -> crate::Result<()> {
        crate::config::ensure_core_home(&self.home).map_err(|e| io("create core home", e))?;
        self.config_store.apply_patch(&patch)?;
        Ok(())
    }

    pub fn selection(&self) -> crate::Result<SkillSelection> {
        let config = self.load_config()?;
        Ok(config
            .agents
            .skills
            .as_ref()
            .and_then(|s| s.selection.as_ref())
            .map(coerce_skill_selection)
            .unwrap_or_default())
    }

    fn recover_txn(&self) -> crate::Result<()> {
        Transaction::recover(&self.home, &|selection| self.store_selection(selection))?;
        Ok(())
    }

    fn store_selection(&self, selection: &SkillSelection) -> crate::Result<()> {
        self.patch_config(serde_json::json!({
            "agents": { "skills": { "selection": serde_json::to_value(selection)? } }
        }))
    }

    /// Publish `snap` as the last committed snapshot and
    /// return it. Callers hold `lock` (and the flock), so
    /// publication order matches commit order.
    fn publish(&self, snap: SkillsSnapshot) -> SkillsSnapshot {
        *self.published.write().unwrap() = Some(Arc::new(snap.clone()));
        snap
    }

    /// Compute the snapshot for the current on-disk state
    /// and publish it. Caller holds `lock` + flock and has
    /// already run recovery.
    fn publish_current_locked(&self) -> crate::Result<SkillsSnapshot> {
        let selection = self.selection()?;
        let status = get_skills_status(&self.targets, &selection)?;
        Ok(self.publish(snapshot(&status, &selection, false)))
    }

    /// Current skills status. When no operation is in
    /// flight this recovers any interrupted transaction and
    /// reads fresh state, exactly as before. Under
    /// contention — an in-process mutation holding `lock`,
    /// or another process holding `skills.lock` — it serves
    /// the last committed snapshot instead of queueing
    /// behind the flock: recovery belongs to the lock
    /// holder and to the next mutation, and the published
    /// snapshot is by construction the state the last
    /// completed operation committed (read-your-writes: a
    /// mutation publishes before it returns). A cold
    /// process with nothing published yet computes a
    /// bounded read-only status without recovery.
    pub fn status(&self) -> crate::Result<SkillsSnapshot> {
        if let Ok(_guard) = self.lock.try_lock() {
            if let Some(_file_lock) = self.try_file_lock()? {
                self.recover_txn()?;
                return self.publish_current_locked();
            }
        }
        if let Some(snap) = self.published.read().unwrap().clone() {
            return Ok((*snap).clone());
        }
        let selection = self.selection()?;
        let status = get_skills_status(&self.targets, &selection)?;
        Ok(snapshot(&status, &selection, false))
    }

    /// Converge to `selection`. Removals need `confirm`; without it the
    /// frozen plan is returned with `requires_confirmation` and nothing
    /// changes. Selection persists only after a clean convergence.
    /// Unguarded local/CLI path; daemon RPCs use
    /// [`Self::save_selection_gated`].
    pub fn save_selection(
        &self,
        selection: SkillSelection,
        confirm: bool,
    ) -> crate::Result<SkillsSnapshot> {
        self.save_selection_gated(selection, confirm, None)
    }

    /// [`Self::save_selection`] with a commit guard claimed
    /// after the in-process lock, the `skills.lock` flock
    /// (60s wait), transaction recovery, and the frozen plan,
    /// immediately before `Transaction::begin` (see
    /// [`CommitGuard`]): a session evicted or attenuated, or a
    /// handler aborted, while this convergence queued on a
    /// blocking thread commits nothing instead of installing/
    /// removing skills and persisting the selection under
    /// revoked `daemon.manage` authority. The
    /// requires-confirmation plan writes nothing, so it needs
    /// no claim; once claimed, the transaction (including a
    /// rollback-and-retry attempt) runs as the caller's
    /// detached unit to completion.
    pub fn save_selection_gated(
        &self,
        selection: SkillSelection,
        confirm: bool,
        guard: Option<CommitGuard>,
    ) -> crate::Result<SkillsSnapshot> {
        let _guard = self.lock.lock().unwrap();
        let _file_lock = self.file_lock()?;
        self.save_selection_locked(selection, confirm, guard.as_ref())
    }

    fn save_selection_locked(
        &self,
        selection: SkillSelection,
        confirm: bool,
        guard: Option<&CommitGuard>,
    ) -> crate::Result<SkillsSnapshot> {
        self.recover_txn()?;
        // Normalize (sort/dedup) so the manifest pending
        // selection, the stored config, and selection() reads
        // all agree byte-for-byte.
        let selection = coerce_skill_selection(&serde_json::to_value(&selection)?);
        let plan = get_skills_status(&self.targets, &selection)?;
        if plan.ops.iter().any(|op| op.is_delete()) && !confirm {
            return Ok(snapshot(&plan, &selection, true));
        }
        // Commit point: claim gate + epoch inside the flock,
        // after recovery, before the transaction captures or
        // applies anything (and before the selection store
        // that follows a clean convergence).
        claim_guard(guard)?;
        let mut last_error = None;
        for _ in 0..MAX_ATTEMPTS {
            let mut txn = Transaction::begin(&self.home, &self.targets, Some(selection.clone()))?;
            match install_skills(&self.targets, &selection, Some(plan.clone())) {
                Ok(status) if status.ops.is_empty() => {
                    txn.mark_storing_selection()?;
                    // Store may have landed before an error
                    // (parent fsync): never roll back; recovery
                    // redoes the store from storing-selection.
                    self.store_selection(&selection)?;
                    txn.commit()?;
                    return Ok(self.publish(snapshot(&status, &selection, false)));
                }
                Ok(status) => {
                    // Another writer intervened; roll back and retry
                    // with a fresh plan.
                    txn.rollback()?;
                    last_error = Some(format!(
                        "skills did not converge: {} operations remain",
                        status.ops.len()
                    ));
                }
                Err(e) => {
                    txn.rollback()?;
                    return Err(e);
                }
            }
        }
        Err(crate::AgentsError::Other(
            last_error.unwrap_or_else(|| "skills did not converge".to_string()),
        ))
    }

    /// Apply the stored selection (adds/updates/deletes).
    /// Unguarded local/CLI path; daemon RPCs use
    /// [`Self::reconcile_gated`].
    pub fn reconcile(&self, confirm: bool) -> crate::Result<SkillsSnapshot> {
        self.reconcile_gated(confirm, None)
    }

    /// [`Self::reconcile`] with a commit guard: the stored
    /// selection is read under the locks after recovery, then
    /// the guard claims inside `save_selection_locked` after
    /// its recovery/plan and before `Transaction::begin`, so
    /// eviction/abort during the flock wait converges nothing.
    pub fn reconcile_gated(
        &self,
        confirm: bool,
        guard: Option<CommitGuard>,
    ) -> crate::Result<SkillsSnapshot> {
        // Read the stored selection under the same locks that
        // apply it: reading first could converge to a selection
        // another process just replaced.
        let _guard = self.lock.lock().unwrap();
        let _file_lock = self.file_lock()?;
        self.recover_txn()?;
        let selection = self.selection()?;
        self.save_selection_locked(selection, confirm, guard.as_ref())
    }

    /// Startup convergence: adds/updates only, never deletes.
    /// Local daemon-startup path with no issuing session, so
    /// no commit guard (the `None` path).
    pub fn auto_update(&self) -> crate::Result<SkillsSnapshot> {
        let _guard = self.lock.lock().unwrap();
        let _file_lock = self.file_lock()?;
        self.recover_txn()?;
        let selection = self.selection()?;
        let txn = Transaction::begin(&self.home, &self.targets, None)?;
        match auto_update_installed_skills(&self.targets, &selection) {
            Ok(status) => {
                txn.commit()?;
                Ok(self.publish(snapshot(&status, &selection, false)))
            }
            Err(e) => {
                txn.rollback()?;
                Err(e)
            }
        }
    }

    /// Remove every managed skill; the stored selection is retained.
    /// Unguarded local/CLI path; daemon RPCs use
    /// [`Self::uninstall_gated`].
    pub fn uninstall(&self) -> crate::Result<SkillsSnapshot> {
        self.uninstall_gated(None)
    }

    /// [`Self::uninstall`] with a commit guard claimed after
    /// the locks and transaction recovery, immediately before
    /// `Transaction::begin`: eviction/abort during the flock
    /// wait removes nothing.
    pub fn uninstall_gated(&self, guard: Option<CommitGuard>) -> crate::Result<SkillsSnapshot> {
        let _guard = self.lock.lock().unwrap();
        let _file_lock = self.file_lock()?;
        self.recover_txn()?;
        let selection = self.selection()?;
        claim_guard(guard.as_ref())?;
        let txn = Transaction::begin(&self.home, &self.targets, None)?;
        match uninstall_skills(&self.targets, &selection) {
            Ok(status) => {
                txn.commit()?;
                Ok(self.publish(snapshot(&status, &selection, false)))
            }
            Err(e) => {
                txn.rollback()?;
                Err(e)
            }
        }
    }

    /// Import a legacy top-level `skills.selection` into
    /// `agents.skills.selection`. Returns whether anything was imported.
    /// Unguarded local/CLI path; daemon RPCs use
    /// [`Self::import_legacy_selection_gated`].
    pub fn import_legacy_selection(&self) -> crate::Result<bool> {
        self.import_legacy_selection_gated(None)
    }

    /// [`Self::import_legacy_selection`] with a commit guard
    /// claimed after the locks, transaction recovery, and the
    /// raw config read, immediately before `patch_config`:
    /// eviction/abort during the flock wait patches nothing.
    /// No legacy selection writes nothing, so it needs no claim.
    pub fn import_legacy_selection_gated(&self, guard: Option<CommitGuard>) -> crate::Result<bool> {
        let _guard = self.lock.lock().unwrap();
        let _file_lock = self.file_lock()?;
        self.recover_txn()?;
        let raw = self.config_store.read_raw()?;
        let Some(selection_value) = raw
            .get("skills")
            .and_then(|legacy| legacy.get("selection"))
            .cloned()
        else {
            // Nothing imported; the state verified under the
            // locks is still the committed one — publish it
            // so a later contended status() has a baseline.
            self.publish_current_locked()?;
            return Ok(false);
        };
        let selection = coerce_skill_selection(&selection_value);
        let has_selection = raw
            .get("agents")
            .and_then(|agents| agents.get("skills"))
            .and_then(|skills| skills.get("selection"))
            .is_some();
        // One sparse patch: drop the legacy section and, only
        // when no current selection exists, seed it. Nothing
        // else in the file is rewritten or defaulted.
        let mut patch = serde_json::json!({ "skills": null });
        if !has_selection {
            patch["agents"] = serde_json::json!({
                "skills": { "selection": serde_json::to_value(&selection)? }
            });
        }
        // Commit point: claim gate + epoch inside the flock,
        // after recovery, before the config patch lands.
        claim_guard(guard.as_ref())?;
        self.patch_config(patch)?;
        // The selection changed: publish the new committed
        // snapshot before returning (read-your-writes for a
        // contended status()).
        self.publish_current_locked()?;
        Ok(true)
    }

    /// [`Self::import_legacy_selection`] on the blocking
    /// pool: the `skills.lock` flock wait (up to 60s),
    /// transaction recovery, and the config patch must not
    /// pin an async worker. Serialization, output, and
    /// error strings are unchanged — only the waiting
    /// thread moves.
    pub async fn import_legacy_selection_async(self: &Arc<Self>) -> crate::Result<bool> {
        let controller = Arc::clone(self);
        tokio::task::spawn_blocking(move || controller.import_legacy_selection())
            .await
            .map_err(|e| crate::AgentsError::Other(format!("skills blocking task: {e}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (
        tempfile::TempDir,
        tempfile::TempDir,
        tempfile::TempDir,
        SkillsController,
    ) {
        let home = tempfile::tempdir().unwrap();
        let user = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        for name in ["alpha", "beta"] {
            let dir = source.path().join(name);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("SKILL.md"), format!("# {name}\n")).unwrap();
        }
        let controller =
            SkillsController::new(home.path().to_path_buf(), user.path(), source.path());
        (home, user, source, controller)
    }

    #[test]
    fn save_selection_installs_and_persists() {
        let (_h, user, _s, controller) = fixture();
        let snap = controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        assert_eq!(snap.state, "up-to-date");
        assert_eq!(snap.installed, vec!["alpha", "beta"]);
        assert!(user.path().join(".agents/skills/alpha/SKILL.md").exists());
        assert!(user.path().join(".claude/skills/beta/SKILL.md").exists());
        assert_eq!(controller.selection().unwrap(), SkillSelection::All);
    }

    #[test]
    fn concurrent_controllers_serialize_on_file_lock() {
        // Daemon + CLI controllers on one home converge
        // concurrently: the flock serializes their transactions
        // so neither rolls back the other or strands the shared
        // transaction dir, and installed state matches the
        // stored selection afterwards.
        let (home, user, source, controller_a) = fixture();
        let controller_b =
            SkillsController::new(home.path().to_path_buf(), user.path(), source.path());
        std::thread::scope(|scope| {
            let a = scope.spawn(|| controller_a.save_selection(SkillSelection::All, true));
            let b = scope.spawn(|| {
                controller_b.save_selection(
                    SkillSelection::Custom {
                        skills: vec!["alpha".into()],
                    },
                    true,
                )
            });
            a.join().unwrap().unwrap();
            b.join().unwrap().unwrap();
        });
        assert!(!home.path().join(TRANSACTION_DIR).exists());
        let selection = controller_a.selection().unwrap();
        let status = controller_a.status().unwrap();
        assert_eq!(status.state, "up-to-date");
        match selection {
            SkillSelection::All => assert_eq!(status.installed, vec!["alpha", "beta"]),
            SkillSelection::Custom { skills } => {
                assert_eq!(skills, vec!["alpha"]);
                assert_eq!(status.installed, vec!["alpha"]);
            }
        }
    }

    #[test]
    fn save_selection_writes_only_selection_no_defaults_leak() {
        let (home, _u, _s, controller) = fixture();
        controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        let stored: Value = serde_json::from_str(
            &std::fs::read_to_string(home.path().join("config.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            stored,
            serde_json::json!({"agents": {"skills": {"selection": {"mode": "all"}}}}),
            "sparse patch only: no version/daemon/pluginsEnabled defaults"
        );
    }

    #[test]
    fn removal_requires_confirmation_then_uninstalls_but_keeps_selection() {
        let (_h, _u, _s, controller) = fixture();
        controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        let custom = SkillSelection::Custom {
            skills: vec!["alpha".into()],
        };
        let plan = controller.save_selection(custom.clone(), false).unwrap();
        assert!(plan.requires_confirmation);
        assert_eq!(plan.installed, vec!["alpha", "beta"], "nothing changed");
        let done = controller.save_selection(custom, true).unwrap();
        assert_eq!(done.installed, vec!["alpha"]);
        // Empty custom selection uninstalls everything, preference kept.
        let empty = SkillSelection::Custom { skills: vec![] };
        let done = controller.save_selection(empty.clone(), true).unwrap();
        assert!(done.installed.is_empty());
        assert_eq!(controller.selection().unwrap(), empty);
    }

    #[test]
    fn uninstall_retains_selection() {
        let (_h, _u, _s, controller) = fixture();
        let custom = SkillSelection::Custom {
            skills: vec!["alpha".into()],
        };
        controller.save_selection(custom.clone(), false).unwrap();
        let snap = controller.uninstall().unwrap();
        assert!(snap.installed.is_empty());
        assert_eq!(controller.selection().unwrap(), custom);
    }

    #[test]
    fn crash_recovery_rolls_back_converging_transaction() {
        let (home, user, _s, controller) = fixture();
        controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        // Simulate a crash mid-convergence: begin a transaction, then
        // corrupt an installed file and delete another, without commit.
        let targets = resolve_skill_targets(user.path(), _s.path());
        let txn = Transaction::begin(home.path(), &targets, None).unwrap();
        std::fs::write(user.path().join(".agents/skills/alpha/SKILL.md"), "corrupt").unwrap();
        std::fs::remove_dir_all(user.path().join(".claude/skills/beta")).unwrap();
        std::mem::forget(txn);
        let snap = controller.status().unwrap();
        assert_eq!(snap.state, "up-to-date");
        assert_eq!(
            std::fs::read_to_string(user.path().join(".agents/skills/alpha/SKILL.md")).unwrap(),
            "# alpha\n"
        );
        assert!(user.path().join(".claude/skills/beta/SKILL.md").exists());
        assert!(!home.path().join(TRANSACTION_DIR).exists());
    }

    #[test]
    fn foreign_transaction_dir_is_left_alone() {
        let (home, _u, _s, controller) = fixture();
        let dir = home.path().join(TRANSACTION_DIR);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("transaction.json"),
            r#"{"owner":"someone-else","phase":"converging","roots":[],"entries":[],"managed":[]}"#,
        )
        .unwrap();
        controller.status().unwrap();
        assert!(dir.exists());
        // A converging operation refuses instead of merging
        // into (or deleting) the foreign transaction.
        let err = controller
            .save_selection(SkillSelection::All, true)
            .unwrap_err();
        assert!(err.to_string().contains("foreign or corrupt"), "{err}");
        assert!(dir.join("transaction.json").exists());
    }

    #[test]
    fn committed_transaction_recovery_discards_without_rollback() {
        // Crash mid-commit-delete: manifest says committed, so
        // recovery discards the partial backup instead of
        // rolling back the converged install.
        let (home, user, _s, controller) = fixture();
        controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        let dir = home.path().join(TRANSACTION_DIR);
        std::fs::create_dir_all(dir.join("backup")).unwrap();
        std::fs::write(
            dir.join("transaction.json"),
            serde_json::json!({
                "owner": TRANSACTION_OWNER,
                "phase": "committed",
                "roots": [user.path().join(".agents/skills").to_string_lossy()],
                "entries": [],
                "managed": ["alpha", "beta"],
            })
            .to_string(),
        )
        .unwrap();
        let status = controller.status().unwrap();
        assert_eq!(status.installed, vec!["alpha", "beta"]);
        assert!(!dir.exists());
    }

    #[test]
    fn storing_selection_recovery_redoes_store_without_rollback() {
        let (home, _user, _s, controller) = fixture();
        controller
            .save_selection(
                SkillSelection::Custom {
                    skills: vec!["alpha".into()],
                },
                true,
            )
            .unwrap();
        std::fs::write(
            home.path().join("config.json"),
            r#"{"agents":{"skills":{"selection":{"mode":"all"}}}}"#,
        )
        .unwrap();
        let dir = home.path().join(TRANSACTION_DIR);
        std::fs::create_dir_all(dir.join("backup")).unwrap();
        std::fs::write(
            dir.join("transaction.json"),
            serde_json::json!({
                "owner": TRANSACTION_OWNER, "phase": "storing-selection",
                "roots": [], "entries": [], "managed": ["alpha","beta"],
                "selection": {"mode":"custom","skills":["alpha"]},
            })
            .to_string(),
        )
        .unwrap();
        let status = controller.status().unwrap();
        assert_eq!(status.installed, vec!["alpha"]);
        assert_eq!(
            controller.selection().unwrap(),
            SkillSelection::Custom {
                skills: vec!["alpha".into()]
            }
        );
        assert!(!dir.exists());
    }

    #[test]
    fn rollback_refuses_when_backup_missing() {
        let (home, user, _s, controller) = fixture();
        controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        let dir = home.path().join(TRANSACTION_DIR);
        std::fs::create_dir_all(dir.join("backup")).unwrap();
        std::fs::write(
            dir.join("transaction.json"),
            serde_json::json!({
                "owner": TRANSACTION_OWNER, "phase": "converging",
                "roots": [user.path().join(".agents/skills").to_string_lossy()],
                "entries": [[0,"alpha"]], "managed": ["alpha","beta"],
            })
            .to_string(),
        )
        .unwrap();
        assert!(controller.status().is_err());
        assert!(user.path().join(".agents/skills/alpha/SKILL.md").exists());
        assert!(dir.exists(), "kept for operator repair");
    }

    #[cfg(unix)]
    #[test]
    fn refused_sync_rollback_preserves_uncaptured_link_and_file() {
        // Sync refuses a symlinked / non-directory skill dir;
        // the rollback that refusal triggers must not then
        // delete the link/file it never captured, while still
        // removing directories the transaction did create in
        // the other roots.
        let (home, user, _s, controller) = fixture();
        let victim = user.path().join("victim");
        std::fs::create_dir_all(&victim).unwrap();
        std::fs::write(victim.join("keep.md"), "keep").unwrap();
        let root = user.path().join(".agents/skills");
        std::fs::create_dir_all(&root).unwrap();
        std::os::unix::fs::symlink(&victim, root.join("alpha")).unwrap();
        std::fs::write(root.join("beta"), "mine").unwrap();
        let err = controller
            .save_selection(SkillSelection::All, false)
            .unwrap_err();
        assert!(err.to_string().contains("symbolic link"), "{err}");
        assert!(root.join("alpha").is_symlink(), "uncaptured link kept");
        assert_eq!(
            std::fs::read_to_string(victim.join("keep.md")).unwrap(),
            "keep"
        );
        assert!(
            !victim.join("SKILL.md").exists(),
            "nothing synced into target"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("beta")).unwrap(),
            "mine",
            "uncaptured non-directory kept"
        );
        for other in [".claude/skills", ".gemini/config/skills"] {
            assert!(
                !user.path().join(other).join("alpha").exists()
                    && !user.path().join(other).join("beta").exists(),
                "transaction-created dirs in {other} rolled back"
            );
        }
        assert!(!home.path().join(TRANSACTION_DIR).exists());
    }

    #[cfg(unix)]
    #[test]
    fn rollback_removes_link_replacing_captured_dir_and_restores() {
        // The uncaptured-link preservation above must not strand
        // a link that replaced a captured directory
        // mid-transaction: rollback removes it and restores the
        // backup, without writing into its target.
        let (home, user, source, controller) = fixture();
        controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        let victim = user.path().join("victim");
        std::fs::create_dir_all(&victim).unwrap();
        std::fs::write(victim.join("keep.md"), "keep").unwrap();
        let targets = resolve_skill_targets(user.path(), source.path());
        let txn = Transaction::begin(home.path(), &targets, None).unwrap();
        let alpha = user.path().join(".agents/skills/alpha");
        std::fs::remove_dir_all(&alpha).unwrap();
        std::os::unix::fs::symlink(&victim, &alpha).unwrap();
        txn.rollback().unwrap();
        assert!(!alpha.is_symlink(), "replacement link removed");
        assert_eq!(
            std::fs::read_to_string(alpha.join("SKILL.md")).unwrap(),
            "# alpha\n",
            "captured backup restored"
        );
        assert_eq!(
            std::fs::read_to_string(victim.join("keep.md")).unwrap(),
            "keep"
        );
        assert!(!victim.join("SKILL.md").exists());
    }

    #[test]
    fn orphan_transaction_dir_discarded_unknown_phase_refused() {
        let (home, _u, _s, controller) = fixture();
        let dir = home.path().join(TRANSACTION_DIR);
        std::fs::create_dir_all(dir.join("backup")).unwrap();
        controller.status().unwrap();
        assert!(!dir.exists());
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("transaction.json"),
            serde_json::json!({
                "owner": TRANSACTION_OWNER, "phase": "from-the-future",
                "roots": [], "entries": [], "managed": [],
            })
            .to_string(),
        )
        .unwrap();
        assert!(controller.status().is_err());
        assert!(dir.exists());
    }

    #[test]
    fn backup_copy_fails_closed_before_copying_over_cap_tree() {
        // Sparse file past the byte cap: capture must refuse
        // before creating the backup destination, not copy
        // gigabytes (or a partial tree) first.
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("alpha");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("SKILL.md"), "x").unwrap();
        std::fs::File::create(src.join("big.bin"))
            .unwrap()
            .set_len(crate::skills::SKILL_TREE_CAPS.max_total_bytes + 1)
            .unwrap();
        let dst = dir.path().join("backup/0/alpha");
        let err = copy_dir(&src, &dst).unwrap_err();
        assert!(err.to_string().contains("maximum total size"), "{err}");
        assert!(!dst.exists(), "nothing copied before the cap check");
    }

    /// A gated skills mutation queued on `skills.lock` (60s
    /// flock wait on a blocking thread abort cannot recall)
    /// must commit nothing when the issuing session is evicted
    /// (epoch bump) or its handler aborted (gate cancel)
    /// during the wait: save/reconcile/uninstall change no
    /// installed skill or stored selection, and legacy import
    /// patches no config.
    #[cfg(unix)]
    #[test]
    fn gated_skills_mutations_refused_when_evicted_or_aborted_during_flock_wait() {
        use crate::commit_gate::{AuthorityEpochSnapshot, CommitGate};
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;

        let (home, user, _s, controller) = fixture();
        let controller = Arc::new(controller);
        controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        let epoch = Arc::new(AtomicU64::new(0));
        let guard = |epoch: &Arc<AtomicU64>| {
            Some(CommitGuard::new(
                CommitGate::new(),
                AuthorityEpochSnapshot::capture(epoch.clone()),
            ))
        };
        let hold_flock = || {
            agents_fs::file_lock::FileLock::acquire(
                &home.path().join("skills.lock"),
                std::time::Duration::from_secs(1),
            )
            .unwrap()
        };
        // Wait until the spawned mutation holds the controller
        // mutex, i.e. it is queued on the externally held
        // flock and has not reached its commit point.
        let wait_queued = |controller: &Arc<SkillsController>| {
            for _ in 0..400 {
                if controller.lock.try_lock().is_err() {
                    return;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            panic!("gated mutation never queued on skills.lock");
        };
        let alpha = user.path().join(".agents/skills/alpha/SKILL.md");
        let beta = user.path().join(".agents/skills/beta/SKILL.md");

        // Save, evicted during the flock wait: nothing
        // installed/removed, selection not persisted.
        let external = hold_flock();
        let save_controller = controller.clone();
        let save_guard = guard(&epoch);
        let save = std::thread::spawn(move || {
            save_controller.save_selection_gated(
                SkillSelection::Custom {
                    skills: vec!["alpha".into()],
                },
                true,
                save_guard,
            )
        });
        wait_queued(&controller);
        epoch.fetch_add(1, Ordering::SeqCst); // eviction
        drop(external);
        let err = save.join().unwrap().unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert!(alpha.exists() && beta.exists(), "revoked save converged");
        assert_eq!(controller.selection().unwrap(), SkillSelection::All);
        assert!(!home.path().join(TRANSACTION_DIR).exists());

        // Reconcile, handler aborted during the flock wait:
        // the drifted (deleted) skill is not reinstalled.
        std::fs::remove_dir_all(user.path().join(".agents/skills/alpha")).unwrap();
        std::fs::remove_dir_all(user.path().join(".claude/skills/alpha")).unwrap();
        let external = hold_flock();
        let gate = CommitGate::new();
        let reconcile_controller = controller.clone();
        let reconcile_guard = Some(CommitGuard::new(
            gate.clone(),
            AuthorityEpochSnapshot::capture(epoch.clone()),
        ));
        let reconcile =
            std::thread::spawn(move || reconcile_controller.reconcile_gated(true, reconcile_guard));
        wait_queued(&controller);
        gate.cancel_if_pending(); // handler abort
        drop(external);
        let err = reconcile.join().unwrap().unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert!(!alpha.exists(), "aborted reconcile reinstalled alpha");
        assert!(beta.exists());

        // Uninstall, evicted during the flock wait.
        let external = hold_flock();
        let uninstall_controller = controller.clone();
        let uninstall_guard = guard(&epoch);
        let uninstall =
            std::thread::spawn(move || uninstall_controller.uninstall_gated(uninstall_guard));
        wait_queued(&controller);
        epoch.fetch_add(1, Ordering::SeqCst);
        drop(external);
        let err = uninstall.join().unwrap().unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert!(beta.exists(), "revoked uninstall removed beta");

        // Legacy import, aborted during the flock wait: the
        // config file is byte-for-byte untouched.
        let legacy = r#"{"skills":{"selection":{"mode":"custom","skills":["beta"]}}}"#;
        std::fs::write(home.path().join("config.json"), legacy).unwrap();
        let external = hold_flock();
        let gate = CommitGate::new();
        let import_controller = controller.clone();
        let import_guard = Some(CommitGuard::new(
            gate.clone(),
            AuthorityEpochSnapshot::capture(epoch.clone()),
        ));
        let import = std::thread::spawn(move || {
            import_controller.import_legacy_selection_gated(import_guard)
        });
        wait_queued(&controller);
        gate.cancel_if_pending();
        drop(external);
        let err = import.join().unwrap().unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.json")).unwrap(),
            legacy,
            "aborted import patched config"
        );

        // Positive controls: current-epoch gated import,
        // reconcile, save, and uninstall commit normally.
        assert!(controller
            .import_legacy_selection_gated(guard(&epoch))
            .unwrap());
        assert_eq!(
            controller.selection().unwrap(),
            SkillSelection::Custom {
                skills: vec!["beta".into()]
            }
        );
        let snap = controller.reconcile_gated(true, guard(&epoch)).unwrap();
        assert_eq!(snap.installed, vec!["beta"]);
        let snap = controller
            .save_selection_gated(SkillSelection::All, true, guard(&epoch))
            .unwrap();
        assert_eq!(snap.installed, vec!["alpha", "beta"]);
        let snap = controller.uninstall_gated(guard(&epoch)).unwrap();
        assert!(snap.installed.is_empty());
        assert_eq!(controller.selection().unwrap(), SkillSelection::All);
    }

    /// `status()` is a pure read: it must not queue behind
    /// the `skills.lock` flock (60s) or an in-process
    /// mutation. Under contention it serves the last
    /// committed snapshot; once the holder releases, the
    /// queued mutation commits and status reflects it
    /// immediately (read-your-writes).
    #[cfg(unix)]
    #[test]
    fn status_serves_last_committed_snapshot_under_flock_contention() {
        use std::sync::mpsc;
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        let (home, _u, _s, controller) = fixture();
        let controller = Arc::new(controller);
        controller
            .save_selection(SkillSelection::All, false)
            .unwrap();
        let committed = controller.status().unwrap();
        assert_eq!(committed.installed, vec!["alpha", "beta"]);

        // External holder: another process mid-convergence.
        let external = agents_fs::file_lock::FileLock::acquire(
            &home.path().join("skills.lock"),
            Duration::from_secs(1),
        )
        .unwrap();
        // Queue a mutation behind the flock: it holds the
        // in-process lock while waiting.
        let mutation_controller = controller.clone();
        let mutation = std::thread::spawn(move || {
            mutation_controller.save_selection(
                SkillSelection::Custom {
                    skills: vec!["alpha".into()],
                },
                true,
            )
        });
        for _ in 0..400 {
            if controller.lock.try_lock().is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            controller.lock.try_lock().is_err(),
            "mutation never queued on skills.lock"
        );

        // Status must answer bounded with the pre-mutation
        // committed state, not queue behind the flock.
        let (tx, rx) = mpsc::channel();
        let status_controller = controller.clone();
        let status_thread = std::thread::spawn(move || {
            let started = Instant::now();
            let snap = status_controller.status();
            let _ = tx.send((started.elapsed(), snap));
        });
        let (elapsed, snap) = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("status() queued behind the skills flock");
        assert!(
            elapsed < Duration::from_secs(2),
            "status() took {elapsed:?} under flock contention"
        );
        let snap = snap.unwrap();
        assert_eq!(snap.installed, vec!["alpha", "beta"], "pre-mutation state");
        assert_eq!(snap.selection, SkillSelection::All);
        status_thread.join().unwrap();

        // Release: the queued mutation commits, and status
        // reflects it immediately.
        drop(external);
        let done = mutation.join().unwrap().unwrap();
        assert_eq!(done.installed, vec!["alpha"]);
        let after = controller.status().unwrap();
        assert_eq!(after.installed, vec!["alpha"], "read-your-writes");
        assert_eq!(
            after.selection,
            SkillSelection::Custom {
                skills: vec!["alpha".into()]
            }
        );
    }

    #[test]
    fn legacy_selection_import() {
        let (home, _u, _s, controller) = fixture();
        std::fs::write(
            home.path().join("config.json"),
            r#"{"version":1,"skills":{"selection":{"mode":"custom","skills":["beta"]}},"future":true}"#,
        )
        .unwrap();
        assert!(controller.import_legacy_selection().unwrap());
        assert_eq!(
            controller.selection().unwrap(),
            SkillSelection::Custom {
                skills: vec!["beta".into()]
            }
        );
        let text = std::fs::read_to_string(home.path().join("config.json")).unwrap();
        assert!(text.contains("future"), "unknown fields preserved: {text}");
        let stored: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            stored,
            serde_json::json!({
                "version": 1,
                "future": true,
                "agents": {"skills": {"selection": {"mode": "custom", "skills": ["beta"]}}},
            }),
            "legacy import patches sparsely, no defaults leak: {text}"
        );
        assert!(!controller.import_legacy_selection().unwrap());
    }
}
