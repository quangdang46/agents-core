//! File-backed agent registry.
//!
//! Ports `packages/server/src/server/agent/agent-storage.ts`: one JSON file
//! per agent at `$HOME/agents/{sanitized-cwd}/{agent-id}.json`, written
//! atomically (temp file in the target directory, then rename).
//! Timeline rows live separately (see [`crate::timeline::TimelineStore`]).
//!
//! Concurrency: records are sharded per agent. Each id has its
//! own in-process lock serializing that record's flock wait,
//! disk re-read, and persist, so one wedged record flock
//! stalls only that agent's operations. The shared state lock
//! is held only for brief in-memory shard swaps — never across
//! flock waits, fsyncs, or disk scans. Disk scans (load/merge)
//! run detached and reconcile under per-id version guards: a
//! record committed while a scan was in flight is never lost,
//! clobbered, or resurrected by the scan's apply.

use crate::agent::AgentRecord;
use crate::commit_gate::{claim_guard, CommitGuard};
use crate::error::{AgentsError, Result};
use crate::ids::project_dir_name_from_cwd;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock, Weak};

/// Admission caps enforced when a new agent record is
/// inserted (production values live in the orchestrator;
/// tests inject small ones). The caps gate creation only:
/// loading or merging records already on disk never refuses,
/// so a home that grew past a cap still starts and serves
/// its agents — creation resumes once deletes bring the
/// count back under the cap.
#[derive(Debug, Clone, Copy)]
pub struct AgentAdmissionLimits {
    /// Max agent records in the registry, archived and
    /// background included: every record occupies a file
    /// plus an in-memory shard, and load/list/cascade costs
    /// scale with records ever created, so archiving does
    /// not free capacity — deleting does.
    pub max_agents: usize,
    /// Max non-archived children of one parent agent.
    pub max_children_per_parent: usize,
    /// Max parent-chain length of a new agent: a root agent
    /// is depth 0, its child depth 1, and a create whose
    /// depth would exceed this refuses.
    pub max_spawn_depth: usize,
}

/// JSON agent store rooted at `$HOME/agents`.
pub struct AgentRegistry {
    root: PathBuf,
    state: RwLock<RegistryState>,
    /// Per-id operation locks (weak entries, swept amortized
    /// like the orchestrator's `WeakEntryMap`): a fresh lock
    /// is minted only when no holder/waiter remains, which is
    /// exactly when minting one cannot split the critical
    /// section.
    id_locks: Mutex<IdLockMap>,
    /// Test seam: `save_gated` attempts (successful or not),
    /// so settle tests can prove a multi-field mutation
    /// persists with exactly one save instead of one per field.
    #[cfg(test)]
    save_attempts: std::sync::atomic::AtomicUsize,
    /// Test seam: when installed, the next disk scan parks
    /// after capturing per-id versions and before reading
    /// record files, so merge/refresh tests can interleave a
    /// concurrent commit or a second refresh deterministically.
    #[cfg(test)]
    scan_gate: Mutex<Option<Arc<RegistryScanTestGate>>>,
}

struct RegistryState {
    shards: HashMap<String, Arc<Mutex<Shard>>>,
    /// Per-id commit version, bumped by every shard mutation
    /// (insert/save/remove/load-apply/merge-apply). Entries
    /// survive shard removal (tombstones) so a scan that
    /// started before a concurrent remove can tell the id
    /// changed instead of resurrecting it from its stale
    /// snapshot. Bounded by the number of agent ids this
    /// process has seen.
    versions: HashMap<String, u64>,
    /// Agent ids (record file stems) whose on-disk record was
    /// present but unparseable at the last load/merge. A corrupt
    /// record is not a deleted one: merges never tombstone these
    /// ids, and saves against them refuse with
    /// [`AgentsError::AgentRecordCorrupt`] instead of
    /// `AgentNotFound`. The file is left untouched for manual
    /// recovery; explicit `remove` still deletes it.
    corrupt_ids: HashSet<String>,
    /// Admission reservations: ids whose admitted insert is
    /// in flight (flock wait + persist), mapped to their
    /// parent id. The check-and-reserve under the state
    /// lock is what makes the caps race-safe across
    /// different creation keys: concurrent creates count
    /// each other's reservations, so exactly one wins the
    /// last slot. An entry leaves when its insert settles;
    /// a reservation whose shard already landed (the insert
    /// published before releasing) is not double-counted.
    pending_inserts: HashMap<String, Option<String>>,
}

struct Shard {
    /// In-memory record (source of truth for reads; every
    /// mutation also writes the file). Always the last
    /// committed state: callers mutate clones and save them,
    /// so a shard never holds an uncommitted edit.
    record: AgentRecord,
    /// Serialized record as last loaded/written by this
    /// instance. Saves compare the fresh disk record against
    /// it under the record flock: if another process (daemon
    /// vs secondary CLI) changed the record meanwhile, the
    /// save refuses and refreshes memory instead of
    /// persisting a stale whole-record copy over that change.
    baseline: Option<serde_json::Value>,
}

#[derive(Default)]
struct IdLockMap {
    entries: HashMap<String, Weak<Mutex<()>>>,
    accesses_since_sweep: usize,
    sweep_at_len: usize,
}

impl IdLockMap {
    fn lock_for(&mut self, id: &str) -> Arc<Mutex<()>> {
        const SWEEP_THRESHOLD: usize = 64;
        self.accesses_since_sweep = self.accesses_since_sweep.saturating_add(1);
        if self.entries.len() >= self.sweep_at_len.max(SWEEP_THRESHOLD + 1)
            || (self.entries.len() > SWEEP_THRESHOLD
                && self.accesses_since_sweep >= self.entries.len())
        {
            self.entries.retain(|_, entry| entry.strong_count() > 0);
            self.accesses_since_sweep = 0;
            self.sweep_at_len = self
                .entries
                .len()
                .saturating_mul(2)
                .max(SWEEP_THRESHOLD + 1);
        }
        if let Some(entry) = self.entries.get(id).and_then(Weak::upgrade) {
            return entry;
        }
        let entry = Arc::new(Mutex::new(()));
        self.entries.insert(id.to_string(), Arc::downgrade(&entry));
        entry
    }
}

/// Test seam parking one disk scan (see `scan_gate`).
#[cfg(test)]
pub(crate) struct RegistryScanTestGate {
    claimed: std::sync::atomic::AtomicBool,
    state: Mutex<(bool, bool)>, // (entered, released)
    condvar: std::sync::Condvar,
}

#[cfg(test)]
impl RegistryScanTestGate {
    pub(crate) fn new() -> Self {
        RegistryScanTestGate {
            claimed: std::sync::atomic::AtomicBool::new(false),
            state: Mutex::new((false, false)),
            condvar: std::sync::Condvar::new(),
        }
    }

    pub(crate) fn entered(&self) -> bool {
        self.state.lock().unwrap().0
    }

    pub(crate) fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.condvar.notify_all();
    }

    /// Scan side: the first scan to arrive waits for
    /// release; every later scan returns immediately.
    fn block_once(&self) {
        use std::sync::atomic::Ordering;
        if self.claimed.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        self.condvar.notify_all();
        while !state.1 {
            state = self.condvar.wait(state).unwrap();
        }
    }
}

/// What one record file on disk actually is. `Missing` and
/// `Corrupt` must never be conflated: missing means another
/// process deleted the agent (tombstone / do not resurrect),
/// corrupt means the bytes are still there and may be
/// recoverable (keep the in-memory record, refuse to overwrite).
enum DiskRecord {
    Missing,
    Present(Box<AgentRecord>),
    Corrupt { path: PathBuf, reason: String },
}

/// One detached disk scan: every record file read without
/// holding any registry lock, plus the per-id versions as of
/// scan start. Applies reconcile against those versions, so
/// a commit landing mid-scan wins over the scan's stale view.
pub(crate) struct DiskScan {
    agents: HashMap<String, AgentRecord>,
    corrupt_ids: HashSet<String>,
    /// (legacy file, canonical path) pairs awaiting migration;
    /// the only part of the loaded set the apply still needs
    /// after records drain into `agents`.
    legacy_candidates: Vec<(PathBuf, PathBuf)>,
    versions_at_start: HashMap<String, u64>,
}

impl std::fmt::Debug for AgentRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentRegistry")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl AgentRegistry {
    pub fn new(home: impl Into<PathBuf>) -> Self {
        AgentRegistry {
            root: home.into().join("agents"),
            state: RwLock::new(RegistryState {
                shards: HashMap::new(),
                versions: HashMap::new(),
                corrupt_ids: HashSet::new(),
                pending_inserts: HashMap::new(),
            }),
            id_locks: Mutex::new(IdLockMap::default()),
            #[cfg(test)]
            save_attempts: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            scan_gate: Mutex::new(None),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn id_lock(&self, id: &str) -> Arc<Mutex<()>> {
        self.id_locks
            .lock()
            .expect("agent registry id lock map poisoned")
            .lock_for(id)
    }

    fn shard(&self, id: &str) -> Option<Arc<Mutex<Shard>>> {
        self.state
            .read()
            .expect("agent registry state lock poisoned")
            .shards
            .get(id)
            .cloned()
    }

    fn version_of(state: &RegistryState, id: &str) -> u64 {
        state.versions.get(id).copied().unwrap_or(0)
    }

    fn bump_version(state: &mut RegistryState, id: &str) {
        *state.versions.entry(id.to_string()).or_insert(0) += 1;
    }

    /// Install `record` as the id's committed state (creating
    /// the shard when absent) and bump its version. Brief:
    /// no IO under the state lock.
    fn set_shard(&self, record: AgentRecord, baseline: Option<serde_json::Value>) {
        let mut state = self
            .state
            .write()
            .expect("agent registry state lock poisoned");
        Self::set_shard_locked(&mut state, record, baseline);
    }

    fn set_shard_locked(
        state: &mut RegistryState,
        record: AgentRecord,
        baseline: Option<serde_json::Value>,
    ) {
        let id = record.id.clone();
        match state.shards.get(&id) {
            Some(shard) => {
                let mut shard = shard.lock().expect("agent shard lock poisoned");
                shard.record = record;
                shard.baseline = baseline;
            }
            None => {
                state
                    .shards
                    .insert(id.clone(), Arc::new(Mutex::new(Shard { record, baseline })));
            }
        }
        Self::bump_version(state, &id);
    }

    fn remove_shard(&self, id: &str) {
        let mut state = self
            .state
            .write()
            .expect("agent registry state lock poisoned");
        Self::remove_shard_locked(&mut state, id);
    }

    fn remove_shard_locked(state: &mut RegistryState, id: &str) {
        state.shards.remove(id);
        Self::bump_version(state, id);
    }

    fn mark_corrupt(&self, id: &str) {
        self.state
            .write()
            .expect("agent registry state lock poisoned")
            .corrupt_ids
            .insert(id.to_string());
    }

    fn unmark_corrupt(&self, id: &str) {
        self.state
            .write()
            .expect("agent registry state lock poisoned")
            .corrupt_ids
            .remove(id);
    }

    #[cfg(test)]
    pub(crate) fn is_corrupt(&self, id: &str) -> bool {
        self.state
            .read()
            .expect("agent registry state lock poisoned")
            .corrupt_ids
            .contains(id)
    }

    /// Whether the id's operation lock is currently held
    /// (test probe for "the save reached its flock wait").
    #[cfg(test)]
    pub(crate) fn id_lock_held(&self, id: &str) -> bool {
        self.id_lock(id).try_lock().is_err()
    }

    /// Test-only in-place record mutation without a save:
    /// stands in for the pre-sharding `get_mut` edits tests
    /// use to stage in-memory states (backdated activity,
    /// archived-while-running) that no production path
    /// creates without persisting.
    #[cfg(test)]
    pub(crate) fn mutate_record_for_test(&self, id: &str, f: impl FnOnce(&mut AgentRecord)) {
        // Under the id lock, like a real update: staging a
        // state must serialize against in-flight saves
        // instead of landing between their clone and save.
        let lock = self.id_lock(id);
        let _id_guard = lock.lock().expect("agent id lock poisoned");
        let shard = self.shard(id).expect("mutate_record_for_test: unknown id");
        f(&mut shard.lock().expect("agent shard lock poisoned").record);
    }

    #[cfg(test)]
    pub(crate) fn install_scan_test_gate(&self, gate: Arc<RegistryScanTestGate>) {
        *self.scan_gate.lock().unwrap() = Some(gate);
    }

    /// Load every agent record from disk (used at core start and by the
    /// CLI, which reads the registry without a running core).
    /// Legacy-named record files are migrated to the canonical path.
    pub fn load_from_disk(&self) -> Result<usize> {
        let scan = self.scan_disk()?;
        self.apply_load(scan, true)
    }

    /// [`AgentRegistry::load_from_disk`] without the legacy-file
    /// migration: a pure read that creates, moves, and deletes
    /// nothing. Secondary/read-only cores load this way so they
    /// never write to a home a primary daemon owns.
    pub fn load_from_disk_without_migration(&self) -> Result<usize> {
        let scan = self.scan_disk()?;
        self.apply_load(scan, false)
    }

    /// Read every record file into a detached scan. No
    /// registry lock is held across the file IO (the version
    /// snapshot is taken first, briefly), so concurrent
    /// per-agent operations proceed during the scan; the
    /// apply reconciles against the snapshot. Duplicate-twin
    /// quarantine renames happen here, as they did when the
    /// scan ran inside the load.
    pub(crate) fn scan_disk(&self) -> Result<DiskScan> {
        let versions_at_start = self
            .state
            .read()
            .expect("agent registry state lock poisoned")
            .versions
            .clone();
        #[cfg(test)]
        if let Some(gate) = self.scan_gate.lock().unwrap().clone() {
            gate.block_once();
        }
        // Build into locals: a scan that fails midway
        // (permission error, …) must not blank the records
        // this instance already serves. A file or directory
        // deleted by another process between listing and
        // reading is `Missing`, not an error — the listing
        // helpers and `read_file` classify it that way.
        let mut agents: HashMap<String, AgentRecord> = HashMap::new();
        let mut corrupt_ids: HashSet<String> = HashSet::new();
        let mut loaded: Vec<(PathBuf, AgentRecord)> = Vec::new();
        let mut legacy_candidates: Vec<(PathBuf, PathBuf)> = Vec::new();
        if self.root.exists() {
            // Records live in `agents/{sanitized-cwd}/{id}.json`; a few early
            // records may sit directly under `agents/` (relative cwd) — read
            // those too instead of dropping them.
            let mut files = Vec::new();
            for file in list_files(&self.root)? {
                if file.extension().and_then(|e| e.to_str()) == Some("json") {
                    files.push(file);
                }
            }
            for project_dir in list_dirs(&self.root)? {
                for file in list_files(&project_dir)? {
                    if file.extension().and_then(|e| e.to_str()) == Some("json") {
                        files.push(file);
                    }
                }
            }
            // Canonical-path records win over legacy-named duplicates of
            // the same agent, regardless of directory sort order.
            for file in files {
                match self.read_file(&file)? {
                    DiskRecord::Present(record) => loaded.push((file, *record)),
                    DiskRecord::Corrupt { path, reason } => {
                        eprintln!(
                            "warning: skipping corrupt agent file {}: {}",
                            path.display(),
                            reason
                        );
                        if let Some(stem) = path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .filter(|stem| !stem.is_empty())
                        {
                            corrupt_ids.insert(stem.to_string());
                        }
                    }
                    // Deleted between listing and reading.
                    DiskRecord::Missing => {}
                }
            }
            loaded.sort_by_key(|(file, record)| file != &self.path_for(record));
            // Duplicate identity files (same id, another cwd
            // dir): the canonical copy wins and non-canonical,
            // non-legacy copies are quarantined by rename —
            // preserved on disk, never loaded again, so deleting
            // the canonical file cannot resurrect a stale twin.
            {
                let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
                for (file, record) in &loaded {
                    if !seen.insert(record.id.as_str())
                        && file != &self.path_for(record)
                        && file != &self.legacy_path_for(record)
                    {
                        let quarantine = file.with_extension("json.duplicate");
                        let target = if quarantine.exists() {
                            file.with_extension(format!("json.duplicate-{}", std::process::id()))
                        } else {
                            quarantine
                        };
                        match agents_fs::atomic_file::rename_durable(file, &target) {
                            Ok(()) => eprintln!(
                                "warning: quarantined duplicate agent file {} -> {}",
                                file.display(),
                                target.display()
                            ),
                            Err(e) => eprintln!(
                                "warning: could not quarantine duplicate agent file {}: {}",
                                file.display(),
                                e
                            ),
                        }
                    }
                }
            }
            // Drain instead of clone: canonical-first order
            // means the first record per id wins and twins
            // drop here. Legacy candidates keep only the two
            // paths migration needs, not the whole record.
            for (file, record) in loaded {
                let canonical = self.path_for(&record);
                if file != canonical && file == self.legacy_path_for(&record) {
                    legacy_candidates.push((file, canonical));
                }
                agents.entry(record.id.clone()).or_insert(record);
            }
        }
        Ok(DiskScan {
            agents,
            corrupt_ids,
            legacy_candidates,
            versions_at_start,
        })
    }

    fn version_unchanged(
        state: &RegistryState,
        versions_at_start: &HashMap<String, u64>,
        id: &str,
    ) -> bool {
        Self::version_of(state, id) == versions_at_start.get(id).copied().unwrap_or(0)
    }

    /// Reconcile the corrupt set after a scan apply: the
    /// scan's set, plus marks earned by operations that
    /// committed mid-scan (their version moved) for ids the
    /// scan did not read as healthy records and that still
    /// have a shard — a mid-scan repair+save drops its mark
    /// instead of the stale scan re-marking it.
    fn reconcile_corrupt(state: &mut RegistryState, scan: &mut DiskScan) {
        let mut corrupt = std::mem::take(&mut scan.corrupt_ids);
        for id in &state.corrupt_ids {
            if !Self::version_unchanged(state, &scan.versions_at_start, id)
                && state.shards.contains_key(id)
                && !scan.agents.contains_key(id)
            {
                corrupt.insert(id.clone());
            }
        }
        state.corrupt_ids = corrupt;
    }

    /// Apply a scan as a load: the scan is authoritative for
    /// every id whose version did not move during the scan;
    /// ids committed mid-scan keep their newer in-memory
    /// state (their own commit already persisted it, and the
    /// next load/merge converges). Returns the resulting
    /// record count.
    pub(crate) fn apply_load(&self, mut scan: DiskScan, migrate_legacy: bool) -> Result<usize> {
        let count = {
            let mut state = self
                .state
                .write()
                .expect("agent registry state lock poisoned");
            // Decide before draining: installing bumps each
            // installed id's version, which must not feed
            // back into the gone/corrupt reconciliation.
            let gone: Vec<String> = state
                .shards
                .keys()
                .filter(|id| {
                    !scan.agents.contains_key(*id)
                        && !scan.corrupt_ids.contains(*id)
                        && Self::version_unchanged(&state, &scan.versions_at_start, id)
                })
                .cloned()
                .collect();
            Self::reconcile_corrupt(&mut state, &mut scan);
            for (id, record) in scan.agents {
                if Self::version_unchanged(&state, &scan.versions_at_start, &id) {
                    let baseline = Some(record_json(&record));
                    Self::set_shard_locked(&mut state, record, baseline);
                }
            }
            for id in gone {
                Self::remove_shard_locked(&mut state, &id);
            }
            state.shards.len()
        };
        if migrate_legacy {
            self.migrate_legacy_files(&scan.legacy_candidates);
        }
        Ok(count)
    }

    /// Move record files written under the legacy directory naming
    /// (see `legacy_project_dir_name_from_cwd`) to the canonical
    /// kernel-derived path. A legacy duplicate next to a canonical
    /// file is removed so a stale copy cannot resurrect on the next
    /// load. Best-effort: a failed move leaves the file readable in
    /// place and is retried on the next load.
    fn migrate_legacy_files(&self, candidates: &[(PathBuf, PathBuf)]) {
        for (file, canonical) in candidates {
            if canonical.exists() {
                let _ = agents_fs::atomic_file::remove_file_durable(file);
                continue;
            }
            if let Some(parent) = canonical.parent() {
                // The nested agents/<project> dir is private
                // state: created/tightened 0700, and a
                // symlinked one leaves the legacy file in
                // place for the next load instead of moving
                // the record through the link.
                if agents_fs::ensure_private_dir(parent).is_err() {
                    continue;
                }
            }
            // Rename is a directory-entry change in both dirs:
            // sync both so the move (and the legacy file's
            // disappearance) survives power loss.
            let renamed = agents_fs::atomic_file::rename_durable(file, canonical);
            if let Err(e) = renamed {
                eprintln!(
                    "warning: could not migrate agent file {} to {}: {}",
                    file.display(),
                    canonical.display(),
                    e
                );
            }
        }
    }

    /// Classify one record file. Not-found is `Missing` (deleted
    /// mid-listing, or never written); unparseable, oversized, or
    /// non-UTF-8 content is `Corrupt` (present, keep hands off);
    /// other IO errors (permissions, …) propagate — they prove
    /// neither absence nor corruption.
    fn read_file(&self, file: &Path) -> Result<DiskRecord> {
        let text = match crate::read_to_string_capped(file, crate::MAX_STATE_FILE_BYTES) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(DiskRecord::Missing),
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                return Ok(DiskRecord::Corrupt {
                    path: file.to_path_buf(),
                    reason: e.to_string(),
                });
            }
            Err(e) => return Err(e.into()),
        };
        match serde_json::from_str::<AgentRecord>(&text) {
            // Identity is the file stem: a record whose id does
            // not match its filename is quarantined as corrupt
            // (never loaded, never overwritten, never tombstoned)
            // instead of resurrecting under a second identity.
            Ok(record)
                if record.id.is_empty()
                    || file.file_stem().and_then(|s| s.to_str()) != Some(record.id.as_str()) =>
            {
                Ok(DiskRecord::Corrupt {
                    path: file.to_path_buf(),
                    reason: format!(
                        "record id '{}' does not match file name; quarantined",
                        record.id
                    ),
                })
            }
            Ok(record) => Ok(DiskRecord::Present(Box::new(record))),
            // A corrupt record must not blank the whole registry;
            // the caller skips it and keeps going (same policy as
            // the TS daemon's tolerant registry reads) — but it is
            // recorded as corrupt, never as deleted.
            Err(e) => Ok(DiskRecord::Corrupt {
                path: file.to_path_buf(),
                reason: e.to_string(),
            }),
        }
    }

    /// Merge disk state into memory for a primary core:
    /// disk-only records appear, changed records update, and
    /// deleted records tombstone — except `live` ids (live
    /// session/active turn), whose in-memory record is never
    /// clobbered, and corrupt-on-disk ids, which are present but
    /// unparseable and must never tombstone (the in-memory record
    /// stays until the file is repaired or explicitly deleted).
    /// Returns (added, updated, removed) ids.
    pub fn merge_from_disk(
        &self,
        live: &HashSet<String>,
    ) -> Result<(Vec<String>, Vec<String>, Vec<String>)> {
        let scan = self.scan_disk()?;
        Ok(self.apply_merge(scan, live))
    }

    /// Apply a scan as a merge. Ids whose version moved
    /// during the scan are skipped entirely: the concurrent
    /// commit already updated memory and disk, so the scan's
    /// view of that id is stale by construction and the next
    /// merge converges. This is what keeps a mid-scan commit
    /// from being lost (stale update applied over it),
    /// resurrected (removed id re-added from the scan), or
    /// tombstoned (just-inserted id absent from the scan).
    pub(crate) fn apply_merge(
        &self,
        mut scan: DiskScan,
        live: &HashSet<String>,
    ) -> (Vec<String>, Vec<String>, Vec<String>) {
        let mut state = self
            .state
            .write()
            .expect("agent registry state lock poisoned");
        let (mut added, mut updated, mut removed) = (Vec::new(), Vec::new(), Vec::new());
        // Decide removals before draining installs bump
        // versions (see apply_load).
        let gone: Vec<String> = state
            .shards
            .keys()
            .filter(|id| {
                !scan.agents.contains_key(*id)
                    && !scan.corrupt_ids.contains(*id)
                    && !live.contains(*id)
                    && Self::version_unchanged(&state, &scan.versions_at_start, id)
            })
            .cloned()
            .collect();
        Self::reconcile_corrupt(&mut state, &mut scan);
        for (id, record) in scan.agents {
            if !Self::version_unchanged(&state, &scan.versions_at_start, &id)
                || (live.contains(&id) && state.shards.contains_key(&id))
            {
                continue;
            }
            // Serialize the disk record once per merge pass,
            // and only for ids that can actually update: live
            // and version-moved ids skip it entirely, and an
            // unchanged baseline skips serializing current.
            let disk_json = record_json(&record);
            match state.shards.get(&id) {
                None => {
                    Self::set_shard_locked(&mut state, record, Some(disk_json));
                    added.push(id);
                }
                Some(shard) => {
                    let changed = {
                        let shard = shard.lock().expect("agent shard lock poisoned");
                        shard.baseline.as_ref() != Some(&disk_json)
                            && record_json(&shard.record) != disk_json
                    };
                    if changed {
                        Self::set_shard_locked(&mut state, record, Some(disk_json));
                        updated.push(id);
                    }
                }
            }
        }
        for id in gone {
            Self::remove_shard_locked(&mut state, &id);
            removed.push(id);
        }
        (added, updated, removed)
    }

    /// The id's last committed record, cloned. A read racing
    /// a commit returns the fully-old or fully-new record,
    /// never a mix, and never waits out another agent's (or
    /// this agent's) flock wait.
    pub fn get(&self, id: &str) -> Option<AgentRecord> {
        self.shard(id).map(|shard| {
            shard
                .lock()
                .expect("agent shard lock poisoned")
                .record
                .clone()
        })
    }

    fn all_records(&self) -> Vec<AgentRecord> {
        let shards: Vec<Arc<Mutex<Shard>>> = {
            let state = self
                .state
                .read()
                .expect("agent registry state lock poisoned");
            state.shards.values().cloned().collect()
        };
        shards
            .iter()
            .map(|shard| {
                shard
                    .lock()
                    .expect("agent shard lock poisoned")
                    .record
                    .clone()
            })
            .collect()
    }

    /// Deterministic listing order: most recently updated first,
    /// ties broken by agent id. Without the tie-break, agents
    /// sharing an `updated_at` (same-second creates, restored
    /// records) listed in HashMap order, which changes per
    /// process and reshuffles CLI/MCP/daemon output between runs.
    fn sort_listing(out: &mut [AgentRecord]) {
        out.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.id.cmp(&b.id))
        });
    }

    /// All agents, optionally including archived and background ones.
    /// Default listings exclude both (see `AgentDirectory` in
    /// `docs/agent-lifecycle.md`).
    pub fn list(&self, include_archived: bool, include_background: bool) -> Vec<AgentRecord> {
        let mut out: Vec<AgentRecord> = self
            .all_records()
            .into_iter()
            .filter(|a| include_archived || !a.is_archived())
            .filter(|a| include_background || a.background != Some(true))
            .collect();
        Self::sort_listing(&mut out);
        out
    }

    /// Listing order and child counts without cloning any
    /// record: the filtered ids in [`Self::list`] order plus
    /// non-archived child counts keyed by parent id (only
    /// parents present in the registry are counted — a count
    /// is only ever read back for a listed agent). A caller
    /// materializing a bounded response fetches one record at
    /// a time with [`Self::get`] and can stop early instead
    /// of cloning every record (each up to the state-file
    /// cap) before it knows whether the response fits.
    pub fn listing_entries(
        &self,
        include_archived: bool,
        include_background: bool,
    ) -> (Vec<String>, HashMap<String, usize>) {
        let shards: Vec<(String, Arc<Mutex<Shard>>)> = {
            let state = self
                .state
                .read()
                .expect("agent registry state lock poisoned");
            state
                .shards
                .iter()
                .map(|(id, shard)| (id.clone(), shard.clone()))
                .collect()
        };
        let known: HashSet<&str> = shards.iter().map(|(id, _)| id.as_str()).collect();
        let mut entries: Vec<(chrono::DateTime<chrono::Utc>, String)> = Vec::new();
        let mut child_counts: HashMap<String, usize> = HashMap::new();
        for (id, shard) in &shards {
            let shard = shard.lock().expect("agent shard lock poisoned");
            let record = &shard.record;
            if !record.is_archived() {
                if let Some(parent) = record.parent_agent_id() {
                    if known.contains(parent) {
                        *child_counts.entry(parent.to_string()).or_default() += 1;
                    }
                }
            }
            if (include_archived || !record.is_archived())
                && (include_background || record.background != Some(true))
            {
                entries.push((record.updated_at, id.clone()));
            }
        }
        entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        (
            entries.into_iter().map(|(_, id)| id).collect(),
            child_counts,
        )
    }

    /// Non-archived child count for one parent, scanned
    /// without cloning records ([`Self::children_of`] clones
    /// every record in the registry to answer this).
    pub fn children_count(&self, parent_id: &str) -> usize {
        let shards: Vec<Arc<Mutex<Shard>>> = {
            let state = self
                .state
                .read()
                .expect("agent registry state lock poisoned");
            state.shards.values().cloned().collect()
        };
        shards
            .iter()
            .filter(|shard| {
                let shard = shard.lock().expect("agent shard lock poisoned");
                !shard.record.is_archived() && shard.record.parent_agent_id() == Some(parent_id)
            })
            .count()
    }

    /// Projected listing: like [`Self::list`] order, but
    /// the closure extracts only what the caller needs from
    /// each borrowed record instead of cloning every record
    /// (each up to the state-file cap). The closure runs
    /// under a per-shard lock: keep it cheap, no IO, and
    /// never re-enter the registry.
    pub fn projected_listing<T>(
        &self,
        include_archived: bool,
        include_background: bool,
        mut f: impl FnMut(&AgentRecord) -> Option<T>,
    ) -> Vec<T> {
        let shards: Vec<Arc<Mutex<Shard>>> = {
            let state = self
                .state
                .read()
                .expect("agent registry state lock poisoned");
            state.shards.values().cloned().collect()
        };
        let mut entries: Vec<(chrono::DateTime<chrono::Utc>, String, T)> = Vec::new();
        for shard in &shards {
            let shard = shard.lock().expect("agent shard lock poisoned");
            let record = &shard.record;
            if (include_archived || !record.is_archived())
                && (include_background || record.background != Some(true))
            {
                if let Some(value) = f(record) {
                    entries.push((record.updated_at, record.id.clone(), value));
                }
            }
        }
        entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        entries.into_iter().map(|(_, _, value)| value).collect()
    }

    /// Early-exit existence check over borrowed records,
    /// no clone-all and no sort. Same closure contract as
    /// [`Self::projected_listing`].
    pub fn any_projected(&self, mut pred: impl FnMut(&AgentRecord) -> bool) -> bool {
        let shards: Vec<Arc<Mutex<Shard>>> = {
            let state = self
                .state
                .read()
                .expect("agent registry state lock poisoned");
            state.shards.values().cloned().collect()
        };
        shards.iter().any(|shard| {
            let shard = shard.lock().expect("agent shard lock poisoned");
            pred(&shard.record)
        })
    }

    pub fn list_for_workspace(&self, workspace_id: &str) -> Vec<AgentRecord> {
        let mut out: Vec<AgentRecord> = self
            .all_records()
            .into_iter()
            .filter(|a| a.workspace_id.as_deref() == Some(workspace_id))
            .filter(|a| !a.is_archived())
            .collect();
        Self::sort_listing(&mut out);
        out
    }

    /// Children of a parent agent (subagents track).
    pub fn children_of(&self, parent_id: &str) -> Vec<AgentRecord> {
        let mut out: Vec<AgentRecord> = self
            .all_records()
            .into_iter()
            .filter(|a| a.parent_agent_id() == Some(parent_id))
            .filter(|a| !a.is_archived())
            .collect();
        Self::sort_listing(&mut out);
        out
    }

    /// Parent id -> non-archived children, each list in
    /// [`Self::children_of`] order, built in one registry pass.
    /// Descendant walks (archive cascade, rewind child retire)
    /// calling `children_of` per node rescanned and re-sorted
    /// the whole registry for every descendant.
    pub fn children_map(&self) -> HashMap<String, Vec<AgentRecord>> {
        let mut map: HashMap<String, Vec<AgentRecord>> = HashMap::new();
        for record in self.all_records() {
            if record.is_archived() {
                continue;
            }
            if let Some(parent) = record.parent_agent_id() {
                map.entry(parent.to_string()).or_default().push(record);
            }
        }
        for children in map.values_mut() {
            Self::sort_listing(children);
        }
        map
    }

    fn record_lock(&self, record: &AgentRecord) -> Result<agents_fs::file_lock::FileLock> {
        // The nested agents/<project> dir holds private
        // records: ensure it private (0700, symlink refused)
        // before the lock file or any record lands in it.
        if let Some(parent) = self.path_for(record).parent() {
            agents_fs::ensure_private_dir(parent)?;
        }
        Ok(agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&self.path_for(record)),
            std::time::Duration::from_secs(10),
        )?)
    }

    /// Fresh disk state for `record`'s id: canonical path first,
    /// legacy only when the canonical file is missing. A corrupt
    /// canonical file is reported corrupt even if a legacy copy
    /// parses — silently falling back would let a save overwrite
    /// the corrupt bytes nobody has looked at yet.
    fn read_disk_record(&self, record: &AgentRecord) -> Result<DiskRecord> {
        match self.read_file(&self.path_for(record))? {
            DiskRecord::Missing => self.read_file(&self.legacy_path_for(record)),
            present_or_corrupt => Ok(present_or_corrupt),
        }
    }

    fn corrupt_error(&self, id: &str, path: PathBuf, reason: String) -> AgentsError {
        self.mark_corrupt(id);
        AgentsError::AgentRecordCorrupt {
            id: id.to_string(),
            path: path.display().to_string(),
            reason,
        }
    }

    fn conflict(&self, disk: AgentRecord) -> AgentsError {
        let id = disk.id.clone();
        let baseline = Some(record_json(&disk));
        self.set_shard(disk, baseline);
        AgentsError::Other(format!(
            "agent '{id}' changed on disk in another process; \
             local copy refreshed, retry the operation"
        ))
    }

    /// Insert a new record (fails if the id already exists) and persist it.
    pub fn insert(&self, record: AgentRecord) -> Result<AgentRecord> {
        self.insert_gated(record, None)
    }

    /// Records counting toward the agent cap: every shard
    /// (archived included — see [`AgentAdmissionLimits`])
    /// plus in-flight reservations whose shard has not
    /// landed yet.
    fn admitted_count(state: &RegistryState) -> usize {
        state.shards.len()
            + state
                .pending_inserts
                .keys()
                .filter(|id| !state.shards.contains_key(*id))
                .count()
    }

    /// Parent id of `id` as admission sees it: the shard's
    /// label, else an in-flight reservation's parent, else
    /// `None` (a parent label naming no record ends the
    /// chain — the parent may live on another host).
    fn admission_parent(state: &RegistryState, id: &str) -> Option<String> {
        if let Some(shard) = state.shards.get(id) {
            return shard
                .lock()
                .expect("agent shard lock poisoned")
                .record
                .parent_agent_id()
                .map(str::to_string);
        }
        state.pending_inserts.get(id).cloned().flatten()
    }

    /// Depth of `id` (root = 0) by walking parent labels.
    /// Stops early once past `max_depth` (the caller only
    /// needs the comparison); a label cycle refuses
    /// `InvalidConfig` like the archive cascade, instead
    /// of walking forever.
    fn admission_depth(state: &RegistryState, id: &str, max_depth: usize) -> Result<usize> {
        let mut depth = 0usize;
        let mut current = id.to_string();
        let mut seen: HashSet<String> = HashSet::new();
        loop {
            if !seen.insert(current.clone()) {
                return Err(AgentsError::InvalidConfig(format!(
                    "agent parent cycle detected at '{current}'; \
                     refusing to create a child under a cyclic ancestry"
                )));
            }
            match Self::admission_parent(state, &current) {
                None => return Ok(depth),
                Some(parent) => {
                    depth += 1;
                    if depth > max_depth {
                        return Ok(depth);
                    }
                    current = parent;
                }
            }
        }
    }

    /// Admission checks for a would-be record with parent
    /// `parent`, against the state as locked. Shared by
    /// the reservation and the non-reserving preflight.
    fn check_admission_locked(
        state: &RegistryState,
        parent: Option<&str>,
        limits: &AgentAdmissionLimits,
    ) -> Result<()> {
        if Self::admitted_count(state) >= limits.max_agents {
            return Err(AgentsError::ResourceLimit(format!(
                "agent limit ({}) reached: delete an agent before creating another",
                limits.max_agents
            )));
        }
        let Some(parent) = parent else {
            return Ok(());
        };
        // Live children: non-archived shards labelled with
        // this parent, plus reservations for it whose shard
        // has not landed (a landed one counts via its shard).
        let mut children = state
            .pending_inserts
            .iter()
            .filter(|(id, pending_parent)| {
                pending_parent.as_deref() == Some(parent) && !state.shards.contains_key(*id)
            })
            .count();
        for shard in state.shards.values() {
            let shard = shard.lock().expect("agent shard lock poisoned");
            if !shard.record.is_archived() && shard.record.parent_agent_id() == Some(parent) {
                children += 1;
            }
        }
        if children >= limits.max_children_per_parent {
            return Err(AgentsError::ResourceLimit(format!(
                "child limit ({}) reached for parent agent '{parent}': \
                 archive or delete a child before spawning another",
                limits.max_children_per_parent
            )));
        }
        let depth = Self::admission_depth(state, parent, limits.max_spawn_depth)? + 1;
        if depth > limits.max_spawn_depth {
            return Err(AgentsError::ResourceLimit(format!(
                "spawn depth limit ({}) reached: agent under '{parent}' \
                 would be depth {depth}",
                limits.max_spawn_depth
            )));
        }
        Ok(())
    }

    /// Non-reserving admission preflight for a would-be
    /// record with parent `parent`: the same refusals
    /// [`Self::insert_admitted_gated`] makes, without
    /// holding a slot. For callers with expensive work
    /// before the insert (fork's timeline copy) to fail
    /// fast; the insert re-checks authoritatively.
    pub fn check_admission(
        &self,
        parent: Option<&str>,
        limits: &AgentAdmissionLimits,
    ) -> Result<()> {
        let state = self
            .state
            .read()
            .expect("agent registry state lock poisoned");
        Self::check_admission_locked(&state, parent, limits)
    }

    /// [`Self::insert_gated`] with admission: the cap
    /// checks and the slot reservation happen atomically
    /// under the state lock, the reservation is held
    /// across the flock wait + persist, and released when
    /// the insert settles either way. Per-key creation
    /// locks do not serialize different keys, so this
    /// reservation — not the creation lock — is what
    /// admits exactly one of N concurrent creates at the
    /// boundary. A refusal persists nothing.
    pub fn insert_admitted_gated(
        &self,
        record: AgentRecord,
        guard: Option<&CommitGuard>,
        limits: &AgentAdmissionLimits,
    ) -> Result<AgentRecord> {
        let id = record.id.clone();
        {
            let mut state = self
                .state
                .write()
                .expect("agent registry state lock poisoned");
            if state.shards.contains_key(&id) || state.pending_inserts.contains_key(&id) {
                return Err(AgentsError::AgentAlreadyExists(id));
            }
            Self::check_admission_locked(&state, record.parent_agent_id(), limits)?;
            state
                .pending_inserts
                .insert(id.clone(), record.parent_agent_id().map(str::to_string));
        }
        let result = self.insert_gated(record, guard);
        self.state
            .write()
            .expect("agent registry state lock poisoned")
            .pending_inserts
            .remove(&id);
        result
    }

    /// [`Self::insert`] with a commit guard claimed inside
    /// the per-record flock, after the disk exists/corrupt
    /// checks and immediately before the persist: a session
    /// evicted/attenuated, or a handler aborted, while the
    /// create queued on the flock (up to 10s) inserts
    /// nothing (`permission_denied`) instead of committing
    /// the record after eviction. `None` is the unguarded
    /// local/CLI/MCP path.
    pub fn insert_gated(
        &self,
        mut record: AgentRecord,
        guard: Option<&CommitGuard>,
    ) -> Result<AgentRecord> {
        let lock = self.id_lock(&record.id);
        let _id_guard = lock.lock().expect("agent id lock poisoned");
        if self.shard(&record.id).is_some() {
            return Err(AgentsError::AgentAlreadyExists(record.id.clone()));
        }
        let _lock = self.record_lock(&record)?;
        match self.read_disk_record(&record)? {
            DiskRecord::Present(disk) => {
                let disk = *disk;
                let id = disk.id.clone();
                let baseline = Some(record_json(&disk));
                self.set_shard(disk, baseline);
                return Err(AgentsError::AgentAlreadyExists(id));
            }
            // Never overwrite a corrupt record with a fresh one:
            // its bytes may be the only copy of that agent.
            DiskRecord::Corrupt { path, reason } => {
                return Err(self.corrupt_error(&record.id.clone(), path, reason));
            }
            DiskRecord::Missing => {}
        }
        claim_guard(guard)?;
        record.touch();
        self.persist(&record)?;
        self.unmark_corrupt(&record.id);
        let baseline = Some(record_json(&record));
        self.set_shard(record.clone(), baseline);
        Ok(record)
    }

    /// Persist an already-known record after mutation. Refuses
    /// (and refreshes memory) when another process changed the
    /// record since this instance loaded it. A record deleted on
    /// disk is `AgentNotFound` and leaves memory; a record
    /// corrupt on disk is [`AgentsError::AgentRecordCorrupt`],
    /// keeps the in-memory copy, and is never overwritten — the
    /// two must not be conflated, or one bad write blanks the
    /// agent everywhere.
    pub fn save(&self, record: &AgentRecord) -> Result<()> {
        self.save_gated(record, None)
    }

    /// Number of `save_gated` attempts so far (test seam; see
    /// the `save_attempts` field).
    #[cfg(test)]
    pub(crate) fn save_attempts(&self) -> usize {
        self.save_attempts.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// [`Self::save`] with a commit guard claimed inside the
    /// per-record flock, after the disk conflict/corrupt/
    /// deleted checks and immediately before the persist:
    /// a session evicted/attenuated, or a handler aborted,
    /// while this save queued on the flock (up to 10s)
    /// persists nothing (`permission_denied`) and memory
    /// rolls back to the durable baseline, exactly as on a
    /// persist failure — callers that mutated a clone leave
    /// the in-memory record untouched either way. `None` is
    /// the unguarded local/CLI/MCP path.
    ///
    /// Same-id saves serialize on the id lock. A save whose
    /// record predates the durable record (a concurrent
    /// same-id save landed first with a newer `updated_at`)
    /// conflicts and refreshes instead of overwriting the
    /// newer commit with its stale copy.
    pub fn save_gated(&self, record: &AgentRecord, guard: Option<&CommitGuard>) -> Result<()> {
        let lock = self.id_lock(&record.id);
        let _id_guard = lock.lock().expect("agent id lock poisoned");
        self.save_locked(record, guard)
    }

    /// Atomic per-id read-modify-write: clone the committed
    /// record, mutate it, and save it, all under the id
    /// lock, so a concurrent same-id save cannot land
    /// between the clone and the save and be overwritten by
    /// the stale clone (the failure mode sharding would
    /// otherwise open versus the old global lock). The
    /// mutation reports whether it changed anything; an
    /// unchanged record saves nothing. `after_save` runs
    /// under the id lock after a successful save, for
    /// publish-after-save ordering. Returns the record as
    /// saved (or as read, when unchanged) and whether a
    /// save landed.
    pub fn update_gated(
        &self,
        id: &str,
        guard: Option<&CommitGuard>,
        mutate: impl FnOnce(&mut AgentRecord) -> Result<bool>,
        after_save: impl FnOnce(&AgentRecord),
    ) -> Result<(AgentRecord, bool)> {
        let lock = self.id_lock(id);
        let _id_guard = lock.lock().expect("agent id lock poisoned");
        let mut record = self
            .get(id)
            .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        if !mutate(&mut record)? {
            return Ok((record, false));
        }
        self.save_locked(&record, guard)?;
        after_save(&record);
        Ok((record, true))
    }

    /// [`Self::save_gated`] body with the id lock already
    /// held by the caller.
    fn save_locked(&self, record: &AgentRecord, guard: Option<&CommitGuard>) -> Result<()> {
        #[cfg(test)]
        self.save_attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let Some(shard) = self.shard(&record.id) else {
            return Err(AgentsError::AgentNotFound(record.id.clone()));
        };
        let baseline = shard
            .lock()
            .expect("agent shard lock poisoned")
            .baseline
            .clone();
        let _lock = self.record_lock(record)?;
        match self.read_disk_record(record)? {
            DiskRecord::Present(disk) => {
                let disk = *disk;
                let disk_json = record_json(&disk);
                let record_json_value = record_json(record);
                let stale = record.updated_at < disk.updated_at;
                if disk_json != record_json_value
                    && (baseline.as_ref() != Some(&disk_json) || stale)
                {
                    return Err(self.conflict(disk));
                }
            }
            DiskRecord::Corrupt { path, reason } => {
                return Err(self.corrupt_error(&record.id.clone(), path, reason));
            }
            DiskRecord::Missing if baseline.is_some() => {
                // Deleted by another process: do not resurrect.
                self.remove_shard(&record.id);
                self.unmark_corrupt(&record.id);
                return Err(AgentsError::AgentNotFound(record.id.clone()));
            }
            DiskRecord::Missing => {}
        }
        // Claim inside the flock. A refusal restores the
        // in-memory entry to the durable baseline (a caller
        // that mutated a clone never touched it, but the
        // restore keeps the invariant explicit).
        if let Err(e) = claim_guard(guard) {
            self.rollback_to_baseline(&record.id, &baseline);
            return Err(e);
        }
        if let Err(e) = self.persist(record) {
            // Roll memory back to the last durable baseline:
            // leaving a mutated copy would ack-on-retry a
            // change that never landed.
            self.rollback_to_baseline(&record.id, &baseline);
            return Err(e);
        }
        self.unmark_corrupt(&record.id);
        let new_baseline = Some(record_json(record));
        self.set_shard(record.clone(), new_baseline);
        Ok(())
    }

    fn rollback_to_baseline(&self, id: &str, baseline: &Option<serde_json::Value>) {
        match baseline
            .as_ref()
            .and_then(|json| serde_json::from_value::<AgentRecord>(json.clone()).ok())
        {
            Some(baseline_record) => {
                self.set_shard(baseline_record, baseline.clone());
            }
            None => {
                self.remove_shard(id);
            }
        }
    }

    /// Remove a record entirely (delete). Archive is preferred; see
    /// [`crate::session`] and the orchestrator's `archive_agent`.
    /// Refuses when another process changed the record meanwhile.
    /// An explicit delete also removes a corrupt record file —
    /// that is the operator's cleanup path — and the files go
    /// before the in-memory entry, so a failed removal leaves
    /// the agent fully present instead of memory-gone/file-left.
    pub fn remove(&self, id: &str) -> Result<AgentRecord> {
        self.remove_gated(id, None)
    }

    /// [`Self::remove`] with a commit guard claimed inside
    /// the per-record flock, after the disk conflict check
    /// and immediately before the files are unlinked: a
    /// session evicted/attenuated, or a handler aborted,
    /// while the delete queued on the operation lock or the
    /// flock removes nothing (`permission_denied`) and the
    /// agent stays intact. Once claimed, the caller's
    /// detached unit owns the teardown that follows.
    pub fn remove_gated(&self, id: &str, guard: Option<&CommitGuard>) -> Result<AgentRecord> {
        let lock = self.id_lock(id);
        let _id_guard = lock.lock().expect("agent id lock poisoned");
        let record = self
            .get(id)
            .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        let baseline = self.shard(id).and_then(|shard| {
            shard
                .lock()
                .expect("agent shard lock poisoned")
                .baseline
                .clone()
        });
        let _lock = self.record_lock(&record)?;
        if let DiskRecord::Present(disk) = self.read_disk_record(&record)? {
            if baseline.as_ref() != Some(&record_json(&disk)) {
                return Err(self.conflict(*disk));
            }
        }
        claim_guard(guard)?;
        for path in [self.path_for(&record), self.legacy_path_for(&record)] {
            match agents_fs::atomic_file::remove_file_durable(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        self.remove_shard(id);
        self.unmark_corrupt(id);
        Ok(record)
    }

    pub fn path_for(&self, record: &AgentRecord) -> PathBuf {
        self.root
            .join(project_dir_name_from_cwd(&record.cwd))
            .join(format!("{}.json", record.id))
    }

    fn legacy_path_for(&self, record: &AgentRecord) -> PathBuf {
        self.root
            .join(legacy_project_dir_name_from_cwd(&record.cwd))
            .join(format!("{}.json", record.id))
    }

    fn persist(&self, record: &AgentRecord) -> Result<()> {
        let path = self.path_for(record);
        if let Some(parent) = path.parent() {
            agents_fs::ensure_private_dir(parent)?;
        }
        write_json_atomic(&path, record)
    }
}

// COMPAT(projectDirName): added in v0.1, remove after 2027-06-01.
// The pre-convergence core copy of the directory derivation, kept
// only so `load_from_disk` can find and migrate record files it
// wrote for Windows/UNC cwds (`C--work-app` instead of the kernel
// contract's `C-work-app`). Never use for new writes.
fn legacy_project_dir_name_from_cwd(cwd: &str) -> String {
    let mut s = cwd.replace('\\', "/");
    if s.len() >= 2 && s.as_bytes()[1] == b':' && s.as_bytes()[0].is_ascii_alphabetic() {
        let drive = s.as_bytes()[0] as char;
        s = format!("{}-{}", drive, &s[2..]);
    }
    while let Some(stripped) = s.strip_prefix('/') {
        s = stripped.to_string();
    }
    let name = s.replace('/', "-");
    if name.is_empty() {
        return "root".to_string();
    }
    // The legacy derivation returned "."/".." for dot cwds, so
    // the legacy path escaped the agents root (read, migrate,
    // and delete all followed it). A dot-unsafe or over-cap
    // legacy name can only be that trap — no record was ever
    // legitimately stored under it inside the root — so fall
    // back to the canonical (capped, dot-safe) name, making the
    // legacy path identical to the canonical one.
    if name.bytes().all(|b| b == b'.')
        || name.ends_with('.')
        || name.ends_with(' ')
        || name.len() > agents_fs::project_dir_name::MAX_PROJECT_DIR_NAME_BYTES
    {
        return project_dir_name_from_cwd(cwd);
    }
    name
}

/// Write JSON atomically: temp file in the target directory, then rename.
///
/// Single implementation lives in `agents-fs::atomic_file`
/// (contract-tested port of `writeJsonFileAtomic`); this wrapper only
/// preserves the core error type for serialization failures. The kernel
/// temp name carries pid + counter entropy (the previous core copy used
/// pid only, so concurrent same-process writes to one file collided)
/// and rename retries on Windows sharing violations.
pub fn write_json_atomic<T: serde::Serialize>(path: &Path, value: &T) -> Result<()> {
    write_json_atomic_capped(path, value, crate::MAX_STATE_FILE_BYTES)
}

/// [`write_json_atomic`] with an explicit cap matching the
/// reader's cap for that file. State readers cap at
/// [`crate::MAX_STATE_FILE_BYTES`]; writing past it would
/// produce a file the next start skips/refuses — accepted
/// now, silently lost on restart. Refuse at write time with
/// the limit named, leaving the previous file untouched.
pub fn write_json_atomic_capped<T: serde::Serialize>(
    path: &Path,
    value: &T,
    cap: u64,
) -> Result<()> {
    if path.parent().is_none() {
        return Err(AgentsError::storage("path has no parent directory"));
    }
    let text = serde_json::to_string_pretty(value)?;
    if text.len() as u64 > cap {
        return Err(AgentsError::storage(format!(
            "{} would be {} bytes, over the {cap} byte state-file limit; not written",
            path.display(),
            text.len()
        )));
    }
    // Records (agent/project/workspace/schedule/config) are private:
    // temp file is 0600 from creation, rename preserves it.
    agents_fs::atomic_file::write_file_atomic_private(path, text.as_bytes())?;
    Ok(())
}

fn record_json(record: &AgentRecord) -> serde_json::Value {
    serde_json::to_value(record).unwrap_or(serde_json::Value::Null)
}

/// Directory listing that tolerates concurrent deletion: the
/// directory itself, an entry, or an entry's file type vanishing
/// mid-listing (`NotFound`) skips that piece instead of failing
/// the whole registry load. Other IO errors propagate.
fn list_entries(path: &Path, want_dir: bool) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    let entries = match std::fs::read_dir(path) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if file_type.is_dir() == want_dir && (want_dir || file_type.is_file()) {
            out.push(entry.path());
        }
    }
    out.sort();
    Ok(out)
}

fn list_dirs(path: &Path) -> Result<Vec<PathBuf>> {
    list_entries(path, true)
}

fn list_files(path: &Path) -> Result<Vec<PathBuf>> {
    list_entries(path, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::AgentStatus;

    fn tmp_home() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn write_json_atomic_refuses_over_state_cap_and_preserves_previous() {
        let dir = tmp_home();
        let path = dir.path().join("state.json");
        write_json_atomic(&path, &serde_json::json!({"ok": true})).unwrap();
        let before = std::fs::read(&path).unwrap();
        let big = serde_json::json!({ "blob": "x".repeat(crate::MAX_STATE_FILE_BYTES as usize) });
        let err = write_json_atomic(&path, &big).unwrap_err();
        assert!(err.to_string().contains("state-file limit"), "{err}");
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "previous file untouched"
        );
        // Explicit larger cap (label transaction) still writes.
        write_json_atomic_capped(&path, &big, 4 * crate::MAX_STATE_FILE_BYTES).unwrap();
    }

    #[test]
    fn insert_list_and_reload_round_trip() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let rec = AgentRecord::new("a1".into(), "codex".into(), "/tmp/work".into());
        reg.insert(rec).unwrap();
        assert_eq!(reg.list(false, false).len(), 1);

        let reg2 = AgentRegistry::new(dir.path());
        assert_eq!(reg2.load_from_disk().unwrap(), 1);
        let loaded = reg2.get("a1").unwrap();
        assert_eq!(loaded.provider, "codex");
        assert_eq!(loaded.last_status, AgentStatus::Initializing);
        // file lives under the sanitized cwd directory
        assert!(reg2.path_for(&loaded).ends_with("agents/tmp-work/a1.json"));
    }

    #[test]
    fn list_order_is_updated_desc_then_id() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let stamp = AgentRecord::new("seed".into(), "mock".into(), "/tmp/work".into()).updated_at;
        // Insert in reverse id order with one shared updated_at:
        // listing must not follow insertion/HashMap order.
        for id in ["c-agent", "b-agent", "a-agent"] {
            let mut rec = AgentRecord::new(id.into(), "mock".into(), "/tmp/work".into());
            rec.updated_at = stamp;
            rec.workspace_id = Some("ws-1".into());
            rec.labels
                .insert("agents.parent-agent-id".into(), "parent-1".into());
            reg.insert(rec).unwrap();
        }
        // Newer updated_at still wins over id order.
        let mut newer = AgentRecord::new("z-agent".into(), "mock".into(), "/tmp/work".into());
        newer.updated_at = stamp + chrono::Duration::seconds(60);
        newer.workspace_id = Some("ws-1".into());
        newer
            .labels
            .insert("agents.parent-agent-id".into(), "parent-1".into());
        reg.insert(newer).unwrap();

        let ids =
            |records: Vec<AgentRecord>| records.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
        let expected = vec![
            "z-agent".to_string(),
            "a-agent".to_string(),
            "b-agent".to_string(),
            "c-agent".to_string(),
        ];
        assert_eq!(ids(reg.list(false, false)), expected);
        assert_eq!(ids(reg.list_for_workspace("ws-1")), expected);
        assert_eq!(ids(reg.children_of("parent-1")), expected);
    }

    #[test]
    fn children_map_matches_children_of_and_excludes_archived() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let stamp = AgentRecord::new("seed".into(), "mock".into(), "/tmp/work".into()).updated_at;
        for (id, parent, archived) in [
            ("b-child", "parent-1", false),
            ("a-child", "parent-1", false),
            ("gone-child", "parent-1", true),
            ("grandchild", "a-child", false),
            ("root", "parent-2", false),
        ] {
            let mut rec = AgentRecord::new(id.into(), "mock".into(), "/tmp/work".into());
            rec.updated_at = stamp;
            rec.labels
                .insert("agents.parent-agent-id".into(), parent.into());
            if archived {
                rec.archived_at = Some(stamp);
            }
            reg.insert(rec).unwrap();
        }
        let map = reg.children_map();
        let ids =
            |records: &[AgentRecord]| records.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
        // Same order/filtering as children_of per parent; the
        // archived child is absent, its would-be siblings stay.
        assert_eq!(ids(&map["parent-1"]), ids(&reg.children_of("parent-1")));
        assert_eq!(ids(&map["parent-1"]), vec!["a-child", "b-child"]);
        assert_eq!(ids(&map["a-child"]), vec!["grandchild"]);
        assert_eq!(ids(&map["parent-2"]), vec!["root"]);
        assert!(!map.contains_key("gone-child"));
    }

    #[test]
    fn mismatched_stem_quarantined_and_duplicate_twin_renamed() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let rec = reg
            .insert(AgentRecord::new(
                "a1".into(),
                "codex".into(),
                "/tmp/work".into(),
            ))
            .unwrap();
        // Unknown field from a newer build survives load/save.
        let canonical = reg.path_for(&rec);
        let mut value: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&canonical).unwrap()).unwrap();
        value["futureField"] = serde_json::json!({"x": 1});
        std::fs::write(&canonical, serde_json::to_string_pretty(&value).unwrap()).unwrap();
        // Duplicate twin in another cwd dir + mismatched stem.
        let twin_dir = dir.path().join("agents").join("other-dir");
        std::fs::create_dir_all(&twin_dir).unwrap();
        std::fs::copy(&canonical, twin_dir.join("a1.json")).unwrap();
        std::fs::copy(&canonical, twin_dir.join("zz.json")).unwrap();

        let reg2 = AgentRegistry::new(dir.path());
        assert_eq!(reg2.load_from_disk().unwrap(), 1);
        assert_eq!(
            reg2.get("a1").unwrap().extra["futureField"],
            serde_json::json!({"x": 1})
        );
        assert!(reg2.get("zz").is_none());
        assert!(!twin_dir.join("a1.json").exists(), "twin quarantined");
        assert!(twin_dir.join("a1.json.duplicate").exists());
        assert!(twin_dir.join("zz.json").exists(), "mismatch preserved");
        // Save round-trips the unknown field.
        let snapshot = reg2.get("a1").unwrap();
        reg2.save(&snapshot).unwrap();
        let saved: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&canonical).unwrap()).unwrap();
        assert_eq!(saved["futureField"], serde_json::json!({"x": 1}));
    }

    #[test]
    fn duplicate_insert_rejected() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let rec = AgentRecord::new("a1".into(), "claude".into(), "/tmp/w".into());
        reg.insert(rec.clone()).unwrap();
        assert!(matches!(
            reg.insert(rec),
            Err(AgentsError::AgentAlreadyExists(_))
        ));
    }

    #[test]
    fn stale_save_conflicts_and_refreshes_instead_of_clobbering() {
        let dir = tmp_home();
        let daemon = AgentRegistry::new(dir.path());
        let rec = daemon
            .insert(AgentRecord::new(
                "a1".into(),
                "codex".into(),
                "/tmp/w".into(),
            ))
            .unwrap();
        let cli = AgentRegistry::new(dir.path());
        cli.load_from_disk_without_migration().unwrap();

        // Daemon updates the record; stale CLI save must refuse
        // and refresh, not overwrite the daemon's change.
        let mut daemon_rec = rec.clone();
        daemon_rec.title = Some("daemon".into());
        daemon.save(&daemon_rec).unwrap();
        let mut cli_rec = cli.get("a1").unwrap();
        cli_rec.title = Some("cli".into());
        let err = cli.save(&cli_rec).unwrap_err();
        assert!(err.to_string().contains("changed on disk"), "{err}");
        assert_eq!(cli.get("a1").unwrap().title.as_deref(), Some("daemon"));
        // Retry on the refreshed copy succeeds.
        let mut retry = cli.get("a1").unwrap();
        retry.title = Some("cli".into());
        cli.save(&retry).unwrap();
        let check = AgentRegistry::new(dir.path());
        check.load_from_disk_without_migration().unwrap();
        assert_eq!(check.get("a1").unwrap().title.as_deref(), Some("cli"));

        // Remove with a stale baseline also refuses; insert of
        // an id another process created is AlreadyExists even
        // when this instance never loaded it.
        let stale = AgentRegistry::new(dir.path());
        stale.load_from_disk_without_migration().unwrap();
        let mut newer = check.get("a1").unwrap();
        newer.title = Some("newer".into());
        check.save(&newer).unwrap();
        assert!(stale.remove("a1").is_err());
        assert_eq!(stale.get("a1").unwrap().title.as_deref(), Some("newer"));
        let blind = AgentRegistry::new(dir.path());
        assert!(matches!(
            blind.insert(AgentRecord::new("a1".into(), "x".into(), "/tmp/w".into())),
            Err(AgentsError::AgentAlreadyExists(_))
        ));
    }

    #[test]
    fn archived_and_background_filtered_by_default() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let mut a = AgentRecord::new("a1".into(), "claude".into(), "/tmp/w".into());
        reg.insert(a.clone()).unwrap();
        a.id = "a2".into();
        a.background = Some(true);
        reg.insert(a.clone()).unwrap();
        a.id = "a3".into();
        a.background = None;
        a.archived_at = Some(chrono::Utc::now());
        reg.insert(a).unwrap();
        assert_eq!(reg.list(false, false).len(), 1);
        assert_eq!(reg.list(true, true).len(), 3);
        assert_eq!(reg.list(false, true).len(), 2);
    }

    #[test]
    fn legacy_named_record_file_migrates_on_load() {
        let dir = tmp_home();
        // Record written by the pre-convergence naming for a
        // Windows cwd: agents/C--work-app/a1.json.
        let legacy_dir = dir.path().join("agents").join("C--work-app");
        std::fs::create_dir_all(&legacy_dir).unwrap();
        let record = AgentRecord::new("a1".into(), "codex".into(), r"C:\work\app".into());
        std::fs::write(
            legacy_dir.join("a1.json"),
            serde_json::to_string_pretty(&record).unwrap(),
        )
        .unwrap();

        let reg = AgentRegistry::new(dir.path());
        assert_eq!(reg.load_from_disk().unwrap(), 1);
        let canonical = dir.path().join("agents").join("C-work-app").join("a1.json");
        assert!(canonical.exists(), "record migrated to canonical path");
        assert!(!legacy_dir.join("a1.json").exists(), "legacy file moved");
        assert_eq!(reg.path_for(&reg.get("a1").unwrap()), canonical);

        // A stale legacy duplicate next to the canonical file is
        // removed on load and never wins over the canonical record.
        let mut stale = record.clone();
        stale.provider = "stale-provider".into();
        std::fs::write(
            legacy_dir.join("a1.json"),
            serde_json::to_string_pretty(&stale).unwrap(),
        )
        .unwrap();
        let reg2 = AgentRegistry::new(dir.path());
        assert_eq!(reg2.load_from_disk().unwrap(), 1);
        assert_eq!(reg2.get("a1").unwrap().provider, "codex");
        assert!(!legacy_dir.join("a1.json").exists(), "duplicate removed");
    }

    #[test]
    fn corrupt_file_is_skipped_not_fatal() {
        let dir = tmp_home();
        let agents = dir.path().join("agents").join("tmp-w");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(agents.join("bad.json"), "{not json").unwrap();
        let reg = AgentRegistry::new(dir.path());
        assert_eq!(reg.load_from_disk().unwrap(), 0);
        assert!(reg.is_corrupt("bad"));
    }

    #[test]
    fn corrupt_record_never_tombstones_on_merge_and_save_names_corrupt() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let record = reg
            .insert(AgentRecord::new(
                "a1".into(),
                "codex".into(),
                "/tmp/w".into(),
            ))
            .unwrap();
        let path = reg.path_for(&record);
        // Another process (or a torn write) corrupts the record.
        std::fs::write(&path, "{not json").unwrap();

        // Merge must not tombstone it: corrupt is not deleted.
        let (added, updated, removed) = reg.merge_from_disk(&HashSet::new()).unwrap();
        assert!(added.is_empty() && updated.is_empty());
        assert!(removed.is_empty(), "corrupt record tombstoned: {removed:?}");
        assert!(reg.get("a1").is_some(), "in-memory record kept");

        // Save refuses as corrupt — not NotFound — keeps memory,
        // and leaves the corrupt bytes untouched.
        let mut edited = record.clone();
        edited.title = Some("new".into());
        let err = reg.save(&edited).unwrap_err();
        assert!(
            matches!(err, AgentsError::AgentRecordCorrupt { ref id, .. } if id == "a1"),
            "{err:?}"
        );
        assert!(err.to_string().contains("corrupt"), "{err}");
        assert!(reg.get("a1").is_some());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{not json");

        // Repair the file: the same save now succeeds.
        std::fs::write(&path, serde_json::to_string_pretty(&record).unwrap()).unwrap();
        reg.save(&edited).unwrap();
        assert_eq!(reg.get("a1").unwrap().title.as_deref(), Some("new"));

        // Contrast: a genuinely deleted record still tombstones
        // on merge and save reports NotFound.
        std::fs::remove_file(&path).unwrap();
        let err = reg.save(&edited).unwrap_err();
        assert!(matches!(err, AgentsError::AgentNotFound(_)), "{err:?}");
        assert!(reg.get("a1").is_none());
    }

    #[test]
    fn insert_refuses_to_overwrite_corrupt_record() {
        let dir = tmp_home();
        let agents = dir.path().join("agents").join("tmp-w");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(agents.join("a1.json"), "{not json").unwrap();
        let reg = AgentRegistry::new(dir.path());
        let err = reg
            .insert(AgentRecord::new(
                "a1".into(),
                "codex".into(),
                "/tmp/w".into(),
            ))
            .unwrap_err();
        assert!(
            matches!(err, AgentsError::AgentRecordCorrupt { .. }),
            "{err:?}"
        );
        assert_eq!(
            std::fs::read_to_string(agents.join("a1.json")).unwrap(),
            "{not json",
            "corrupt bytes preserved"
        );
    }

    #[test]
    fn load_tolerates_files_deleted_mid_listing() {
        // The pieces a concurrent delete can hit: the directory
        // is gone before listing, and a listed file is gone
        // before reading. Both classify Missing, never error.
        let dir = tmp_home();
        let gone_dir = dir.path().join("agents").join("gone");
        assert!(list_files(&gone_dir).unwrap().is_empty());
        assert!(list_dirs(&gone_dir).unwrap().is_empty());
        let reg = AgentRegistry::new(dir.path());
        assert!(matches!(
            reg.read_file(&gone_dir.join("a1.json")).unwrap(),
            DiskRecord::Missing
        ));
        // And a whole load over a vanished root is empty, while
        // a corrupt sibling still loads the healthy records.
        let agents = dir.path().join("agents").join("tmp-w");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(agents.join("bad.json"), "{not json").unwrap();
        let reg = AgentRegistry::new(dir.path());
        reg.insert(AgentRecord::new(
            "a1".into(),
            "codex".into(),
            "/tmp/w".into(),
        ))
        .unwrap();
        let reg2 = AgentRegistry::new(dir.path());
        assert_eq!(reg2.load_from_disk_without_migration().unwrap(), 1);
        assert!(reg2.get("a1").is_some());
        assert!(reg2.is_corrupt("bad"));
    }

    #[test]
    fn dot_cwd_records_stay_inside_agents_root_and_empty_id_never_loads() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        // cwd ".." previously derived the directory name "..":
        // the record landed in the home root, outside agents/.
        let rec = reg
            .insert(AgentRecord::new("a1".into(), "codex".into(), "..".into()))
            .unwrap();
        let path = reg.path_for(&rec);
        assert!(path.starts_with(dir.path().join("agents")), "{path:?}");
        assert!(path.exists());
        assert!(!dir.path().join("a1.json").exists());
        // An empty-id record file is quarantined, never loaded
        // under "" (and "" never enters corrupt_ids either).
        let agents = dir.path().join("agents").join("tmp-w");
        std::fs::create_dir_all(&agents).unwrap();
        let empty = AgentRecord::new(String::new(), "codex".into(), "/tmp/w".into());
        std::fs::write(
            agents.join("empty.json"),
            serde_json::to_string(&empty).unwrap(),
        )
        .unwrap();
        let reg2 = AgentRegistry::new(dir.path());
        assert_eq!(reg2.load_from_disk_without_migration().unwrap(), 1);
        assert!(reg2.get("").is_none());
        assert!(!reg2.is_corrupt(""));
    }

    /// Loop 59 H1: a commit landing while a merge scan is in
    /// flight is never lost, clobbered, or resurrected by
    /// the scan's apply. The scan/apply split makes the
    /// interleave deterministic: scan first, commit, apply.
    #[test]
    fn merge_apply_never_clobbers_or_resurrects_mid_scan_commits() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let kept = reg
            .insert(AgentRecord::new(
                "kept".into(),
                "codex".into(),
                "/tmp/w".into(),
            ))
            .unwrap();
        reg.insert(AgentRecord::new(
            "removed".into(),
            "codex".into(),
            "/tmp/w".into(),
        ))
        .unwrap();

        // Scan captures the pre-commit disk state.
        let scan = reg.scan_disk().unwrap();

        // Mid-scan commits: update one record, remove
        // another, insert a third.
        let mut edited = kept.clone();
        edited.title = Some("mid-scan".into());
        edited.touch();
        reg.save(&edited).unwrap();
        reg.remove("removed").unwrap();
        reg.insert(AgentRecord::new(
            "inserted".into(),
            "codex".into(),
            "/tmp/w".into(),
        ))
        .unwrap();

        // The stale scan apply must skip all three ids.
        let (added, updated, removed) = reg.apply_merge(scan, &HashSet::new());
        assert!(added.is_empty(), "stale scan added: {added:?}");
        assert!(updated.is_empty(), "stale scan updated: {updated:?}");
        assert!(removed.is_empty(), "stale scan removed: {removed:?}");
        assert_eq!(
            reg.get("kept").unwrap().title.as_deref(),
            Some("mid-scan"),
            "mid-scan commit clobbered by stale scan"
        );
        assert!(reg.get("removed").is_none(), "removed id resurrected");
        assert!(reg.get("inserted").is_some(), "mid-scan insert tombstoned");

        // The next merge converges on the committed state.
        let (added, updated, removed) = reg.merge_from_disk(&HashSet::new()).unwrap();
        assert!(added.is_empty() && updated.is_empty() && removed.is_empty());
        assert_eq!(reg.get("kept").unwrap().title.as_deref(), Some("mid-scan"));
    }

    /// Loop 59 H1: merge still picks up external create,
    /// update, and delete when nothing local races it, and
    /// a live id is never clobbered.
    #[test]
    fn merge_picks_up_external_create_update_delete_and_spares_live() {
        let dir = tmp_home();
        let reg = AgentRegistry::new(dir.path());
        let mine = reg
            .insert(AgentRecord::new(
                "mine".into(),
                "codex".into(),
                "/tmp/w".into(),
            ))
            .unwrap();
        reg.insert(AgentRecord::new(
            "live".into(),
            "codex".into(),
            "/tmp/w".into(),
        ))
        .unwrap();

        let external = AgentRegistry::new(dir.path());
        external.load_from_disk_without_migration().unwrap();
        external
            .insert(AgentRecord::new(
                "external".into(),
                "mock".into(),
                "/tmp/w".into(),
            ))
            .unwrap();
        let mut edited = mine.clone();
        edited.title = Some("external edit".into());
        edited.touch();
        external.save(&edited).unwrap();
        let mut live_edit = external.get("live").unwrap();
        live_edit.title = Some("must not clobber".into());
        live_edit.touch();
        external.save(&live_edit).unwrap();

        let live: HashSet<String> = ["live".to_string()].into_iter().collect();
        let (added, updated, removed) = reg.merge_from_disk(&live).unwrap();
        assert_eq!(added, vec!["external".to_string()]);
        assert_eq!(updated, vec!["mine".to_string()]);
        assert!(removed.is_empty());
        assert_eq!(
            reg.get("mine").unwrap().title.as_deref(),
            Some("external edit")
        );
        assert_eq!(reg.get("live").unwrap().title, None, "live id clobbered");

        external.remove("external").unwrap();
        let (_, _, removed) = reg.merge_from_disk(&live).unwrap();
        assert_eq!(removed, vec!["external".to_string()]);
        assert!(reg.get("external").is_none());
    }

    /// Loop 59 H1: concurrent saves for different agents
    /// proceed independently; concurrent saves for the same
    /// agent serialize, and a stale save (older `updated_at`
    /// than the durable record) conflicts instead of
    /// overwriting the newer commit.
    #[test]
    fn concurrent_saves_shard_by_agent_and_stale_same_id_save_conflicts() {
        let dir = tmp_home();
        let reg = Arc::new(AgentRegistry::new(dir.path()));
        let a = reg
            .insert(AgentRecord::new(
                "a".into(),
                "codex".into(),
                "/tmp/w".into(),
            ))
            .unwrap();
        let b = reg
            .insert(AgentRecord::new(
                "b".into(),
                "codex".into(),
                "/tmp/w".into(),
            ))
            .unwrap();

        // Different agents: both saves land.
        let reg_a = reg.clone();
        let mut a_edit = a.clone();
        a_edit.title = Some("a edit".into());
        a_edit.touch();
        let reg_b = reg.clone();
        let mut b_edit = b.clone();
        b_edit.title = Some("b edit".into());
        b_edit.touch();
        let ta = std::thread::spawn(move || reg_a.save(&a_edit));
        let tb = std::thread::spawn(move || reg_b.save(&b_edit));
        ta.join().unwrap().unwrap();
        tb.join().unwrap().unwrap();
        assert_eq!(reg.get("a").unwrap().title.as_deref(), Some("a edit"));
        assert_eq!(reg.get("b").unwrap().title.as_deref(), Some("b edit"));

        // Same agent: the newer save lands; the stale one
        // (older updated_at, based on the pre-edit record)
        // conflicts and refreshes instead of overwriting.
        let mut newer = reg.get("a").unwrap();
        newer.title = Some("newer".into());
        newer.touch();
        reg.save(&newer).unwrap();
        let mut stale = a.clone();
        stale.title = Some("stale".into());
        stale.updated_at = newer.updated_at - chrono::Duration::seconds(5);
        let err = reg.save(&stale).unwrap_err();
        assert!(err.to_string().contains("changed on disk"), "{err}");
        assert_eq!(reg.get("a").unwrap().title.as_deref(), Some("newer"));
        let on_disk: AgentRecord =
            serde_json::from_str(&std::fs::read_to_string(reg.path_for(&newer)).unwrap()).unwrap();
        assert_eq!(on_disk.title.as_deref(), Some("newer"));
    }

    /// Loop 59 H1: concurrent per-id updates each read the
    /// freshest record under the id lock, so two updates
    /// touching different fields both land — the stale-clone
    /// lost-update the sharded get→save window would open.
    #[test]
    fn concurrent_updates_for_one_agent_do_not_lose_fields() {
        let dir = tmp_home();
        let reg = Arc::new(AgentRegistry::new(dir.path()));
        reg.insert(AgentRecord::new(
            "a".into(),
            "codex".into(),
            "/tmp/w".into(),
        ))
        .unwrap();
        let reg_title = reg.clone();
        let reg_mode = reg.clone();
        let t1 = std::thread::spawn(move || {
            reg_title.update_gated(
                "a",
                None,
                |record| {
                    record.title = Some("titled".into());
                    record.touch();
                    Ok(true)
                },
                |_| {},
            )
        });
        let t2 = std::thread::spawn(move || {
            reg_mode.update_gated(
                "a",
                None,
                |record| {
                    record.last_mode_id = Some("plan".into());
                    record.touch();
                    Ok(true)
                },
                |_| {},
            )
        });
        t1.join().unwrap().unwrap();
        t2.join().unwrap().unwrap();
        let record = reg.get("a").unwrap();
        assert_eq!(record.title.as_deref(), Some("titled"));
        assert_eq!(record.last_mode_id.as_deref(), Some("plan"));
        // Unchanged updates save nothing.
        let attempts = reg.save_attempts();
        let (_, saved) = reg.update_gated("a", None, |_| Ok(false), |_| {}).unwrap();
        assert!(!saved);
        assert_eq!(reg.save_attempts(), attempts);
    }
}
