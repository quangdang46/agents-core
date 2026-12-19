//! File-backed agent registry.
//!
//! Ports `packages/server/src/server/agent/agent-storage.ts`: one JSON file
//! per agent at `$HOME/agents/{sanitized-cwd}/{agent-id}.json`, written
//! atomically (temp file in the target directory, then rename).
//! Timeline rows live separately (see [`crate::timeline::TimelineStore`]).

use crate::agent::AgentRecord;
use crate::commit_gate::{claim_guard, CommitGuard};
use crate::error::{AgentsError, Result};
use crate::ids::project_dir_name_from_cwd;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

/// JSON agent store rooted at `$HOME/agents`.
#[derive(Debug, Clone)]
pub struct AgentRegistry {
    root: PathBuf,
    /// In-memory index: agent id -> record (source of truth for reads;
    /// every mutation also writes the file).
    agents: HashMap<String, AgentRecord>,
    /// Serialized record as last loaded/written by this
    /// instance, per agent. Saves compare the fresh disk
    /// record against it under the record flock: if another
    /// process (daemon vs secondary CLI) changed the record
    /// meanwhile, the save refuses and refreshes memory
    /// instead of persisting a stale whole-record copy over
    /// that change.
    baseline: HashMap<String, serde_json::Value>,
    /// Agent ids (record file stems) whose on-disk record was
    /// present but unparseable at the last load/merge. A corrupt
    /// record is not a deleted one: merges never tombstone these
    /// ids, and saves against them refuse with
    /// [`AgentsError::AgentRecordCorrupt`] instead of
    /// `AgentNotFound`. The file is left untouched for manual
    /// recovery; explicit `remove` still deletes it.
    corrupt_ids: HashSet<String>,
    /// Test seam: `save_gated` attempts (successful or not),
    /// so settle tests can prove a multi-field mutation
    /// persists with exactly one save instead of one per field.
    #[cfg(test)]
    save_attempts: usize,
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

impl AgentRegistry {
    pub fn new(home: impl Into<PathBuf>) -> Self {
        AgentRegistry {
            root: home.into().join("agents"),
            agents: HashMap::new(),
            baseline: HashMap::new(),
            corrupt_ids: HashSet::new(),
            #[cfg(test)]
            save_attempts: 0,
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Load every agent record from disk (used at core start and by the
    /// CLI, which reads the registry without a running core).
    /// Legacy-named record files are migrated to the canonical path.
    pub fn load_from_disk(&mut self) -> Result<usize> {
        self.load_from_disk_inner(true)
    }

    /// [`AgentRegistry::load_from_disk`] without the legacy-file
    /// migration: a pure read that creates, moves, and deletes
    /// nothing. Secondary/read-only cores load this way so they
    /// never write to a home a primary daemon owns.
    pub fn load_from_disk_without_migration(&mut self) -> Result<usize> {
        self.load_from_disk_inner(false)
    }

    fn load_from_disk_inner(&mut self, migrate_legacy: bool) -> Result<usize> {
        // Build into locals and swap only on success: a load that
        // fails midway (permission error, …) must not blank the
        // records this instance already serves. A file or
        // directory deleted by another process between listing
        // and reading is `Missing`, not an error — the listing
        // helpers and `read_file` classify it that way.
        let mut agents: HashMap<String, AgentRecord> = HashMap::new();
        let mut corrupt_ids: HashSet<String> = HashSet::new();
        let mut loaded: Vec<(PathBuf, AgentRecord)> = Vec::new();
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
            for file in &files {
                match self.read_file(file)? {
                    DiskRecord::Present(record) => loaded.push((file.clone(), *record)),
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
            for (_, record) in &loaded {
                agents
                    .entry(record.id.clone())
                    .or_insert_with(|| record.clone());
            }
        }
        let baseline = agents
            .values()
            .map(|record| (record.id.clone(), record_json(record)))
            .collect();
        let count = agents.len();
        self.agents = agents;
        self.baseline = baseline;
        self.corrupt_ids = corrupt_ids;
        if migrate_legacy {
            self.migrate_legacy_files(&loaded);
        }
        Ok(count)
    }

    /// Move record files written under the legacy directory naming
    /// (see `legacy_project_dir_name_from_cwd`) to the canonical
    /// kernel-derived path. A legacy duplicate next to a canonical
    /// file is removed so a stale copy cannot resurrect on the next
    /// load. Best-effort: a failed move leaves the file readable in
    /// place and is retried on the next load.
    fn migrate_legacy_files(&self, loaded: &[(PathBuf, AgentRecord)]) {
        for (file, record) in loaded {
            let canonical = self.path_for(record);
            if file == &canonical || file != &self.legacy_path_for(record) {
                continue;
            }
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
            let renamed = agents_fs::atomic_file::rename_durable(file, &canonical);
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
        &mut self,
        live: &HashSet<String>,
    ) -> Result<(Vec<String>, Vec<String>, Vec<String>)> {
        let mut disk = AgentRegistry {
            root: self.root.clone(),
            agents: HashMap::new(),
            baseline: HashMap::new(),
            corrupt_ids: HashSet::new(),
            #[cfg(test)]
            save_attempts: 0,
        };
        disk.load_from_disk_without_migration()?;
        let (mut added, mut updated, mut removed) = (Vec::new(), Vec::new(), Vec::new());
        for (id, record) in &disk.agents {
            // Serialize the disk record once per merge pass.
            let disk_json = record_json(record);
            match self.agents.get(id) {
                None => {
                    self.agents.insert(id.clone(), record.clone());
                    self.baseline.insert(id.clone(), disk_json);
                    added.push(id.clone());
                }
                Some(_) if live.contains(id) => {}
                Some(current)
                    if record_json(current) != disk_json
                        && self.baseline.get(id) != Some(&disk_json) =>
                {
                    self.agents.insert(id.clone(), record.clone());
                    self.baseline.insert(id.clone(), disk_json);
                    updated.push(id.clone());
                }
                _ => {}
            }
        }
        let gone: Vec<String> = self
            .agents
            .keys()
            .filter(|id| {
                !disk.agents.contains_key(*id)
                    && !disk.corrupt_ids.contains(*id)
                    && !live.contains(*id)
            })
            .cloned()
            .collect();
        for id in gone {
            self.agents.remove(&id);
            self.baseline.remove(&id);
            removed.push(id);
        }
        self.corrupt_ids = disk.corrupt_ids;
        Ok((added, updated, removed))
    }

    pub fn get(&self, id: &str) -> Option<&AgentRecord> {
        self.agents.get(id)
    }

    pub fn get_mut(&mut self, id: &str) -> Option<&mut AgentRecord> {
        self.agents.get_mut(id)
    }

    /// Deterministic listing order: most recently updated first,
    /// ties broken by agent id. Without the tie-break, agents
    /// sharing an `updated_at` (same-second creates, restored
    /// records) listed in HashMap order, which changes per
    /// process and reshuffles CLI/MCP/daemon output between runs.
    fn sort_listing(out: &mut [&AgentRecord]) {
        out.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.id.cmp(&b.id))
        });
    }

    /// All agents, optionally including archived and background ones.
    /// Default listings exclude both (see `AgentDirectory` in
    /// `docs/agent-lifecycle.md`).
    pub fn list(&self, include_archived: bool, include_background: bool) -> Vec<&AgentRecord> {
        let mut out: Vec<&AgentRecord> = self
            .agents
            .values()
            .filter(|a| include_archived || !a.is_archived())
            .filter(|a| include_background || a.background != Some(true))
            .collect();
        Self::sort_listing(&mut out);
        out
    }

    pub fn list_for_workspace(&self, workspace_id: &str) -> Vec<&AgentRecord> {
        let mut out: Vec<&AgentRecord> = self
            .agents
            .values()
            .filter(|a| a.workspace_id.as_deref() == Some(workspace_id))
            .filter(|a| !a.is_archived())
            .collect();
        Self::sort_listing(&mut out);
        out
    }

    /// Children of a parent agent (subagents track).
    pub fn children_of(&self, parent_id: &str) -> Vec<&AgentRecord> {
        let mut out: Vec<&AgentRecord> = self
            .agents
            .values()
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
    pub fn children_map(&self) -> HashMap<String, Vec<&AgentRecord>> {
        let mut map: HashMap<String, Vec<&AgentRecord>> = HashMap::new();
        for record in self.agents.values() {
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

    fn corrupt_error(&mut self, id: &str, path: PathBuf, reason: String) -> AgentsError {
        self.corrupt_ids.insert(id.to_string());
        AgentsError::AgentRecordCorrupt {
            id: id.to_string(),
            path: path.display().to_string(),
            reason,
        }
    }

    fn conflict(&mut self, disk: AgentRecord) -> AgentsError {
        let id = disk.id.clone();
        self.baseline.insert(id.clone(), record_json(&disk));
        self.agents.insert(id.clone(), disk);
        AgentsError::Other(format!(
            "agent '{id}' changed on disk in another process;              local copy refreshed, retry the operation"
        ))
    }

    /// Insert a new record (fails if the id already exists) and persist it.
    pub fn insert(&mut self, record: AgentRecord) -> Result<AgentRecord> {
        self.insert_gated(record, None)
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
        &mut self,
        mut record: AgentRecord,
        guard: Option<&CommitGuard>,
    ) -> Result<AgentRecord> {
        if self.agents.contains_key(&record.id) {
            return Err(AgentsError::AgentAlreadyExists(record.id.clone()));
        }
        let _lock = self.record_lock(&record)?;
        match self.read_disk_record(&record)? {
            DiskRecord::Present(disk) => {
                let disk = *disk;
                let id = disk.id.clone();
                self.baseline.insert(id.clone(), record_json(&disk));
                self.agents.insert(id.clone(), disk);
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
        self.corrupt_ids.remove(&record.id);
        self.baseline
            .insert(record.id.clone(), record_json(&record));
        self.agents.insert(record.id.clone(), record.clone());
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
    pub fn save(&mut self, record: &AgentRecord) -> Result<()> {
        self.save_gated(record, None)
    }

    /// Number of `save_gated` attempts so far (test seam; see
    /// the `save_attempts` field).
    #[cfg(test)]
    pub(crate) fn save_attempts(&self) -> usize {
        self.save_attempts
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
    pub fn save_gated(&mut self, record: &AgentRecord, guard: Option<&CommitGuard>) -> Result<()> {
        #[cfg(test)]
        {
            self.save_attempts += 1;
        }
        if !self.agents.contains_key(&record.id) {
            return Err(AgentsError::AgentNotFound(record.id.clone()));
        }
        let _lock = self.record_lock(record)?;
        match self.read_disk_record(record)? {
            DiskRecord::Present(disk) => {
                let disk = *disk;
                let disk_json = record_json(&disk);
                if self.baseline.get(&record.id) != Some(&disk_json)
                    && disk_json != record_json(record)
                {
                    return Err(self.conflict(disk));
                }
            }
            DiskRecord::Corrupt { path, reason } => {
                return Err(self.corrupt_error(&record.id.clone(), path, reason));
            }
            DiskRecord::Missing if self.baseline.contains_key(&record.id) => {
                // Deleted by another process: do not resurrect.
                self.agents.remove(&record.id);
                self.baseline.remove(&record.id);
                self.corrupt_ids.remove(&record.id);
                return Err(AgentsError::AgentNotFound(record.id.clone()));
            }
            DiskRecord::Missing => {}
        }
        // Claim inside the flock. A refusal restores the
        // in-memory entry as it was before this call (a
        // caller that mutated it in place does not keep a
        // change its revoked session never committed).
        if let Err(e) = claim_guard(guard) {
            if let Some(json) = self.baseline.get(&record.id).cloned() {
                if let Ok(baseline) = serde_json::from_value::<AgentRecord>(json) {
                    self.agents.insert(record.id.clone(), baseline);
                }
            }
            return Err(e);
        }
        if let Err(e) = self.persist(record) {
            // Roll memory back to the last durable baseline:
            // callers mutate the in-memory record before save,
            // so leaving it mutated would ack-on-retry a change
            // that never landed.
            match self
                .baseline
                .get(&record.id)
                .and_then(|json| serde_json::from_value::<AgentRecord>(json.clone()).ok())
            {
                Some(baseline) => {
                    self.agents.insert(record.id.clone(), baseline);
                }
                None => {
                    self.agents.remove(&record.id);
                }
            }
            return Err(e);
        }
        self.corrupt_ids.remove(&record.id);
        self.baseline.insert(record.id.clone(), record_json(record));
        self.agents.insert(record.id.clone(), record.clone());
        Ok(())
    }

    /// Remove a record entirely (delete). Archive is preferred; see
    /// [`crate::session`] and the orchestrator's `archive_agent`.
    /// Refuses when another process changed the record meanwhile.
    /// An explicit delete also removes a corrupt record file —
    /// that is the operator's cleanup path — and the files go
    /// before the in-memory entry, so a failed removal leaves
    /// the agent fully present instead of memory-gone/file-left.
    pub fn remove(&mut self, id: &str) -> Result<AgentRecord> {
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
    pub fn remove_gated(&mut self, id: &str, guard: Option<&CommitGuard>) -> Result<AgentRecord> {
        let record = self
            .agents
            .get(id)
            .cloned()
            .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        let _lock = self.record_lock(&record)?;
        if let DiskRecord::Present(disk) = self.read_disk_record(&record)? {
            if self.baseline.get(id) != Some(&record_json(&disk)) {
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
        self.agents.remove(id);
        self.baseline.remove(id);
        self.corrupt_ids.remove(id);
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
        let mut reg = AgentRegistry::new(dir.path());
        let rec = AgentRecord::new("a1".into(), "codex".into(), "/tmp/work".into());
        reg.insert(rec).unwrap();
        assert_eq!(reg.list(false, false).len(), 1);

        let mut reg2 = AgentRegistry::new(dir.path());
        assert_eq!(reg2.load_from_disk().unwrap(), 1);
        let loaded = reg2.get("a1").unwrap();
        assert_eq!(loaded.provider, "codex");
        assert_eq!(loaded.last_status, AgentStatus::Initializing);
        // file lives under the sanitized cwd directory
        assert!(reg2.path_for(loaded).ends_with("agents/tmp-work/a1.json"));
    }

    #[test]
    fn list_order_is_updated_desc_then_id() {
        let dir = tmp_home();
        let mut reg = AgentRegistry::new(dir.path());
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
            |records: Vec<&AgentRecord>| records.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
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
        let mut reg = AgentRegistry::new(dir.path());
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
            |records: &[&AgentRecord]| records.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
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
        let mut reg = AgentRegistry::new(dir.path());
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

        let mut reg2 = AgentRegistry::new(dir.path());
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
        let snapshot = reg2.get("a1").unwrap().clone();
        reg2.save(&snapshot).unwrap();
        let saved: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&canonical).unwrap()).unwrap();
        assert_eq!(saved["futureField"], serde_json::json!({"x": 1}));
    }

    #[test]
    fn duplicate_insert_rejected() {
        let dir = tmp_home();
        let mut reg = AgentRegistry::new(dir.path());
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
        let mut daemon = AgentRegistry::new(dir.path());
        let rec = daemon
            .insert(AgentRecord::new(
                "a1".into(),
                "codex".into(),
                "/tmp/w".into(),
            ))
            .unwrap();
        let mut cli = AgentRegistry::new(dir.path());
        cli.load_from_disk_without_migration().unwrap();

        // Daemon updates the record; stale CLI save must refuse
        // and refresh, not overwrite the daemon's change.
        let mut daemon_rec = rec.clone();
        daemon_rec.title = Some("daemon".into());
        daemon.save(&daemon_rec).unwrap();
        let mut cli_rec = cli.get("a1").unwrap().clone();
        cli_rec.title = Some("cli".into());
        let err = cli.save(&cli_rec).unwrap_err();
        assert!(err.to_string().contains("changed on disk"), "{err}");
        assert_eq!(cli.get("a1").unwrap().title.as_deref(), Some("daemon"));
        // Retry on the refreshed copy succeeds.
        let mut retry = cli.get("a1").unwrap().clone();
        retry.title = Some("cli".into());
        cli.save(&retry).unwrap();
        let mut check = AgentRegistry::new(dir.path());
        check.load_from_disk_without_migration().unwrap();
        assert_eq!(check.get("a1").unwrap().title.as_deref(), Some("cli"));

        // Remove with a stale baseline also refuses; insert of
        // an id another process created is AlreadyExists even
        // when this instance never loaded it.
        let mut stale = AgentRegistry::new(dir.path());
        stale.load_from_disk_without_migration().unwrap();
        let mut newer = check.get("a1").unwrap().clone();
        newer.title = Some("newer".into());
        check.save(&newer).unwrap();
        assert!(stale.remove("a1").is_err());
        assert_eq!(stale.get("a1").unwrap().title.as_deref(), Some("newer"));
        let mut blind = AgentRegistry::new(dir.path());
        assert!(matches!(
            blind.insert(AgentRecord::new("a1".into(), "x".into(), "/tmp/w".into())),
            Err(AgentsError::AgentAlreadyExists(_))
        ));
    }

    #[test]
    fn archived_and_background_filtered_by_default() {
        let dir = tmp_home();
        let mut reg = AgentRegistry::new(dir.path());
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

        let mut reg = AgentRegistry::new(dir.path());
        assert_eq!(reg.load_from_disk().unwrap(), 1);
        let canonical = dir.path().join("agents").join("C-work-app").join("a1.json");
        assert!(canonical.exists(), "record migrated to canonical path");
        assert!(!legacy_dir.join("a1.json").exists(), "legacy file moved");
        assert_eq!(reg.path_for(reg.get("a1").unwrap()), canonical);

        // A stale legacy duplicate next to the canonical file is
        // removed on load and never wins over the canonical record.
        let mut stale = record.clone();
        stale.provider = "stale-provider".into();
        std::fs::write(
            legacy_dir.join("a1.json"),
            serde_json::to_string_pretty(&stale).unwrap(),
        )
        .unwrap();
        let mut reg2 = AgentRegistry::new(dir.path());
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
        let mut reg = AgentRegistry::new(dir.path());
        assert_eq!(reg.load_from_disk().unwrap(), 0);
        assert!(reg.corrupt_ids.contains("bad"));
    }

    #[test]
    fn corrupt_record_never_tombstones_on_merge_and_save_names_corrupt() {
        let dir = tmp_home();
        let mut reg = AgentRegistry::new(dir.path());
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
        let mut reg = AgentRegistry::new(dir.path());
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
        let mut reg = AgentRegistry::new(dir.path());
        reg.insert(AgentRecord::new(
            "a1".into(),
            "codex".into(),
            "/tmp/w".into(),
        ))
        .unwrap();
        let mut reg2 = AgentRegistry::new(dir.path());
        assert_eq!(reg2.load_from_disk_without_migration().unwrap(), 1);
        assert!(reg2.get("a1").is_some());
        assert!(reg2.corrupt_ids.contains("bad"));
    }

    #[test]
    fn dot_cwd_records_stay_inside_agents_root_and_empty_id_never_loads() {
        let dir = tmp_home();
        let mut reg = AgentRegistry::new(dir.path());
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
        let mut reg2 = AgentRegistry::new(dir.path());
        assert_eq!(reg2.load_from_disk_without_migration().unwrap(), 1);
        assert!(reg2.get("").is_none());
        assert!(!reg2.corrupt_ids.contains(""));
    }
}
