//! File-backed agent registry.
//!
//! Ports `packages/server/src/server/agent/agent-storage.ts`: one JSON file
//! per agent at `$HOME/agents/{sanitized-cwd}/{agent-id}.json`, written
//! atomically (temp file in the target directory, then rename).
//! Timeline rows live separately (see [`crate::timeline::TimelineStore`]).

use crate::agent::AgentRecord;
use crate::error::{AgentsError, Result};
use crate::ids::project_dir_name_from_cwd;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// JSON agent store rooted at `$HOME/agents`.
#[derive(Debug, Clone)]
pub struct AgentRegistry {
    root: PathBuf,
    /// In-memory index: agent id -> record (source of truth for reads;
    /// every mutation also writes the file).
    agents: HashMap<String, AgentRecord>,
}

impl AgentRegistry {
    pub fn new(home: impl Into<PathBuf>) -> Self {
        AgentRegistry {
            root: home.into().join("agents"),
            agents: HashMap::new(),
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
        self.agents.clear();
        if !self.root.exists() {
            return Ok(0);
        }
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
        let mut loaded: Vec<(PathBuf, AgentRecord)> = Vec::new();
        for file in &files {
            if let Some(record) = self.read_file(file)? {
                loaded.push((file.clone(), record));
            }
        }
        loaded.sort_by_key(|(file, record)| file != &self.path_for(record));
        for (_, record) in &loaded {
            self.agents
                .entry(record.id.clone())
                .or_insert_with(|| record.clone());
        }
        let count = self.agents.len();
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
                let _ = std::fs::remove_file(file);
                continue;
            }
            if let Some(parent) = canonical.parent() {
                if std::fs::create_dir_all(parent).is_err() {
                    continue;
                }
            }
            if let Err(e) = std::fs::rename(file, &canonical) {
                eprintln!(
                    "warning: could not migrate agent file {} to {}: {}",
                    file.display(),
                    canonical.display(),
                    e
                );
            }
        }
    }

    fn read_file(&self, file: &Path) -> Result<Option<AgentRecord>> {
        let text = crate::read_to_string_capped(file, crate::MAX_STATE_FILE_BYTES)?;
        match serde_json::from_str::<AgentRecord>(&text) {
            Ok(record) => Ok(Some(record)),
            Err(e) => {
                // A corrupt record must not blank the whole registry;
                // skip it and keep going (same policy as the TS
                // daemon's tolerant registry reads).
                eprintln!(
                    "warning: skipping corrupt agent file {}: {}",
                    file.display(),
                    e
                );
                Ok(None)
            }
        }
    }

    pub fn get(&self, id: &str) -> Option<&AgentRecord> {
        self.agents.get(id)
    }

    pub fn get_mut(&mut self, id: &str) -> Option<&mut AgentRecord> {
        self.agents.get_mut(id)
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
        out.sort_by_key(|a| std::cmp::Reverse(a.updated_at));
        out
    }

    pub fn list_for_workspace(&self, workspace_id: &str) -> Vec<&AgentRecord> {
        let mut out: Vec<&AgentRecord> = self
            .agents
            .values()
            .filter(|a| a.workspace_id.as_deref() == Some(workspace_id))
            .filter(|a| !a.is_archived())
            .collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.updated_at));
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
        out.sort_by_key(|a| std::cmp::Reverse(a.updated_at));
        out
    }

    /// Insert a new record (fails if the id already exists) and persist it.
    pub fn insert(&mut self, mut record: AgentRecord) -> Result<AgentRecord> {
        if self.agents.contains_key(&record.id) {
            return Err(AgentsError::AgentAlreadyExists(record.id.clone()));
        }
        record.touch();
        self.persist(&record)?;
        self.agents.insert(record.id.clone(), record.clone());
        Ok(record)
    }

    /// Persist an already-known record after mutation.
    pub fn save(&mut self, record: &AgentRecord) -> Result<()> {
        if !self.agents.contains_key(&record.id) {
            return Err(AgentsError::AgentNotFound(record.id.clone()));
        }
        self.persist(record)?;
        self.agents.insert(record.id.clone(), record.clone());
        Ok(())
    }

    /// Remove a record entirely (delete). Archive is preferred; see
    /// [`crate::session`] and the orchestrator's `archive_agent`.
    pub fn remove(&mut self, id: &str) -> Result<AgentRecord> {
        let record = self
            .agents
            .remove(id)
            .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        for path in [self.path_for(&record), self.legacy_path_for(&record)] {
            if path.exists() {
                std::fs::remove_file(&path)?;
            }
        }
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
        "root".to_string()
    } else {
        name
    }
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
    if path.parent().is_none() {
        return Err(AgentsError::storage("path has no parent directory"));
    }
    let text = serde_json::to_string_pretty(value)?;
    // Records (agent/project/workspace/schedule/config) are private:
    // temp file is 0600 from creation, rename preserves it.
    agents_fs::atomic_file::write_file_atomic_private(path, text.as_bytes())?;
    Ok(())
}

fn list_dirs(path: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    let entries = match std::fs::read_dir(path) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            out.push(entry.path());
        }
    }
    out.sort();
    Ok(out)
}

fn list_files(path: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            out.push(entry.path());
        }
    }
    out.sort();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::AgentStatus;

    fn tmp_home() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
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
    }
}
