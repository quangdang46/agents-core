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
    pub fn load_from_disk(&mut self) -> Result<usize> {
        self.agents.clear();
        if !self.root.exists() {
            return Ok(0);
        }
        let mut count = 0;
        // Records live in `agents/{sanitized-cwd}/{id}.json`; a few early
        // records may sit directly under `agents/` (relative cwd) — read
        // those too instead of dropping them.
        for file in list_files(&self.root)? {
            if file.extension().and_then(|e| e.to_str()) == Some("json") {
                count += self.load_file(&file)?;
            }
        }
        for project_dir in list_dirs(&self.root)? {
            for file in list_files(&project_dir)? {
                if file.extension().and_then(|e| e.to_str()) != Some("json") {
                    continue;
                }
                count += self.load_file(&file)?;
            }
        }
        Ok(count)
    }

    fn load_file(&mut self, file: &Path) -> Result<usize> {
        let text = std::fs::read_to_string(file)?;
        match serde_json::from_str::<AgentRecord>(&text) {
            Ok(record) => {
                self.agents.insert(record.id.clone(), record);
                Ok(1)
            }
            Err(e) => {
                // A corrupt record must not blank the whole registry;
                // skip it and keep going (same policy as the TS
                // daemon's tolerant registry reads).
                eprintln!(
                    "warning: skipping corrupt agent file {}: {}",
                    file.display(),
                    e
                );
                Ok(0)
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
        out.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        out
    }

    pub fn list_for_workspace(&self, workspace_id: &str) -> Vec<&AgentRecord> {
        let mut out: Vec<&AgentRecord> = self
            .agents
            .values()
            .filter(|a| a.workspace_id.as_deref() == Some(workspace_id))
            .filter(|a| !a.is_archived())
            .collect();
        out.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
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
        out.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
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
        let path = self.path_for(&record);
        if path.exists() {
            std::fs::remove_file(&path)?;
        }
        Ok(record)
    }

    pub fn path_for(&self, record: &AgentRecord) -> PathBuf {
        self.root
            .join(project_dir_name_from_cwd(&record.cwd))
            .join(format!("{}.json", record.id))
    }

    fn persist(&self, record: &AgentRecord) -> Result<()> {
        let path = self.path_for(record);
        write_json_atomic(&path, record)
    }
}

/// Write JSON atomically: temp file in the target directory, then rename.
/// Port of `writeJsonFileAtomic` (`packages/daemon-files/src/atomic-file.ts`,
/// also ported in Rust at `crates/paseo-core-protocol/src/atomic_file.rs`).
pub fn write_json_atomic<T: serde::Serialize>(path: &Path, value: &T) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| AgentsError::storage("path has no parent directory"))?;
    std::fs::create_dir_all(parent)?;
    let text = serde_json::to_string_pretty(value)?;
    let tmp_name = format!(
        ".{}.tmp-{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("tmp"),
        std::process::id()
    );
    let tmp_path = parent.join(tmp_name);
    std::fs::write(&tmp_path, text.as_bytes())?;
    match std::fs::rename(&tmp_path, path) {
        Ok(()) => Ok(()),
        Err(e) => {
            let _ = std::fs::remove_file(&tmp_path);
            Err(e.into())
        }
    }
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
    fn corrupt_file_is_skipped_not_fatal() {
        let dir = tmp_home();
        let agents = dir.path().join("agents").join("tmp-w");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(agents.join("bad.json"), "{not json").unwrap();
        let mut reg = AgentRegistry::new(dir.path());
        assert_eq!(reg.load_from_disk().unwrap(), 0);
    }
}
