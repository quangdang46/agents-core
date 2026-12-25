//! Orchestration skills: selection coercion and skill-sync boundary types.
//!
//! Port of `packages/server/src/server/orchestration-skills/`:
//! * `internal/selection-store.ts` — `SkillSelection` (`{ mode: "all" }` or
//!   `{ mode: "custom", skills: [...] }`), `coerceSkillNames`,
//!   `coerceSkillSelection`.
//! * `internal/sync.ts` — `SkillSyncOptions` / `SkillSyncResult`, the
//!   managed-files manifest (`.agents-managed-files.json`, legacy `.paseo-managed-files.json` read), and the
//!   stay-inside-the-skill-directory path guard.
//!
//! The sync engine below ports sync.ts (copy changed files, prune stale
//! managed files preserving user edits, sha256 manifest, symlink/path
//! guards). Also ported is the pure,
//! offline-testable surface: selection coercion (with the exact sort
//! order the TS contract test pins down) and manifest parsing/validation.
//!
//! Sort-order note: TS `coerceSkillNames` ends with `[...new Set(names)].sort()`,
//! and `Array.prototype.sort` without a comparator orders strings by UTF-16
//! code unit. Rust's `str` ordering is by UTF-8 byte, which differs for
//! non-BMP characters (e.g. `"😀"` sorts before `"�"` in UTF-16 order but
//! after it in byte order). [`sort_utf16`] reproduces the TS order exactly;
//! the contract inputs in
//! `packages/server/src/server/orchestration-skills/internal/selection-store.rust-contract.test.ts`
//! (including `["�", "😀", "z"]`) are covered by the tests below.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// File name of the managed-files manifest inside each install directory.
pub const MANAGED_FILES_MANIFEST: &str = ".agents-managed-files.json";
pub const LEGACY_MANAGED_FILES_MANIFEST: &str = ".paseo-managed-files.json";

/// Which orchestration skills are active for new agents.
///
/// TS: `AgentSkillSelection` (`@agentcore/protocol/messages`), re-exported as
/// `SkillSelection` in `selection-store.ts`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum SkillSelection {
    #[default]
    All,
    Custom {
        skills: Vec<String>,
    },
}

/// Compare two strings the way JS `Array.prototype.sort()` does: by UTF-16
/// code unit, lexicographically.
pub fn compare_utf16(left: &str, right: &str) -> std::cmp::Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

/// Sort names in JS `sort()` order (UTF-16 code units).
pub fn sort_utf16(names: &mut [String]) {
    names.sort_by(|a, b| compare_utf16(a, b));
}

/// Coerce an unknown value to a sorted, de-duplicated list of skill names.
///
/// Delegates to the contract-tested kernel implementation
/// (`agents-config::skill_selection`); kernel semantics win, so
/// trimming is JS `trim()` (e.g. U+FEFF is stripped), not Rust `trim()`.
pub fn coerce_skill_names(value: &Value) -> Vec<String> {
    agents_config::skill_selection::coerce_skill_names(value)
}

/// Coerce an unknown value to a [`SkillSelection`].
///
/// Delegates to the contract-tested kernel implementation and maps its
/// JSON envelope onto the typed enum: non-records, unknown modes, and
/// records without a usable mode all fall back to `{ mode: "all" }`.
pub fn coerce_skill_selection(value: &Value) -> SkillSelection {
    let coerced = agents_config::skill_selection::coerce_skill_selection(value);
    match coerced.get("mode").and_then(|m| m.as_str()) {
        Some("custom") => SkillSelection::Custom {
            skills: coerced
                .get("skills")
                .map(coerce_skill_names)
                .unwrap_or_default(),
        },
        _ => SkillSelection::All,
    }
}

/// Strict parse for the RPC surface (`agent.skills.save_selection`):
/// unlike [`coerce_skill_selection`] (legacy disk data, where a
/// malformed record falls back to `all`), a live request with a
/// wrong-typed or unknown field must error — coercing it to
/// `all` would silently widen the selection the caller asked
/// to narrow.
pub fn parse_skill_selection_strict(value: &Value) -> Result<SkillSelection, String> {
    let obj = value
        .as_object()
        .ok_or("selection must be an object {mode: \"all\"|\"custom\", skills?: [...]}")?;
    for key in obj.keys() {
        if !matches!(key.as_str(), "mode" | "skills") {
            return Err(format!(
                "selection does not accept field '{}'",
                crate::provider::bound_echo_key(key)
            ));
        }
    }
    match obj.get("mode").and_then(Value::as_str) {
        Some("all") => {
            if obj.contains_key("skills") {
                return Err("selection mode 'all' does not accept 'skills'".into());
            }
            Ok(SkillSelection::All)
        }
        Some("custom") => {
            let skills = obj
                .get("skills")
                .and_then(Value::as_array)
                .ok_or("selection mode 'custom' requires 'skills' array")?;
            if skills.len() > 256 {
                return Err("selection 'skills' must contain at most 256 names".into());
            }
            let mut names = Vec::with_capacity(skills.len());
            for skill in skills {
                let name = skill
                    .as_str()
                    .ok_or("selection 'skills' entries must be strings")?;
                let name = name.trim();
                if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
                    return Err(
                        "selection 'skills' entries must be 1..=256 bytes, no controls".into(),
                    );
                }
                names.push(name.to_string());
            }
            names.sort_by(|a, b| compare_utf16(a, b));
            names.dedup();
            Ok(SkillSelection::Custom { skills: names })
        }
        _ => Err("selection 'mode' must be \"all\" or \"custom\"".into()),
    }
}

/// The managed-files manifest written into each skill install directory.
///
/// TS `ManagedFilesManifest` in `sync.ts`: `{ version: 1, files: { rel: sha256 } }`.
/// The `files` map keys are paths relative to the skill directory; values are
/// hex sha256 digests of the installed file contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedFilesManifest {
    pub version: u32,
    /// Sorted map (BTreeMap) so rendering is deterministic, matching the
    /// TS `JSON.stringify` output for a manifest built in sorted order.
    pub files: BTreeMap<String, String>,
}

/// Parse and validate a managed-files manifest. Returns `None` for missing,
/// unparsable, or wrong-version content — the TS reader treats all of those
/// as "no manifest" (`readManagedFilesManifest` returns `null`).
pub fn parse_managed_files_manifest(raw: &str) -> Option<ManagedFilesManifest> {
    let parsed: Value = serde_json::from_str(raw).ok()?;
    if !parsed.is_object() {
        return None;
    }
    if parsed.get("version").and_then(|v| v.as_u64()) != Some(1) {
        return None;
    }
    let files = parsed.get("files")?.as_object()?;
    let mut out = BTreeMap::new();
    for (key, value) in files {
        let digest = value.as_str()?;
        out.insert(key.clone(), digest.to_string());
    }
    Some(ManagedFilesManifest {
        version: 1,
        files: out,
    })
}

/// Render a manifest in the canonical TS form (2-space JSON + trailing newline).
/// A serialize failure propagates: rendering it as a bare
/// newline and writing that as success would make the next
/// sync treat every managed file as user-owned.
pub fn render_managed_files_manifest(manifest: &ManagedFilesManifest) -> crate::Result<String> {
    let mut rendered = serde_json::to_string_pretty(manifest)?;
    rendered.push('\n');
    Ok(rendered)
}

/// True when `rel` is a relative path that stays inside the skill directory.
///
/// TS `assertManagedPathsStayInsideSkill`: rejects absolute paths and any
/// path that is `..` or starts with `../` after normalization.
pub fn managed_path_is_inside(rel: &str) -> bool {
    if rel.is_empty() {
        return false;
    }
    let normalized = rel.replace('\\', "/");
    if normalized.starts_with('/') {
        return false;
    }
    let mut depth: i32 = 0;
    for segment in normalized.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                depth -= 1;
                if depth < 0 {
                    return false;
                }
            }
            _ => depth += 1,
        }
    }
    depth > 0
}

/// Options for a skill sync run (TS `SkillSyncOptions` in `sync.ts`).
#[derive(Debug, Clone)]
pub struct SkillSyncOptions {
    pub source_dir: String,
    pub install_dirs: Vec<String>,
    pub codex_dir: String,
    pub skill_names: Vec<String>,
}

/// Result of a skill sync run (TS `SkillSyncResult` in `sync.ts`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkillSyncResult {
    pub changed_files: u64,
    pub processed_skills: u64,
}

// ---- Sync engine (port of internal/sync.ts) ----

use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

fn io_err(context: &str, e: std::io::Error) -> crate::AgentsError {
    crate::AgentsError::Io(std::io::Error::new(e.kind(), format!("{context}: {e}")))
}
fn msg_err(message: String) -> crate::AgentsError {
    crate::AgentsError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        message,
    ))
}

/// Targets for [`remove_skill`] (TS `RemoveSkillTargets`).
#[derive(Debug, Clone)]
pub struct RemoveSkillTargets {
    pub install_dirs: Vec<String>,
    pub codex_dir: String,
}

fn hash_open_file(file: &mut std::fs::File) -> Option<String> {
    use std::io::Read;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Some(
        hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect(),
    )
}

fn hash_file(path: &Path) -> Option<String> {
    let mut file = crate::open_regular_file(path).ok()?;
    hash_open_file(&mut file)
}

fn files_equal(a: &Path, b: &Path) -> bool {
    use std::io::Read;
    let (Ok(mut fa), Ok(mut fb)) = (crate::open_regular_file(a), crate::open_regular_file(b))
    else {
        return false;
    };
    let mut ba = [0u8; 64 * 1024];
    let mut bb = [0u8; 64 * 1024];
    loop {
        let (Ok(na), Ok(nb)) = (fa.read(&mut ba), fb.read(&mut bb)) else {
            return false;
        };
        if na != nb || ba[..na] != bb[..nb] {
            return false;
        }
        if na == 0 {
            return true;
        }
    }
}

/// Create the copy temp file owner-only (0600 on Unix) before
/// any bytes land in it: skill contents must not sit
/// world-readable in the destination directory for the whole
/// copy just because the source mode is applied afterwards.
/// `create_new` so a planted name is never followed/truncated.
pub(crate) fn create_private_temp(
    parent: &Path,
) -> std::io::Result<(std::path::PathBuf, std::fs::File)> {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    loop {
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let candidate = parent.join(format!(".agents-skill-tmp-{}-{n}", std::process::id()));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Open a copy destination (transaction backup / rollback
/// restore) owner-only before writing: created 0600 on Unix,
/// and a pre-existing loose file is tightened through the
/// handle before any copied bytes land in it. The caller
/// applies the source permissions after the copy completes.
pub(crate) fn create_private_dest(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // Creation mode does not apply to a pre-existing file.
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// Streamed copy via a temp file in the destination
/// directory + rename: a crash/kill mid-copy (or a reader
/// mid-sync) never sees a torn skill file — the old contents
/// stay until the new ones are complete. Permissions come
/// from the source, as `fs::copy` did, applied to the
/// owner-only temp after the copy and before the rename.
fn copy_atomic(src: &Path, dst: &Path) -> crate::Result<()> {
    let parent = dst.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|e| io_err("create skill dir", e))?;
    let mut source = crate::open_regular_file(src).map_err(|e| io_err("read skill source", e))?;
    let permissions = source
        .metadata()
        .map_err(|e| io_err("stat skill source", e))?
        .permissions();
    let (temp_path, mut temp) =
        create_private_temp(parent).map_err(|e| io_err("write skill file", e))?;
    let result = (|| -> std::io::Result<()> {
        std::io::copy(&mut source, &mut temp)?;
        temp.set_permissions(permissions)?;
        temp.sync_all()?;
        drop(temp);
        #[cfg(not(unix))]
        if dst.exists() {
            // Windows rename does not replace an existing file.
            std::fs::remove_file(dst)?;
        }
        agents_fs::atomic_file::rename_durable(&temp_path, dst)
    })();
    if let Err(e) = result {
        let _ = std::fs::remove_file(&temp_path);
        return Err(io_err("write skill file", e));
    }
    Ok(())
}

fn write_file_if_changed(src: &Path, dst: &Path) -> crate::Result<bool> {
    // Streamed compare + copy: skill assets can be large and must
    // not be slurped whole into memory.
    crate::open_regular_file(src).map_err(|e| io_err("read skill source", e))?;
    if files_equal(src, dst) {
        return Ok(false);
    }
    copy_atomic(src, dst)?;
    Ok(true)
}

/// Bounds for one skill tree walk. A managed skill directory
/// is user-writable (and the bundle source is packaging input),
/// so depth, entry count, and total bytes are capped before
/// anything hashes or copies the tree: a sparse multi-GB file
/// or a hundred-thousand-entry directory must fail closed, not
/// be read/copied into a transaction backup first.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SkillTreeCaps {
    pub max_depth: usize,
    pub max_entries: usize,
    pub max_total_bytes: u64,
}

pub(crate) const SKILL_TREE_CAPS: SkillTreeCaps = SkillTreeCaps {
    max_depth: 32,
    max_entries: 10_000,
    max_total_bytes: 256 * 1024 * 1024,
};

#[derive(Debug, Clone)]
pub(crate) struct SkillTreeEntry {
    /// Path relative to the walk root, `/`-separated.
    pub rel: String,
    pub is_dir: bool,
    /// Regular-file length (0 for directories). Sparse files
    /// count at their logical length.
    pub len: u64,
    pub depth: usize,
}

/// Iteratively walk `root` (no recursion: depth is data, not
/// call stack), failing closed past any cap. Symlinks and
/// special files are counted as entries but neither followed
/// nor returned — managed skills are plain files, and
/// following a link could escape the skill directory.
pub(crate) fn scan_skill_tree(
    root: &Path,
    caps: SkillTreeCaps,
) -> crate::Result<Vec<SkillTreeEntry>> {
    let mut out: Vec<SkillTreeEntry> = Vec::new();
    let mut entries_seen = 0usize;
    let mut total_bytes = 0u64;
    // (directory, depth of its entries); root entries are depth 1.
    let mut stack: Vec<(PathBuf, usize)> = vec![(root.to_path_buf(), 1)];
    while let Some((dir, depth)) = stack.pop() {
        for entry in std::fs::read_dir(&dir).map_err(|e| io_err("read skill dir", e))? {
            // An empty directory at the depth cap is fine; any
            // entry past it is not.
            if depth > caps.max_depth {
                return Err(msg_err(format!(
                    "skill tree exceeds maximum depth {} at {}",
                    caps.max_depth,
                    dir.display()
                )));
            }
            let entry = entry.map_err(|e| io_err("read skill entry", e))?;
            entries_seen += 1;
            if entries_seen > caps.max_entries {
                return Err(msg_err(format!(
                    "skill tree exceeds maximum of {} entries under {}",
                    caps.max_entries,
                    root.display()
                )));
            }
            let full = entry.path();
            let rel = full
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let ft = entry
                .file_type()
                .map_err(|e| io_err("stat skill entry", e))?;
            if ft.is_dir() {
                out.push(SkillTreeEntry {
                    rel,
                    is_dir: true,
                    len: 0,
                    depth,
                });
                stack.push((full, depth + 1));
            } else if ft.is_file() {
                let len = entry
                    .metadata()
                    .map_err(|e| io_err("stat skill entry", e))?
                    .len();
                total_bytes = total_bytes
                    .checked_add(len)
                    .ok_or_else(|| msg_err("skill tree total size overflow".to_string()))?;
                if total_bytes > caps.max_total_bytes {
                    return Err(msg_err(format!(
                        "skill tree exceeds maximum total size of {} bytes under {}",
                        caps.max_total_bytes,
                        root.display()
                    )));
                }
                out.push(SkillTreeEntry {
                    rel,
                    is_dir: false,
                    len,
                    depth,
                });
            }
            // Symlink/special: counted above, never followed.
        }
    }
    Ok(out)
}

/// Recursively list files under `root`, relative paths, excluding the
/// managed-files manifest at the root (TS `listFilesRecursive`).
/// Bounded by [`SKILL_TREE_CAPS`]; an over-cap tree is an error,
/// not a truncated listing.
pub fn list_files_recursive(root: &Path) -> crate::Result<Vec<String>> {
    let mut out: Vec<String> = scan_skill_tree(root, SKILL_TREE_CAPS)?
        .into_iter()
        .filter(|entry| {
            !entry.is_dir
                && entry.rel != MANAGED_FILES_MANIFEST
                && entry.rel != LEGACY_MANAGED_FILES_MANIFEST
        })
        .map(|entry| entry.rel)
        .collect();
    out.sort();
    Ok(out)
}

fn read_manifest(dst_dir: &Path) -> Option<ManagedFilesManifest> {
    for name in [MANAGED_FILES_MANIFEST, LEGACY_MANAGED_FILES_MANIFEST] {
        if let Ok(raw) =
            crate::read_to_string_capped(&dst_dir.join(name), crate::MAX_MANIFEST_BYTES)
        {
            if let Some(manifest) = parse_managed_files_manifest(&raw) {
                return Some(manifest);
            }
        }
    }
    None
}

fn write_manifest_if_changed(
    dst_dir: &Path,
    files: &BTreeMap<String, String>,
) -> crate::Result<bool> {
    let manifest = ManagedFilesManifest {
        version: 1,
        files: files.clone(),
    };
    let next = render_managed_files_manifest(&manifest)?;
    let path = dst_dir.join(MANAGED_FILES_MANIFEST);
    if crate::read_to_string_capped(&path, next.len() as u64)
        .ok()
        .as_deref()
        == Some(next.as_str())
    {
        let _ = agents_fs::atomic_file::remove_file_durable(
            &dst_dir.join(LEGACY_MANAGED_FILES_MANIFEST),
        );
        return Ok(false);
    }
    std::fs::create_dir_all(dst_dir).map_err(|e| io_err("create skill dir", e))?;
    // Atomic temp+rename: a torn manifest would make the next
    // sync treat every managed file as user-owned.
    agents_fs::atomic_file::write_file_atomic(&path, next.as_bytes())
        .map_err(|e| io_err("write manifest", e))?;
    let _ =
        agents_fs::atomic_file::remove_file_durable(&dst_dir.join(LEGACY_MANAGED_FILES_MANIFEST));
    Ok(true)
}

fn prune_empty_parent_dirs(root: &Path, rels: &[String]) {
    let mut seen: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    let mut dirs: Vec<PathBuf> = Vec::new();
    for rel in rels {
        let mut dir = Path::new(rel).parent().map(|p| p.to_path_buf());
        while let Some(d) = dir {
            if d.as_os_str().is_empty() {
                break;
            }
            if seen.insert(d.clone()) {
                dirs.push(d.clone());
            }
            dir = d.parent().map(|p| p.to_path_buf());
        }
    }
    dirs.sort_by_key(|d| std::cmp::Reverse(d.components().count()));
    for rel in dirs {
        let _ = agents_fs::atomic_file::remove_dir_durable(&root.join(rel));
    }
}

fn assert_managed_paths_stay_inside(root: &Path, rels: &[String]) -> crate::Result<()> {
    for rel in rels {
        if !managed_path_is_inside(rel) {
            return Err(msg_err(format!(
                "Cannot sync managed path outside skill directory: {rel}"
            )));
        }
        let mut current = root.to_path_buf();
        for segment in rel.replace('\\', "/").split('/') {
            if segment.is_empty() || segment == "." {
                continue;
            }
            current.push(segment);
            match std::fs::symlink_metadata(&current) {
                Ok(info) => {
                    if info.file_type().is_symlink() {
                        return Err(msg_err(format!(
                            "Cannot sync through symbolic link: {}",
                            current.display()
                        )));
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(io_err("stat managed path", e)),
            }
        }
    }
    Ok(())
}

fn sync_directory_files(src_dir: &Path, dst_dir: &Path) -> crate::Result<u64> {
    // Refuse a symlinked or non-directory destination before
    // reading its manifest or writing/pruning anything: the
    // per-file guard below only checks paths *under* `dst_dir`,
    // so a link at `dst_dir` itself would redirect the whole
    // sync (copies, stale-file prune, manifest) into whatever
    // directory it points at. Only the final component is
    // checked — a symlinked install root (the parent) is the
    // user's chosen location and stays allowed. A missing
    // `dst_dir` is created by the copy/manifest writes below.
    match std::fs::symlink_metadata(dst_dir) {
        Ok(info) if info.is_dir() => {}
        Ok(info) if info.file_type().is_symlink() => {
            return Err(msg_err(format!(
                "Cannot sync through symbolic link: {}",
                dst_dir.display()
            )));
        }
        Ok(_) => {
            return Err(msg_err(format!(
                "Cannot sync skill into non-directory: {}",
                dst_dir.display()
            )));
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io_err("stat skill dir", e)),
    }
    let files = list_files_recursive(src_dir)?;
    let src_hashes: BTreeMap<String, String> = files
        .iter()
        .map(|rel| {
            (
                rel.clone(),
                hash_file(&src_dir.join(rel)).unwrap_or_default(),
            )
        })
        .collect();
    assert_managed_paths_stay_inside(
        dst_dir,
        &[
            MANAGED_FILES_MANIFEST.to_string(),
            LEGACY_MANAGED_FILES_MANIFEST.to_string(),
        ],
    )?;
    let previous = read_manifest(dst_dir);
    let mut guard: Vec<String> = vec![
        MANAGED_FILES_MANIFEST.to_string(),
        LEGACY_MANAGED_FILES_MANIFEST.to_string(),
    ];
    guard.extend(files.iter().cloned());
    if let Some(prev) = &previous {
        guard.extend(prev.files.keys().cloned());
    }
    assert_managed_paths_stay_inside(dst_dir, &guard)?;
    let mut changed = 0u64;
    for rel in &files {
        if write_file_if_changed(&src_dir.join(rel), &dst_dir.join(rel))? {
            changed += 1;
        }
    }
    let file_set: std::collections::HashSet<&str> = files.iter().map(String::as_str).collect();
    let mut deleted: Vec<String> = Vec::new();
    if let Some(prev) = &previous {
        for (rel, prev_hash) in &prev.files {
            if file_set.contains(rel.as_str()) {
                continue;
            }
            let dst_path = dst_dir.join(rel);
            if hash_file(&dst_path).as_deref() != Some(prev_hash.as_str()) {
                continue;
            }
            let _ = agents_fs::atomic_file::remove_file_durable(&dst_path);
            deleted.push(rel.clone());
            changed += 1;
        }
    }
    prune_empty_parent_dirs(dst_dir, &deleted);
    if write_manifest_if_changed(dst_dir, &src_hashes)? {
        changed += 1;
    }
    Ok(changed)
}

/// Remove a skill from every target (TS `removeSkill`).
pub fn remove_skill(skill_name: &str, targets: &RemoveSkillTargets) -> crate::Result<()> {
    let mut first_error: Option<crate::AgentsError> = None;
    for root in targets
        .install_dirs
        .iter()
        .chain(std::iter::once(&targets.codex_dir))
    {
        let path = Path::new(root).join(skill_name);
        let result = if path.is_dir() && !path.is_symlink() {
            agents_fs::atomic_file::remove_dir_all_durable(&path)
        } else if path.exists() || path.is_symlink() {
            agents_fs::atomic_file::remove_file_durable(&path)
        } else {
            Ok(())
        };
        if let Err(e) = result {
            if e.kind() == std::io::ErrorKind::NotADirectory {
                continue;
            }
            if first_error.is_none() {
                first_error = Some(io_err("remove skill", e));
            }
        }
    }
    match first_error {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn is_same_directory(a: &Path, b: &Path) -> bool {
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(x), Ok(y)) => x == y,
        _ => false,
    }
}

/// True when the dedicated Codex copy is a legacy leftover, not an active
/// install target (TS `isLegacyCodexCopy`).
pub fn is_legacy_codex_copy(skill_name: &str, targets: &RemoveSkillTargets) -> bool {
    let codex_skill_dir = Path::new(&targets.codex_dir).join(skill_name);
    !targets
        .install_dirs
        .iter()
        .any(|root| is_same_directory(&codex_skill_dir, &Path::new(root).join(skill_name)))
}

fn retire_managed_skill(dst_dir: &Path) -> crate::Result<u64> {
    match std::fs::symlink_metadata(dst_dir) {
        Ok(info) if info.is_dir() => {}
        _ => return Ok(0),
    }
    let Some(manifest) = read_manifest(dst_dir) else {
        return Ok(0);
    };
    let mut guard: Vec<String> = vec![
        MANAGED_FILES_MANIFEST.to_string(),
        LEGACY_MANAGED_FILES_MANIFEST.to_string(),
    ];
    guard.extend(manifest.files.keys().cloned());
    assert_managed_paths_stay_inside(dst_dir, &guard)?;
    let mut removed: Vec<String> = Vec::new();
    for (rel, prev_hash) in &manifest.files {
        let file_path = dst_dir.join(rel);
        if hash_file(&file_path).as_deref() != Some(prev_hash.as_str()) {
            continue;
        }
        agents_fs::atomic_file::remove_file_durable(&file_path)
            .map_err(|e| io_err("retire skill file", e))?;
        removed.push(rel.clone());
    }
    prune_empty_parent_dirs(dst_dir, &removed);
    for name in [MANAGED_FILES_MANIFEST, LEGACY_MANAGED_FILES_MANIFEST] {
        match agents_fs::atomic_file::remove_file_durable(&dst_dir.join(name)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_err("retire manifest", e)),
        }
    }
    match agents_fs::atomic_file::remove_dir_durable(dst_dir) {
        Ok(()) => {}
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::DirectoryNotEmpty | std::io::ErrorKind::NotFound
            ) => {}
        Err(e) => return Err(io_err("retire skill dir", e)),
    }
    Ok(removed.len() as u64 + 1)
}

/// Sync bundled skills into every install dir (TS `syncSkills`).
/// `on_skill_error`, when given, receives per-skill failures instead of
/// the first failure being returned after all skills are attempted.
#[allow(clippy::type_complexity)]
pub fn sync_skills(
    options: &SkillSyncOptions,
    mut on_skill_error: Option<&mut dyn FnMut(&str, &crate::AgentsError)>,
) -> crate::Result<SkillSyncResult> {
    let mut changed_files = 0u64;
    let mut processed_skills = 0u64;
    let mut first_error: Option<crate::AgentsError> = None;
    for skill_name in &options.skill_names {
        let bundle_dir = Path::new(&options.source_dir).join(skill_name);
        if !bundle_dir.is_dir() {
            continue;
        }
        let mut skill_error: Option<crate::AgentsError> = None;
        for install_dir in &options.install_dirs {
            match sync_directory_files(&bundle_dir, &Path::new(install_dir).join(skill_name)) {
                Ok(changed) => changed_files += changed,
                Err(e) => {
                    if skill_error.is_none() {
                        skill_error = Some(e);
                    }
                }
            }
        }
        if skill_error.is_none() {
            let targets = RemoveSkillTargets {
                install_dirs: options.install_dirs.clone(),
                codex_dir: options.codex_dir.clone(),
            };
            if is_legacy_codex_copy(skill_name, &targets) {
                match retire_managed_skill(&Path::new(&options.codex_dir).join(skill_name)) {
                    Ok(changed) => changed_files += changed,
                    Err(e) => skill_error = Some(e),
                }
            }
        }
        match skill_error {
            Some(e) => {
                if let Some(callback) = on_skill_error.as_deref_mut() {
                    callback(skill_name, &e);
                } else if first_error.is_none() {
                    first_error = Some(e);
                }
            }
            None => processed_skills += 1,
        }
    }
    match first_error {
        Some(e) => Err(e),
        None => Ok(SkillSyncResult {
            changed_files,
            processed_skills,
        }),
    }
}

// ---- Operations + paths (port of internal/operations.ts, paths.ts) ----

/// Names the bundle used to ship: never selectable, always scanned so
/// older installs get cleaned up (TS `LEGACY_SKILL_NAMES`).
pub const LEGACY_SKILL_NAMES: [&str; 4] = [
    "paseo-chat",
    "paseo-epic",
    "paseo-orchestrate",
    "paseo-orchestrator",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkillsState {
    NotInstalled,
    UpToDate,
    Drift,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkillOp {
    Add { name: String },
    Update { name: String },
    Delete { name: String },
}

impl SkillOp {
    pub fn name(&self) -> &str {
        match self {
            SkillOp::Add { name } | SkillOp::Update { name } | SkillOp::Delete { name } => name,
        }
    }
    pub fn is_delete(&self) -> bool {
        matches!(self, SkillOp::Delete { .. })
    }
}

/// Where skills come from and where they install (TS `SkillTargets`).
/// Install roots are ordered; append new roots at the end so transaction
/// backup indices stay stable across upgrades.
#[derive(Debug, Clone)]
pub struct SkillTargets {
    pub source_dir: String,
    pub install_dirs: Vec<String>,
    pub codex_dir: String,
}

/// Default targets under `home` (TS `resolveSkillTargets`): `.agents`,
/// `.claude`, `.gemini/config` install roots plus the legacy `.codex`
/// root. The bundled source dir is caller-resolved (packaging-dependent).
pub fn resolve_skill_targets(home: &Path, source_dir: &Path) -> SkillTargets {
    SkillTargets {
        source_dir: source_dir.to_string_lossy().into_owned(),
        install_dirs: vec![
            home.join(".agents/skills").to_string_lossy().into_owned(),
            home.join(".claude/skills").to_string_lossy().into_owned(),
            home.join(".gemini/config/skills")
                .to_string_lossy()
                .into_owned(),
        ],
        codex_dir: home.join(".codex/skills").to_string_lossy().into_owned(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillsStatus {
    pub state: SkillsState,
    pub ops: Vec<SkillOp>,
    /// Every skill the bundle ships, sorted: the selectable catalog.
    pub available: Vec<String>,
    /// Managed skills present in at least one target, sorted.
    pub installed: Vec<String>,
}

fn list_bundled_skills(source_dir: &str) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(source_dir)
        .map(|entries| {
            entries
                .flatten()
                .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .take(4096)
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

fn managed_skill_names(available: &[String]) -> Vec<String> {
    let mut names: Vec<String> = available.to_vec();
    for legacy in LEGACY_SKILL_NAMES {
        if !names.iter().any(|n| n == legacy) {
            names.push(legacy.to_string());
        }
    }
    names.sort();
    names
}

/// Every name owned on disk: shipped now plus shipped before.
pub fn list_managed_skill_names(source_dir: &str) -> Vec<String> {
    managed_skill_names(&list_bundled_skills(source_dir))
}

type SkillFiles = std::collections::HashMap<String, String>;
type TargetSkills = std::collections::HashMap<String, SkillFiles>;

/// Status hashes are cached by stat identity, so a repeated
/// `get_skills_status` stats the trees (added/removed files
/// still show) without re-reading unchanged file contents.
/// The key is the path plus length, mtime, and birth time,
/// and on Unix device/inode/ctime: an atomic-rename replace
/// changes the inode and an in-place edit changes ctime
/// (which userspace cannot reset), so a same-length edit
/// with a restored mtime still misses and drift is detected.
/// The residual hole is the shared fingerprint one: an edit
/// inside one ctime tick with the mtime restored.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SkillHashKey {
    path: PathBuf,
    len: u64,
    modified: Option<std::time::SystemTime>,
    created: Option<std::time::SystemTime>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    ctime: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

/// Entries kept; each is a bounded path plus a hex digest.
/// Past this the oldest quarter is evicted (batch, so
/// eviction is amortized, not a scan per insert).
const MAX_SKILL_HASH_CACHE_ENTRIES: usize = 4096;
/// Longer paths are hashed uncached rather than retained.
const MAX_SKILL_HASH_CACHE_PATH_BYTES: usize = 4096;

impl SkillHashKey {
    fn from_metadata(path: &Path, meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        let (dev, ino, ctime, ctime_nsec) = {
            use std::os::unix::fs::MetadataExt;
            (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec())
        };
        SkillHashKey {
            path: path.to_path_buf(),
            len: meta.len(),
            modified: meta.modified().ok(),
            created: meta.created().ok(),
            #[cfg(unix)]
            dev,
            #[cfg(unix)]
            ino,
            #[cfg(unix)]
            ctime,
            #[cfg(unix)]
            ctime_nsec,
        }
    }

    /// Key for a regular file at `path`; `None` (hash
    /// uncached, preserving `hash_file` semantics) for a
    /// symlink, a non-regular file, a missing file, or an
    /// over-long path. The tree scan already excludes
    /// symlinks; this keeps a swap after the scan uncached.
    fn from_path(path: &Path) -> Option<Self> {
        if path.as_os_str().len() > MAX_SKILL_HASH_CACHE_PATH_BYTES {
            return None;
        }
        let meta = std::fs::symlink_metadata(path).ok()?;
        if !meta.is_file() {
            return None;
        }
        Some(Self::from_metadata(path, &meta))
    }
}

/// Bounded LRU of status hashes, keyed by [`SkillHashKey`].
struct SkillHashCache {
    entries: std::collections::HashMap<SkillHashKey, (String, u64)>,
    tick: u64,
    cap: usize,
}

impl SkillHashCache {
    fn new(cap: usize) -> Self {
        SkillHashCache {
            entries: std::collections::HashMap::new(),
            tick: 0,
            cap: cap.max(1),
        }
    }

    fn get(&mut self, key: &SkillHashKey) -> Option<String> {
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        let (hash, stamp) = self.entries.get_mut(key)?;
        *stamp = tick;
        Some(hash.clone())
    }

    fn insert(&mut self, key: SkillHashKey, hash: String) {
        self.tick = self.tick.wrapping_add(1);
        if !self.entries.contains_key(&key) && self.entries.len() >= self.cap {
            // Evict the oldest quarter in one pass.
            let mut by_age: Vec<(u64, SkillHashKey)> = self
                .entries
                .iter()
                .map(|(key, (_, stamp))| (*stamp, key.clone()))
                .collect();
            by_age.sort_by_key(|(stamp, _)| *stamp);
            for (_, evicted) in by_age.into_iter().take((self.cap / 4).max(1)) {
                self.entries.remove(&evicted);
            }
        }
        self.entries.insert(key, (hash, self.tick));
    }
}

fn skill_hash_cache() -> &'static std::sync::Mutex<SkillHashCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<SkillHashCache>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(SkillHashCache::new(MAX_SKILL_HASH_CACHE_ENTRIES)))
}

/// Hash through `cache`: a hit returns without calling
/// `compute` (no file read); a miss computes outside the
/// cache lock and stores the result only when `compute`
/// reports the file identity stayed stable while reading.
fn hash_with_cache(
    path: &Path,
    key: SkillHashKey,
    cache: &std::sync::Mutex<SkillHashCache>,
    compute: impl FnOnce(&Path, &SkillHashKey) -> Option<(String, bool)>,
) -> Option<String> {
    if let Some(hash) = cache.lock().unwrap().get(&key) {
        return Some(hash);
    }
    let (hash, cacheable) = compute(path, &key)?;
    if cacheable {
        cache.lock().unwrap().insert(key, hash.clone());
    }
    Some(hash)
}

/// `hash_file` through the status cache. The opened handle
/// must match the keyed identity before and after the read,
/// so a file swapped or edited mid-hash is never cached
/// under a stale identity.
fn hash_file_cached(path: &Path) -> Option<String> {
    let Some(key) = SkillHashKey::from_path(path) else {
        return hash_file(path);
    };
    hash_with_cache(path, key, skill_hash_cache(), |path, key| {
        let mut file = crate::open_regular_file(path).ok()?;
        let before = file.metadata().ok()?;
        let hash = hash_open_file(&mut file)?;
        let after = file.metadata().ok()?;
        let stable = SkillHashKey::from_metadata(path, &before) == *key
            && SkillHashKey::from_metadata(path, &after) == *key;
        Some((hash, stable))
    })
}

fn hash_skill_dir(skill_dir: &Path) -> Option<SkillFiles> {
    if !skill_dir.is_dir() {
        return None;
    }
    let rels = list_files_recursive(skill_dir).ok()?;
    let mut files = SkillFiles::new();
    for rel in rels {
        let hash = hash_file_cached(&skill_dir.join(&rel))?;
        files.insert(rel, hash);
    }
    Some(files)
}

fn hash_skills(root: &str, names: &[String]) -> TargetSkills {
    let mut out = TargetSkills::new();
    for name in names {
        if let Some(files) = hash_skill_dir(&Path::new(root).join(name)) {
            out.insert(name.clone(), files);
        }
    }
    out
}

fn bundle_files_match(bundle: &SkillFiles, disk: &SkillFiles) -> bool {
    bundle.iter().all(|(rel, sha)| disk.get(rel) == Some(sha))
}

/// Diff bundle vs install dirs for `selection` (TS `getSkillsStatus`).
pub fn get_skills_status(
    targets: &SkillTargets,
    selection: &SkillSelection,
) -> crate::Result<SkillsStatus> {
    let available = list_bundled_skills(&targets.source_dir);
    let names = managed_skill_names(&available);
    let bundle = hash_skills(&targets.source_dir, &available);
    let codex_disk = hash_skills(&targets.codex_dir, &names);
    let disks: Vec<TargetSkills> = targets
        .install_dirs
        .iter()
        .map(|root| hash_skills(root, &names))
        .collect();
    let desired: std::collections::HashSet<&str> = match selection {
        SkillSelection::All => available.iter().map(String::as_str).collect(),
        SkillSelection::Custom { skills } => {
            let wanted: std::collections::HashSet<&str> =
                skills.iter().map(String::as_str).collect();
            available
                .iter()
                .map(String::as_str)
                .filter(|name| wanted.contains(name))
                .collect()
        }
    };

    let mut ops: Vec<SkillOp> = Vec::new();
    for name in &names {
        let installed_targets: Vec<&SkillFiles> =
            disks.iter().filter_map(|disk| disk.get(name)).collect();
        if desired.contains(name.as_str()) {
            if let Some(bundle_files) = bundle.get(name) {
                if installed_targets.len() < disks.len() {
                    ops.push(SkillOp::Add { name: name.clone() });
                } else if installed_targets
                    .iter()
                    .any(|files| !bundle_files_match(bundle_files, files))
                {
                    ops.push(SkillOp::Update { name: name.clone() });
                }
            }
        } else if !installed_targets.is_empty() {
            ops.push(SkillOp::Delete { name: name.clone() });
        }
    }
    let remove_targets = RemoveSkillTargets {
        install_dirs: targets.install_dirs.clone(),
        codex_dir: targets.codex_dir.clone(),
    };
    let mut op_names: std::collections::HashSet<String> =
        ops.iter().map(|op| op.name().to_string()).collect();
    for name in codex_disk.keys() {
        if op_names.contains(name.as_str()) {
            continue;
        }
        if !is_legacy_codex_copy(name, &remove_targets) {
            continue;
        }
        if !desired.contains(name.as_str()) {
            op_names.insert(name.clone());
            ops.push(SkillOp::Delete { name: name.clone() });
        } else if read_manifest(&Path::new(&targets.codex_dir).join(name)).is_some() {
            op_names.insert(name.clone());
            ops.push(SkillOp::Update { name: name.clone() });
        }
    }
    ops.sort_by(|a, b| a.name().cmp(b.name()));

    let installed: Vec<String> = names
        .iter()
        .filter(|name| {
            disks.iter().any(|disk| disk.contains_key(*name)) || codex_disk.contains_key(*name)
        })
        .cloned()
        .collect();
    let any_installed = disks.iter().any(|disk| !disk.is_empty()) || !codex_disk.is_empty();
    let state = if !any_installed {
        SkillsState::NotInstalled
    } else if ops.is_empty() {
        SkillsState::UpToDate
    } else {
        SkillsState::Drift
    };
    Ok(SkillsStatus {
        state,
        ops,
        available,
        installed,
    })
}

fn apply_skills(
    targets: &SkillTargets,
    selection: &SkillSelection,
    plan: SkillsStatus,
) -> crate::Result<SkillsStatus> {
    let writes: Vec<String> = plan
        .ops
        .iter()
        .filter(|op| !op.is_delete())
        .map(|op| op.name().to_string())
        .collect();
    if !writes.is_empty() {
        sync_skills(
            &SkillSyncOptions {
                source_dir: targets.source_dir.clone(),
                install_dirs: targets.install_dirs.clone(),
                codex_dir: targets.codex_dir.clone(),
                skill_names: writes,
            },
            None,
        )?;
    }
    for op in &plan.ops {
        if op.is_delete() {
            remove_skill(
                op.name(),
                &RemoveSkillTargets {
                    install_dirs: targets.install_dirs.clone(),
                    codex_dir: targets.codex_dir.clone(),
                },
            )?;
        }
    }
    get_skills_status(targets, selection)
}

/// Apply the full plan, or exactly `plan` when given so a confirmed plan
/// is the applied plan (TS `installSkills`).
pub fn install_skills(
    targets: &SkillTargets,
    selection: &SkillSelection,
    plan: Option<SkillsStatus>,
) -> crate::Result<SkillsStatus> {
    let plan = match plan {
        Some(plan) => plan,
        None => get_skills_status(targets, selection)?,
    };
    apply_skills(targets, selection, plan)
}

fn non_destructive(mut status: SkillsStatus) -> SkillsStatus {
    status.ops.retain(|op| !op.is_delete());
    status
}

/// Converge adds/updates only; never delete (TS `updateSkills`).
pub fn update_skills(
    targets: &SkillTargets,
    selection: &SkillSelection,
) -> crate::Result<SkillsStatus> {
    let status = get_skills_status(targets, selection)?;
    apply_skills(targets, selection, non_destructive(status))
}

/// Repair drift automatically; removal stays interactive because managed
/// directories can contain user files (TS `autoUpdateInstalledSkills`).
pub fn auto_update_installed_skills(
    targets: &SkillTargets,
    selection: &SkillSelection,
) -> crate::Result<SkillsStatus> {
    let status = get_skills_status(targets, selection)?;
    if status.state != SkillsState::Drift {
        return Ok(status);
    }
    apply_skills(targets, selection, non_destructive(status))
}

/// Remove every managed skill, attempting all before failing
/// (TS `uninstallSkills`).
pub fn uninstall_skills(
    targets: &SkillTargets,
    selection: &SkillSelection,
) -> crate::Result<SkillsStatus> {
    let available = list_bundled_skills(&targets.source_dir);
    let mut first_error: Option<crate::AgentsError> = None;
    for name in managed_skill_names(&available) {
        if let Err(e) = remove_skill(
            &name,
            &RemoveSkillTargets {
                install_dirs: targets.install_dirs.clone(),
                codex_dir: targets.codex_dir.clone(),
            },
        ) {
            if first_error.is_none() {
                first_error = Some(e);
            }
        }
    }
    match first_error {
        Some(e) => Err(e),
        None => get_skills_status(targets, selection),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn coerce_skill_names_filters_and_sorts_utf16() {
        assert_eq!(
            coerce_skill_names(&json!(["b", "a", "b", "  padded  ", "", 3, null])),
            vec!["a", "b", "padded"]
        );
        assert_eq!(coerce_skill_names(&json!("nope")), Vec::<String>::new());
        assert_eq!(coerce_skill_names(&json!(null)), Vec::<String>::new());
        assert_eq!(coerce_skill_names(&json!([])), Vec::<String>::new());
    }

    #[test]
    fn coerce_skill_names_uses_js_trim_semantics() {
        // Kernel semantics: JS trim() strips U+FEFF, Rust trim() does not.
        assert_eq!(
            coerce_skill_names(&json!(["\u{feff}bom\u{feff}"])),
            vec!["bom"]
        );
    }

    #[test]
    fn coerce_skill_names_matches_ts_utf16_order_for_non_bmp() {
        // TS: ["�", "😀", "z"].sort() === ["z", "😀", "�"] (UTF-16 code units:
        // z=0x007A, 😀=[0xD83D,0xDE00], �=0xFFFD). Byte order would give
        // ["z", "�", "😀"] instead — this is the divergence the sort exists to avoid.
        assert_eq!(
            coerce_skill_names(&json!(["�", "😀", "z"])),
            vec!["z", "😀", "�"]
        );
    }

    #[test]
    fn strict_skill_selection_rejects_widening_coercions() {
        use serde_json::json;
        assert_eq!(
            parse_skill_selection_strict(&json!({"mode": "all"})).unwrap(),
            SkillSelection::All
        );
        assert_eq!(
            parse_skill_selection_strict(&json!({"mode": "custom", "skills": ["b", "a", "b"]}))
                .unwrap(),
            SkillSelection::Custom {
                skills: vec!["a".into(), "b".into()]
            }
        );
        for bad in [
            json!(null),
            json!("custom"),
            json!({"mode": "some"}),
            json!({"mode": "custom"}),
            json!({"mode": "custom", "skills": ["a", 3]}),
            json!({"mode": "custom", "skills": [""]}),
            json!({"mode": "all", "skills": ["a"]}),
            json!({"mode": "all", "extra": true}),
        ] {
            assert!(parse_skill_selection_strict(&bad).is_err(), "{bad}");
        }
        // A long unknown key echoes truncated, not at length.
        let long_key = "k".repeat(500);
        let mut obj = serde_json::Map::new();
        obj.insert("mode".into(), json!("all"));
        obj.insert(long_key, json!(true));
        let err = parse_skill_selection_strict(&Value::Object(obj)).unwrap_err();
        assert!(err.contains("[truncated, 500 bytes total]"), "{err}");
        assert!(err.len() < 300, "echo bounded: {} bytes", err.len());
    }

    #[test]
    fn coerce_skill_selection_matches_ts_contract_inputs() {
        // Inputs taken from selection-store.rust-contract.test.ts.
        assert_eq!(coerce_skill_selection(&json!(null)), SkillSelection::All);
        assert_eq!(coerce_skill_selection(&json!(42)), SkillSelection::All);
        assert_eq!(
            coerce_skill_selection(&json!("custom")),
            SkillSelection::All
        );
        assert_eq!(coerce_skill_selection(&json!([])), SkillSelection::All);
        assert_eq!(
            coerce_skill_selection(&json!({ "mode": "all" })),
            SkillSelection::All
        );
        assert_eq!(
            coerce_skill_selection(&json!({
                "mode": "custom",
                "skills": ["b", "a", "b", "  padded  ", "", 3, null]
            })),
            SkillSelection::Custom {
                skills: vec!["a".into(), "b".into(), "padded".into()]
            }
        );
        assert_eq!(
            coerce_skill_selection(&json!({ "mode": "custom" })),
            SkillSelection::Custom { skills: vec![] }
        );
        assert_eq!(
            coerce_skill_selection(&json!({ "mode": "custom", "skills": "nope" })),
            SkillSelection::Custom { skills: vec![] }
        );
        assert_eq!(
            coerce_skill_selection(&json!({ "mode": "weird", "skills": ["x"] })),
            SkillSelection::All
        );
        assert_eq!(
            coerce_skill_selection(&json!({ "skills": ["orphan"] })),
            SkillSelection::All
        );
        assert_eq!(
            coerce_skill_selection(&json!({ "mode": "custom", "skills": ["�", "😀", "z"] })),
            SkillSelection::Custom {
                skills: vec!["z".into(), "😀".into(), "�".into()]
            }
        );
    }

    #[test]
    fn selection_serializes_to_ts_wire_shape() {
        assert_eq!(
            serde_json::to_string(&SkillSelection::All).unwrap(),
            r#"{"mode":"all"}"#
        );
        assert_eq!(
            serde_json::to_string(&SkillSelection::Custom {
                skills: vec!["a".into()]
            })
            .unwrap(),
            r#"{"mode":"custom","skills":["a"]}"#
        );
        assert_eq!(
            serde_json::from_str::<SkillSelection>(r#"{"mode":"custom","skills":["b","a"]}"#)
                .unwrap(),
            SkillSelection::Custom {
                skills: vec!["b".into(), "a".into()]
            }
        );
    }

    #[test]
    fn manifest_round_trip_and_rejection() {
        let raw = "{\n  \"version\": 1,\n  \"files\": {\n    \"SKILL.md\": \"abc123\"\n  }\n}\n";
        let parsed = parse_managed_files_manifest(raw).unwrap();
        assert_eq!(parsed.version, 1);
        assert_eq!(
            parsed.files.get("SKILL.md").map(String::as_str),
            Some("abc123")
        );
        assert_eq!(render_managed_files_manifest(&parsed).unwrap(), raw);
        assert!(parse_managed_files_manifest("not json").is_none());
        assert!(parse_managed_files_manifest(r#"{"version":2,"files":{}}"#).is_none());
        assert!(parse_managed_files_manifest(r#"{"version":1,"files":[]}"#).is_none());
        assert!(parse_managed_files_manifest(r#"{"version":1}"#).is_none());
    }

    #[test]
    fn managed_path_guard() {
        assert!(managed_path_is_inside("SKILL.md"));
        assert!(managed_path_is_inside("sub/dir/file.txt"));
        assert!(managed_path_is_inside("./SKILL.md"));
        assert!(!managed_path_is_inside(".."));
        assert!(!managed_path_is_inside("../escape.txt"));
        assert!(!managed_path_is_inside("sub/../../escape.txt"));
        assert!(!managed_path_is_inside("/absolute.txt"));
        assert!(!managed_path_is_inside(""));
    }

    #[cfg(unix)]
    #[test]
    fn copy_temp_and_backup_dest_are_owner_only_before_writing() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        // Temp: 0600 at creation, whatever the umask.
        let (temp_path, _temp) = create_private_temp(dir.path()).unwrap();
        let mode = std::fs::metadata(&temp_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        // Backup dest: a pre-existing world-readable file is
        // tightened before copied bytes land; a fresh one is
        // created 0600.
        let loose = dir.path().join("loose.md");
        std::fs::write(&loose, "old").unwrap();
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o666)).unwrap();
        let _dest = create_private_dest(&loose).unwrap();
        let mode = std::fs::metadata(&loose).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let fresh = dir.path().join("fresh.md");
        let _dest = create_private_dest(&fresh).unwrap();
        let mode = std::fs::metadata(&fresh).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        // End to end: the source mode still wins after the copy.
        let src = dir.path().join("src.md");
        std::fs::write(&src, "body").unwrap();
        std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o640)).unwrap();
        let dst = dir.path().join("out/dst.md");
        copy_atomic(&src, &dst).unwrap();
        let mode = std::fs::metadata(&dst).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o640);
        assert_eq!(std::fs::read_to_string(&dst).unwrap(), "body");
    }

    // ---- sync engine tests, ported from sync.test.ts (12 cases) ----
    fn write(path: &std::path::Path, content: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    fn opts(
        src: &std::path::Path,
        install: &std::path::Path,
        codex: &std::path::Path,
        names: &[&str],
    ) -> SkillSyncOptions {
        SkillSyncOptions {
            source_dir: src.to_string_lossy().into(),
            install_dirs: vec![install.to_string_lossy().into()],
            codex_dir: codex.to_string_lossy().into(),
            skill_names: names.iter().map(|s| s.to_string()).collect(),
        }
    }
    #[test]
    fn sync_installs_overwrites_and_noop_resync() {
        let dir = tempfile::tempdir().unwrap();
        let (src, install, codex) = (
            dir.path().join("src"),
            dir.path().join("install"),
            dir.path().join("codex"),
        );
        write(&src.join("alpha/SKILL.md"), "v1");
        write(&src.join("alpha/references/ref.md"), "ref");
        write(&install.join("alpha/SKILL.md"), "old");
        let r = sync_skills(&opts(&src, &install, &codex, &["alpha"]), None).unwrap();
        assert_eq!(r.processed_skills, 1);
        assert!(r.changed_files >= 2);
        assert_eq!(
            std::fs::read_to_string(install.join("alpha/SKILL.md")).unwrap(),
            "v1"
        );
        assert_eq!(
            std::fs::read_to_string(install.join("alpha/references/ref.md")).unwrap(),
            "ref"
        );
        let r2 = sync_skills(&opts(&src, &install, &codex, &["alpha"]), None).unwrap();
        assert_eq!(r2.changed_files, 0, "no-op resync");
    }
    #[test]
    fn sync_prunes_stale_managed_preserves_user_files_and_untouched_skills() {
        let dir = tempfile::tempdir().unwrap();
        let (src, install, codex) = (
            dir.path().join("src"),
            dir.path().join("install"),
            dir.path().join("codex"),
        );
        write(&src.join("alpha/SKILL.md"), "v1");
        write(&src.join("alpha/stale.md"), "stale");
        write(&install.join("other/SKILL.md"), "keep-me");
        sync_skills(&opts(&src, &install, &codex, &["alpha"]), None).unwrap();
        std::fs::remove_file(src.join("alpha/stale.md")).unwrap();
        write(&install.join("alpha/user.md"), "mine");
        // user edits a managed file: it must be preserved, not pruned/overwritten silently on removal
        sync_skills(&opts(&src, &install, &codex, &["alpha"]), None).unwrap();
        assert!(
            !install.join("alpha/stale.md").exists(),
            "stale managed pruned"
        );
        assert_eq!(
            std::fs::read_to_string(install.join("alpha/user.md")).unwrap(),
            "mine"
        );
        assert_eq!(
            std::fs::read_to_string(install.join("other/SKILL.md")).unwrap(),
            "keep-me"
        );
    }
    #[test]
    fn sync_skips_missing_bundle_and_missing_source() {
        let dir = tempfile::tempdir().unwrap();
        let (src, install, codex) = (
            dir.path().join("src"),
            dir.path().join("install"),
            dir.path().join("codex"),
        );
        write(&install.join("gone/SKILL.md"), "still-here");
        let r = sync_skills(&opts(&src, &install, &codex, &["gone", "missing"]), None).unwrap();
        assert_eq!(r.processed_skills, 0);
        assert_eq!(
            std::fs::read_to_string(install.join("gone/SKILL.md")).unwrap(),
            "still-here"
        );
    }
    #[test]
    fn legacy_manifest_read_and_migrated_on_sync() {
        let dir = tempfile::tempdir().unwrap();
        let (src, install, codex) = (
            dir.path().join("src"),
            dir.path().join("install"),
            dir.path().join("codex"),
        );
        write(&src.join("alpha/SKILL.md"), "v2");
        write(&install.join("alpha/SKILL.md"), "v1");
        write(&install.join("alpha/stale.md"), "stale");
        let manifest = render_managed_files_manifest(&ManagedFilesManifest {
            version: 1,
            files: BTreeMap::from([
                (
                    "SKILL.md".into(),
                    hash_file(&install.join("alpha/SKILL.md")).unwrap(),
                ),
                (
                    "stale.md".into(),
                    hash_file(&install.join("alpha/stale.md")).unwrap(),
                ),
            ]),
        })
        .unwrap();
        write(
            &install.join("alpha").join(LEGACY_MANAGED_FILES_MANIFEST),
            &manifest,
        );
        sync_skills(&opts(&src, &install, &codex, &["alpha"]), None).unwrap();
        assert!(!install.join("alpha/stale.md").exists());
        assert!(install.join("alpha").join(MANAGED_FILES_MANIFEST).exists());
        assert!(!install
            .join("alpha")
            .join(LEGACY_MANAGED_FILES_MANIFEST)
            .exists());
        assert_eq!(
            list_files_recursive(&install.join("alpha")).unwrap(),
            vec!["SKILL.md".to_string()]
        );
    }
    #[test]
    fn sync_reports_per_skill_errors_via_callback() {
        let dir = tempfile::tempdir().unwrap();
        let (src, install, codex) = (
            dir.path().join("src"),
            dir.path().join("install"),
            dir.path().join("codex"),
        );
        write(&src.join("alpha/SKILL.md"), "v1");
        // install root is a regular file: syncing under it must fail per-skill
        write(&install, "not-a-dir");
        let mut errors: Vec<String> = Vec::new();
        let r = sync_skills(
            &opts(&src, &install, &codex, &["alpha"]),
            Some(&mut |name: &str, _e: &crate::AgentsError| errors.push(name.to_string())),
        )
        .unwrap();
        assert_eq!(r.processed_skills, 0);
        assert_eq!(errors, vec!["alpha".to_string()]);
    }
    #[cfg(unix)]
    #[test]
    fn sync_refuses_symlinked_skill_dir_without_touching_target() {
        // A link at the skill directory itself must refuse the
        // sync before any copy, stale-file prune, or manifest
        // write lands in the link target.
        let dir = tempfile::tempdir().unwrap();
        let (src, install, codex) = (
            dir.path().join("src"),
            dir.path().join("install"),
            dir.path().join("codex"),
        );
        write(&src.join("alpha/SKILL.md"), "v1");
        write(&src.join("alpha/new.md"), "new");
        let victim = dir.path().join("victim");
        write(&victim.join("SKILL.md"), "victim");
        write(&victim.join("stale.md"), "stale");
        // A manifest naming stale.md with its real hash: a sync
        // that followed the link would prune it.
        let manifest = render_managed_files_manifest(&ManagedFilesManifest {
            version: 1,
            files: BTreeMap::from([(
                "stale.md".to_string(),
                hash_file(&victim.join("stale.md")).unwrap(),
            )]),
        })
        .unwrap();
        write(&victim.join(MANAGED_FILES_MANIFEST), &manifest);
        std::fs::create_dir_all(&install).unwrap();
        std::os::unix::fs::symlink(&victim, install.join("alpha")).unwrap();
        let err = sync_skills(&opts(&src, &install, &codex, &["alpha"]), None).unwrap_err();
        assert!(err.to_string().contains("symbolic link"), "{err}");
        assert!(install.join("alpha").is_symlink(), "link itself kept");
        assert_eq!(
            std::fs::read_to_string(victim.join("SKILL.md")).unwrap(),
            "victim",
            "no copy through the link"
        );
        assert!(
            victim.join("stale.md").exists(),
            "no prune through the link"
        );
        assert!(!victim.join("new.md").exists(), "no new file in target");
        assert_eq!(
            std::fs::read_to_string(victim.join(MANAGED_FILES_MANIFEST)).unwrap(),
            manifest,
            "manifest not rewritten through the link"
        );
        // A dangling link is refused too, and its target is
        // not created.
        write(&src.join("beta/SKILL.md"), "b1");
        let gone = dir.path().join("gone");
        std::os::unix::fs::symlink(&gone, install.join("beta")).unwrap();
        let err = sync_skills(&opts(&src, &install, &codex, &["beta"]), None).unwrap_err();
        assert!(err.to_string().contains("symbolic link"), "{err}");
        assert!(install.join("beta").is_symlink());
        assert!(!gone.exists(), "dangling target not created");
    }
    #[test]
    fn sync_refuses_non_directory_skill_dir() {
        let dir = tempfile::tempdir().unwrap();
        let (src, install, codex) = (
            dir.path().join("src"),
            dir.path().join("install"),
            dir.path().join("codex"),
        );
        write(&src.join("alpha/SKILL.md"), "v1");
        write(&install.join("alpha"), "mine");
        let err = sync_skills(&opts(&src, &install, &codex, &["alpha"]), None).unwrap_err();
        assert!(err.to_string().contains("non-directory"), "{err}");
        assert_eq!(
            std::fs::read_to_string(install.join("alpha")).unwrap(),
            "mine",
            "pre-existing file untouched"
        );
    }
    #[cfg(unix)]
    #[test]
    fn sync_allows_symlinked_install_root() {
        // Only the skill directory itself is refused as a link;
        // a symlinked install root (parent) is the user's chosen
        // location and syncs normally.
        let dir = tempfile::tempdir().unwrap();
        let (src, codex) = (dir.path().join("src"), dir.path().join("codex"));
        write(&src.join("alpha/SKILL.md"), "v1");
        let real_root = dir.path().join("real-root");
        std::fs::create_dir_all(&real_root).unwrap();
        let install = dir.path().join("install");
        std::os::unix::fs::symlink(&real_root, &install).unwrap();
        let r = sync_skills(&opts(&src, &install, &codex, &["alpha"]), None).unwrap();
        assert_eq!(r.processed_skills, 1);
        assert_eq!(
            std::fs::read_to_string(real_root.join("alpha/SKILL.md")).unwrap(),
            "v1"
        );
        assert!(!real_root.join("alpha").is_symlink());
        assert!(real_root
            .join("alpha")
            .join(MANAGED_FILES_MANIFEST)
            .exists());
    }
    #[test]
    fn remove_skill_all_targets_and_missing_ok() {
        let dir = tempfile::tempdir().unwrap();
        let (install, codex) = (dir.path().join("install"), dir.path().join("codex"));
        write(&install.join("alpha/SKILL.md"), "x");
        write(&codex.join("alpha/SKILL.md"), "x");
        let targets = RemoveSkillTargets {
            install_dirs: vec![install.to_string_lossy().into()],
            codex_dir: codex.to_string_lossy().into(),
        };
        remove_skill("alpha", &targets).unwrap();
        assert!(!install.join("alpha").exists() && !codex.join("alpha").exists());
        remove_skill("alpha", &targets).unwrap(); // missing: no throw
    }

    #[test]
    fn operations_status_install_update_uninstall() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        write(&src.join("alpha/SKILL.md"), "v1");
        write(&src.join("beta/SKILL.md"), "b1");
        let targets = resolve_skill_targets(dir.path(), &src);
        assert!(targets.install_dirs[0].ends_with(".agents/skills"));
        assert!(targets.install_dirs[2].ends_with(".gemini/config/skills"));
        assert!(targets.codex_dir.ends_with(".codex/skills"));

        let status = get_skills_status(&targets, &SkillSelection::All).unwrap();
        assert_eq!(status.state, SkillsState::NotInstalled);
        assert_eq!(status.available, vec!["alpha", "beta"]);
        assert_eq!(status.ops.len(), 2);

        let status = install_skills(&targets, &SkillSelection::All, None).unwrap();
        assert_eq!(status.state, SkillsState::UpToDate);
        assert_eq!(status.installed, vec!["alpha", "beta"]);

        // Custom selection dropping beta plans a delete; update must not
        // apply it, install (confirmed plan) must.
        let custom = SkillSelection::Custom {
            skills: vec!["alpha".into()],
        };
        let status = get_skills_status(&targets, &custom).unwrap();
        assert_eq!(status.state, SkillsState::Drift);
        assert!(status
            .ops
            .iter()
            .any(|op| op.is_delete() && op.name() == "beta"));
        let status = update_skills(&targets, &custom).unwrap();
        assert!(
            status.installed.contains(&"beta".to_string()),
            "update is non-destructive"
        );
        let status = install_skills(&targets, &custom, None).unwrap();
        assert_eq!(status.installed, vec!["alpha"]);
        assert_eq!(status.state, SkillsState::UpToDate);

        // Drift repair: corrupt alpha, auto-update restores it.
        let alpha = Path::new(&targets.install_dirs[0]).join("alpha/SKILL.md");
        std::fs::write(&alpha, "corrupt").unwrap();
        let status = auto_update_installed_skills(&targets, &custom).unwrap();
        assert_eq!(status.state, SkillsState::UpToDate);
        assert_eq!(std::fs::read_to_string(&alpha).unwrap(), "v1");

        let status = uninstall_skills(&targets, &SkillSelection::All).unwrap();
        assert_eq!(status.state, SkillsState::NotInstalled);
        assert!(status.installed.is_empty());
    }

    #[test]
    fn operations_legacy_names_scanned_for_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        write(&src.join("alpha/SKILL.md"), "v1");
        let targets = resolve_skill_targets(dir.path(), &src);
        // Old install of a retired name.
        write(
            &Path::new(&targets.install_dirs[0]).join("paseo-chat/SKILL.md"),
            "old",
        );
        let status = get_skills_status(&targets, &SkillSelection::All).unwrap();
        assert!(status
            .ops
            .iter()
            .any(|op| op.is_delete() && op.name() == "paseo-chat"));
        assert!(list_managed_skill_names(&targets.source_dir).contains(&"paseo-chat".to_string()));
    }

    #[test]
    fn status_hash_cache_second_read_hits_and_drift_misses() {
        // Counting compute: the second hash of an unchanged
        // file must not read it again; a same-length edit
        // with the mtime restored must miss (ctime/inode in
        // the key) and recompute.
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("SKILL.md");
        std::fs::write(&file, "v1-content").unwrap();
        let cache = std::sync::Mutex::new(SkillHashCache::new(16));
        let computes = std::cell::Cell::new(0usize);
        let hash = |cache: &std::sync::Mutex<SkillHashCache>| {
            let key = SkillHashKey::from_path(&file).unwrap();
            hash_with_cache(&file, key, cache, |path, _| {
                computes.set(computes.get() + 1);
                hash_file(path).map(|hash| (hash, true))
            })
            .unwrap()
        };
        let first = hash(&cache);
        assert_eq!(hash(&cache), first);
        assert_eq!(computes.get(), 1, "unchanged file re-read on second status");

        let mtime = std::fs::metadata(&file).unwrap().modified().unwrap();
        // Past ctime granularity on coarse filesystems.
        std::thread::sleep(std::time::Duration::from_millis(10));
        std::fs::write(&file, "v2-content").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        let drifted = hash(&cache);
        assert_eq!(
            computes.get(),
            2,
            "same-length restored-mtime edit hit cache"
        );
        assert_ne!(drifted, first);
        // And the new identity is itself cached.
        assert_eq!(hash(&cache), drifted);
        assert_eq!(computes.get(), 2);
    }

    #[test]
    fn status_hash_cache_is_bounded_lru() {
        fn key(path: &str) -> SkillHashKey {
            SkillHashKey {
                path: PathBuf::from(path),
                len: 1,
                modified: None,
                created: None,
                #[cfg(unix)]
                dev: 0,
                #[cfg(unix)]
                ino: 0,
                #[cfg(unix)]
                ctime: 0,
                #[cfg(unix)]
                ctime_nsec: 0,
            }
        }
        let mut cache = SkillHashCache::new(4);
        for name in ["a", "b", "c", "d"] {
            cache.insert(key(name), name.to_string());
        }
        // Touch "a": "b" is now the oldest and evicts first.
        assert_eq!(cache.get(&key("a")).as_deref(), Some("a"));
        cache.insert(key("e"), "e".to_string());
        assert!(cache.entries.len() <= 4);
        assert!(cache.get(&key("a")).is_some(), "recently used evicted");
        assert!(cache.get(&key("b")).is_none(), "oldest survived eviction");
        // Sustained inserts never grow past the cap.
        for i in 0..100 {
            cache.insert(key(&format!("k{i}")), "x".to_string());
            assert!(cache.entries.len() <= 4);
        }
    }

    #[test]
    fn status_repeated_unchanged_then_same_length_drift_detected() {
        // End to end through get_skills_status: repeated
        // status of an unchanged install stays up to date,
        // and a same-length edit with restored mtime is
        // drift, not a stale cache hit.
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        write(&src.join("alpha/SKILL.md"), "v1-content");
        let targets = resolve_skill_targets(dir.path(), &src);
        let status = install_skills(&targets, &SkillSelection::All, None).unwrap();
        assert_eq!(status.state, SkillsState::UpToDate);
        let again = get_skills_status(&targets, &SkillSelection::All).unwrap();
        assert_eq!(again, status);

        let installed = Path::new(&targets.install_dirs[0]).join("alpha/SKILL.md");
        let mtime = std::fs::metadata(&installed).unwrap().modified().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
        std::fs::write(&installed, "v2-content").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&installed)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        let drift = get_skills_status(&targets, &SkillSelection::All).unwrap();
        assert_eq!(drift.state, SkillsState::Drift);
        assert!(drift
            .ops
            .iter()
            .any(|op| matches!(op, SkillOp::Update { name } if name == "alpha")));
    }

    #[test]
    fn tree_walk_caps_sparse_deep_and_many() {
        // Sparse: logical length counts, so a sparse file past
        // the byte cap fails the walk without being read.
        let dir = tempfile::tempdir().unwrap();
        let sparse = dir.path().join("big.bin");
        std::fs::File::create(&sparse)
            .unwrap()
            .set_len(SKILL_TREE_CAPS.max_total_bytes + 1)
            .unwrap();
        let err = list_files_recursive(dir.path()).unwrap_err();
        assert!(err.to_string().contains("maximum total size"), "{err}");

        // Deep: nesting past the depth cap fails closed (and
        // the iterative walk never recurses on it).
        let dir = tempfile::tempdir().unwrap();
        let mut deep = dir.path().to_path_buf();
        for _ in 0..(SKILL_TREE_CAPS.max_depth + 8) {
            deep.push("d");
        }
        std::fs::create_dir_all(&deep).unwrap();
        std::fs::write(deep.join("SKILL.md"), "x").unwrap();
        let err = list_files_recursive(dir.path()).unwrap_err();
        assert!(err.to_string().contains("maximum depth"), "{err}");

        // Many: entry count and total bytes, with small caps.
        let dir = tempfile::tempdir().unwrap();
        for i in 0..20 {
            std::fs::write(dir.path().join(format!("f{i}.md")), "0123456789").unwrap();
        }
        let caps = SkillTreeCaps {
            max_depth: 32,
            max_entries: 8,
            max_total_bytes: u64::MAX,
        };
        let err = scan_skill_tree(dir.path(), caps).unwrap_err();
        assert!(err.to_string().contains("maximum of 8 entries"), "{err}");
        let caps = SkillTreeCaps {
            max_depth: 32,
            max_entries: usize::MAX,
            max_total_bytes: 50,
        };
        let err = scan_skill_tree(dir.path(), caps).unwrap_err();
        assert!(err.to_string().contains("maximum total size"), "{err}");
        // Under every cap the same tree scans whole.
        assert_eq!(
            scan_skill_tree(dir.path(), SKILL_TREE_CAPS).unwrap().len(),
            20
        );
    }
}
