//! Connected-host registry (issue #3): persistent server
//! identity plus the `hosts.json` registration store.
//!
//! Credentials live in `hosts.json`, written atomically with mode 0600.
//! Mutations reload under an exclusive flock on the sibling
//! `hosts.json.lock` (`agents_fs::file_lock::update_json_atomic`),
//! so daemon and CLI writers sharing a home cannot lose each
//! other's registrations. Pure reads first try a lock-free fast
//! path (generation + fingerprint sampled around the load) and
//! fall back to the instance mutex if the file moved mid-read:
//! the atomic rename always exposes a complete old or new file,
//! so a read never queues behind a writer's flock wait.
//! Read APIs return a safe view that never includes the credential.
//! The authenticated producer owns its source key: repeating an
//! unchanged add returns the saved entry (including a user's disabled
//! state); changed input requires an explicit update. The physical
//! link lives in `agents-host-link`; multiplexing and routed scopes
//! build on this store. See `docs/connected-hosts.md`.

use crate::commit_gate::{claim_guard, CommitGuard};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub const HOSTS_FILENAME: &str = "hosts.json";
pub const SERVER_ID_FILENAME: &str = "server-id";
pub const MAX_HOST_REGISTRATIONS: usize = 64;
/// Field caps enforced before a registration is persisted
/// (`hosts.json` is echoed in host views and read on every link
/// connect, so unbounded fields are unbounded state).
/// Producer cap is wider than the other identity fields: a routed
/// producer is `route:<principal>:<serverId>:<producer>` with each
/// component percent-encoded (docs/connected-hosts.md).
pub const MAX_HOST_PRODUCER_BYTES: usize = 1024;
pub const MAX_HOST_SOURCE_KEY_BYTES: usize = 256;
pub const MAX_HOST_LABEL_BYTES: usize = 256;
pub const MAX_HOST_URL_BYTES: usize = 2048;
pub const MAX_HOST_CREDENTIAL_BYTES: usize = 4096;
pub const MAX_HOST_SERVER_ID_BYTES: usize = 256;

fn check_host_field(field: &str, value: &str, max: usize) -> crate::Result<()> {
    if value.is_empty() || value.len() > max || value.chars().any(|c| c.is_control()) {
        return Err(crate::AgentsError::InvalidConfig(format!(
            "host {field} must be 1..={max} bytes with no control characters"
        )));
    }
    Ok(())
}

fn check_host_label(label: &Option<String>) -> crate::Result<()> {
    match label {
        Some(label) => check_host_field("label", label, MAX_HOST_LABEL_BYTES),
        None => Ok(()),
    }
}

/// `AGENTS_CORE_SERVER_ID` override (legacy `PASEO_SERVER_ID` alias): a non-empty, bounded,
/// whitespace-free value wins over the persisted identity and is
/// never written to `<home>/server-id` (removing the env var
/// restores the persisted id). Invalid values are an error, not
/// a silent fallback to a different identity than configured.
pub fn server_id_override(raw: Option<&str>) -> crate::Result<Option<String>> {
    match raw.map(str::trim) {
        None | Some("") => Ok(None),
        Some(id) if id.len() <= 256 && !id.chars().any(char::is_whitespace) => {
            Ok(Some(id.to_string()))
        }
        Some(_) => Err(crate::AgentsError::InvalidConfig(
            "AGENTS_CORE_SERVER_ID (legacy PASEO_SERVER_ID) must be 1..=256 bytes without whitespace".into(),
        )),
    }
}

/// Load the persistent server identity from `<home>/server-id`,
/// creating and persisting a fresh UUID on first use. Identity pinning
/// by peers is meaningless if this changes every run.
/// `AGENTS_CORE_SERVER_ID` (legacy `PASEO_SERVER_ID`) overrides it
/// (see [`server_id_override`]).
pub fn load_or_create_server_id(home: &Path) -> crate::Result<String> {
    if let Some(id) = server_id_override(agents_config::env_alias::var("SERVER_ID").as_deref())? {
        return Ok(id);
    }
    crate::config::ensure_core_home(home)?;
    let path = home.join(SERVER_ID_FILENAME);
    // Serialize first-start across processes (daemon + MCP): without
    // the lock each generated its own id and the file kept the last
    // writer's, rotating identity on restart.
    let _lock = agents_fs::file_lock::FileLock::acquire(
        &agents_fs::file_lock::lock_path_for(&path),
        std::time::Duration::from_secs(5),
    )?;
    match crate::read_to_string_capped(&path, 4096) {
        Ok(text) => {
            let id = text.trim().to_string();
            if id.is_empty() || id.chars().any(char::is_whitespace) {
                // An existing but unreadable identity is an error,
                // never a silent rotation peers have pinned against.
                return Err(crate::AgentsError::InvalidConfig(format!(
                    "{} is corrupt; refusing to rotate server identity \
                     (fix or remove it, or set AGENTS_CORE_SERVER_ID)",
                    path.display()
                )));
            }
            Ok(id)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let id = uuid::Uuid::new_v4().to_string();
            write_private(&path, &format!("{id}\n"))?;
            Ok(id)
        }
        Err(e) => Err(e.into()),
    }
}

fn write_private(path: &Path, text: &str) -> crate::Result<()> {
    agents_fs::atomic_file::write_file_atomic_private(path, text.as_bytes())?;
    Ok(())
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostTarget {
    /// `direct` (WebSocket URL) or `ssh` (`ssh://` transport URI,
    /// see kernel `ssh_transport`); `relay` is a later slice.
    pub kind: String,
    pub url: String,
    /// Paired credential / password for the destination. Never returned
    /// by read APIs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
    /// `credential` (default) | `password` | `localCredential`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_kind: Option<String>,
    /// Unknown fields from a newer build, preserved across
    /// load/save so this build never strips state it does
    /// not model.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl std::fmt::Debug for HostTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostTarget")
            .field("kind", &self.kind)
            .field("url", &self.url)
            .field(
                "credential",
                &self.credential.as_ref().map(|_| "[redacted]"),
            )
            .field("auth_kind", &self.auth_kind)
            .finish_non_exhaustive()
    }
}

impl HostTarget {
    /// Equality of the modeled fields only: an incoming target
    /// built by this build carries no `extra`, so comparing it
    /// against a stored target with unknown fields must not
    /// read as a changed registration.
    fn same_modeled(&self, other: &HostTarget) -> bool {
        self.kind == other.kind
            && self.url == other.url
            && self.credential == other.credential
            && self.auth_kind == other.auth_kind
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostRegistration {
    pub registration_id: String,
    /// Authenticated producer identity that owns `source_key`.
    pub producer: String,
    pub source_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub target: HostTarget,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Pinned destination identity, learned on first connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_id: Option<String>,
    /// Unknown fields from a newer build, preserved across
    /// load/save (see [`HostTarget::extra`]).
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

fn default_true() -> bool {
    true
}

/// Safe read view: no credential, ever.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HostView {
    pub registration_id: String,
    pub producer: String,
    pub source_key: String,
    pub label: Option<String>,
    pub target_kind: String,
    pub target_url: String,
    pub has_credential: bool,
    pub enabled: bool,
    pub server_id: Option<String>,
    /// `registered` until the link slice lands; never claims connected.
    pub status: String,
}

impl From<&HostRegistration> for HostView {
    fn from(r: &HostRegistration) -> Self {
        HostView {
            registration_id: r.registration_id.clone(),
            producer: r.producer.clone(),
            source_key: r.source_key.clone(),
            label: r.label.clone(),
            target_kind: r.target.kind.clone(),
            // Legacy stored URLs may carry a query (possibly a
            // token); never echo it in read views.
            target_url: if r.target.kind == "direct" {
                r.target
                    .url
                    .split(['?', '#'])
                    .next()
                    .unwrap_or_default()
                    .to_string()
            } else {
                r.target.url.clone()
            },
            has_credential: r.target.credential.is_some(),
            enabled: r.enabled,
            server_id: r.server_id.clone(),
            status: if r.enabled { "registered" } else { "disabled" }.to_string(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct HostsFile {
    /// Store version; files written before versioning load
    /// as 1. A newer version fails closed (see
    /// [`check_hosts_version`]).
    #[serde(default = "default_hosts_version")]
    version: u32,
    #[serde(default)]
    registrations: Vec<HostRegistration>,
    /// Unknown top-level fields/sections from a newer build,
    /// preserved across load/save.
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

impl Default for HostsFile {
    fn default() -> Self {
        HostsFile {
            version: default_hosts_version(),
            registrations: Vec::new(),
            extra: Default::default(),
        }
    }
}

fn default_hosts_version() -> u32 {
    1
}

/// Downgrade guard: a `hosts.json` written by a newer build
/// (version > 1) must fail closed, never be parsed by this
/// build and saved back stripped of what it does not model
/// (credentials included).
fn check_hosts_version(file: &HostsFile, path: &Path) -> crate::Result<()> {
    if file.version > 1 {
        return Err(crate::AgentsError::InvalidConfig(format!(
            "{} has hosts store version {} newer than supported (1); refusing to read or overwrite it",
            path.display(),
            file.version
        )));
    }
    Ok(())
}

/// Semantic validation of a loaded hosts file, same rules
/// `add` enforces before persisting: a planted/legacy/corrupt
/// but parseable file must fail closed instead of feeding
/// host-link connect attempts and ambiguous first-match
/// update/remove/pin. Legacy direct URLs may still carry a
/// query (read views strip it); userinfo/fragment never load.
fn validate_hosts_file(file: &HostsFile, path: &Path) -> crate::Result<()> {
    let invalid = |reason: String| {
        crate::AgentsError::InvalidConfig(format!(
            "{} is invalid: {reason}; refusing to read or overwrite it",
            path.display()
        ))
    };
    if file.registrations.len() > MAX_HOST_REGISTRATIONS {
        return Err(invalid(format!(
            "{} registrations exceed the {MAX_HOST_REGISTRATIONS} limit",
            file.registrations.len()
        )));
    }
    let mut ids = std::collections::HashSet::new();
    let mut producer_keys = std::collections::HashSet::new();
    for registration in &file.registrations {
        check_host_field(
            "registrationId",
            &registration.registration_id,
            MAX_HOST_SERVER_ID_BYTES,
        )
        .map_err(|e| invalid(e.to_string()))?;
        if !ids.insert(registration.registration_id.as_str()) {
            return Err(invalid(format!(
                "duplicate registrationId '{}'",
                registration.registration_id
            )));
        }
        check_host_field("producer", &registration.producer, MAX_HOST_PRODUCER_BYTES)
            .map_err(|e| invalid(e.to_string()))?;
        check_host_field(
            "sourceKey",
            &registration.source_key,
            MAX_HOST_SOURCE_KEY_BYTES,
        )
        .map_err(|e| invalid(e.to_string()))?;
        if !producer_keys.insert((
            registration.producer.as_str(),
            registration.source_key.as_str(),
        )) {
            return Err(invalid(format!(
                "duplicate producer/sourceKey '{}'/'{}'",
                registration.producer, registration.source_key
            )));
        }
        check_host_label(&registration.label).map_err(|e| invalid(e.to_string()))?;
        if let Some(server_id) = &registration.server_id {
            check_host_field("serverId", server_id, MAX_HOST_SERVER_ID_BYTES)
                .map_err(|e| invalid(e.to_string()))?;
        }
        validate_host_target(&registration.target, true).map_err(|e| invalid(e.to_string()))?;
    }
    Ok(())
}

/// Target validation shared by `add` and load. `legacy_load`
/// tolerates a query in a stored direct URL (older builds
/// persisted it; read views strip it) but never userinfo or
/// a fragment.
fn validate_host_target(target: &HostTarget, legacy_load: bool) -> crate::Result<()> {
    check_host_field("url", &target.url, MAX_HOST_URL_BYTES)?;
    if let Some(credential) = &target.credential {
        check_host_field("credential", credential, MAX_HOST_CREDENTIAL_BYTES)?;
    }
    if let Some(auth_kind) = &target.auth_kind {
        if !matches!(
            auth_kind.as_str(),
            "credential" | "password" | "localCredential"
        ) {
            return Err(crate::AgentsError::InvalidConfig(format!(
                "host authKind '{auth_kind}' is not supported (credential, password, or localCredential)"
            )));
        }
    }
    match target.kind.as_str() {
        "direct" => {
            if !(target.url.starts_with("ws://") || target.url.starts_with("wss://")) {
                return Err(crate::AgentsError::Other(
                    "direct host target url must start with ws:// or wss://".to_string(),
                ));
            }
            let authority = target
                .url
                .split("://")
                .nth(1)
                .unwrap_or_default()
                .split(['/', '?', '#'])
                .next()
                .unwrap_or_default();
            if authority.contains('@')
                || target.url.contains('#')
                || (!legacy_load && target.url.contains('?'))
                || target
                    .url
                    .chars()
                    .any(|c| c.is_control() || c == ' ' || c == '\\')
            {
                return Err(crate::AgentsError::Other(
                    "direct host target url must not contain userinfo, query, fragment, backslash, or whitespace (credentials belong in the credential field)"
                        .to_string(),
                ));
            }
        }
        "ssh" => {
            agents_host::ssh_transport::parse_ssh_transport_uri(&target.url)
                .map_err(crate::AgentsError::Other)?;
        }
        other => {
            return Err(crate::AgentsError::Other(format!(
                "host target kind '{other}' is not supported yet (only 'direct' and 'ssh')"
            )));
        }
    }
    Ok(())
}

pub struct HostRegistry {
    path: PathBuf,
    lock: Mutex<()>,
    /// Bumped on every committed mutation (see
    /// [`Self::update_file`]). Lets the link layer publish
    /// against a snapshot taken off-lock and detect, under
    /// its own lock, that the registry moved underneath the
    /// snapshot. External edits (another process) do not
    /// bump it; [`Self::file_fingerprint`] covers those.
    generation: std::sync::atomic::AtomicU64,
    /// One-shot gate parking a fast-path read between its load
    /// and its stability re-sample, so tests can commit a
    /// writer in exactly that window.
    #[cfg(test)]
    fast_path_gate: Mutex<Option<Arc<FastPathGate>>>,
}

#[cfg(test)]
struct FastPathGate {
    reached: std::sync::Barrier,
    release: std::sync::Barrier,
}

/// A fast-path load certified stable: neither the generation
/// nor the file fingerprint moved across the read, so `file`
/// is exactly the state the stamp names.
struct FastPathLoad {
    file: HostsFile,
    generation: u64,
    fingerprint: Option<HostsFileFingerprint>,
}

/// Fingerprint sample that distinguishes "no file" from
/// "cannot stat": the fast path only certifies stability on
/// a sample it could actually take, so an unstat-able file
/// falls back to the mutex path instead of comparing two
/// `None`s and calling that stable.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FingerprintSample {
    Absent,
    Present(HostsFileFingerprint),
    Unknown,
}

/// Identity of the `hosts.json` file state a snapshot was
/// read from. Registry writes are rename-atomic, so a
/// changed inode/length/mtime means a different committed
/// state than the one read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostsFileFingerprint {
    inode: u64,
    len: u64,
    modified_nanos: u128,
}

/// One registration read together with the registry state
/// it was read from, for publish-time revalidation under a
/// foreign lock (the host-link links lock).
pub struct HostInternalSnapshot {
    pub registration: Option<HostRegistration>,
    /// Registry generation at read time.
    pub generation: u64,
    /// File fingerprint at read time (`None`: no file).
    pub fingerprint: Option<HostsFileFingerprint>,
    /// The file did not change across the read, so
    /// `registration` is the state `generation` +
    /// `fingerprint` name. An unstable snapshot must be
    /// re-taken, never published against.
    pub stable: bool,
}

impl HostRegistry {
    pub fn new(home: &Path) -> Self {
        #[cfg(test)]
        {
            HostRegistry {
                path: home.join(HOSTS_FILENAME),
                lock: Mutex::new(()),
                generation: std::sync::atomic::AtomicU64::new(0),
                fast_path_gate: Mutex::new(None),
            }
        }
        #[cfg(not(test))]
        {
            HostRegistry {
                path: home.join(HOSTS_FILENAME),
                lock: Mutex::new(()),
                generation: std::sync::atomic::AtomicU64::new(0),
            }
        }
    }

    /// Committed-mutation counter; see the field docs.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Cheap `stat` of the registry file — no lock, no
    /// flock, no read. `None` when the file is absent (the
    /// empty-registry state `load` defaults to) or cannot
    /// be stat'ed.
    pub fn file_fingerprint(&self) -> Option<HostsFileFingerprint> {
        match self.fingerprint_sample() {
            FingerprintSample::Present(fingerprint) => Some(fingerprint),
            FingerprintSample::Absent | FingerprintSample::Unknown => None,
        }
    }

    fn fingerprint_sample(&self) -> FingerprintSample {
        let metadata = match std::fs::metadata(&self.path) {
            Ok(metadata) => metadata,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return FingerprintSample::Absent;
            }
            Err(_) => return FingerprintSample::Unknown,
        };
        let modified_nanos = match metadata
            .modified()
            .ok()
            .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
        {
            Some(duration) => duration.as_nanos(),
            None => return FingerprintSample::Unknown,
        };
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            metadata.ino()
        };
        #[cfg(not(unix))]
        let inode = 0;
        FingerprintSample::Present(HostsFileFingerprint {
            inode,
            len: metadata.len(),
            modified_nanos,
        })
    }

    fn load(&self) -> crate::Result<HostsFile> {
        match crate::read_to_string_capped(&self.path, crate::MAX_STATE_FILE_BYTES) {
            Ok(text) => {
                let file: HostsFile = serde_json::from_str(&text)?;
                check_hosts_version(&file, &self.path)?;
                validate_hosts_file(&file, &self.path)?;
                Ok(file)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(HostsFile::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// Lock-free read attempt: sample the generation and the
    /// file fingerprint, load, then re-sample. Registry writes
    /// are rename-atomic, so the load itself always parses one
    /// complete committed state; the re-sample certifies that
    /// state is the one the stamp names. Returns `None` when
    /// either stamp moved during the read (a local commit
    /// bumps the generation, an external rename moves the
    /// fingerprint) — the caller falls back to the mutex path.
    /// A load error under a stable stamp is returned as-is:
    /// corrupt state errors exactly as the locked path errors.
    fn load_fast_path(&self) -> Option<crate::Result<FastPathLoad>> {
        let generation = self.generation();
        let sample = self.fingerprint_sample();
        if sample == FingerprintSample::Unknown {
            return None;
        }
        let result = self.load();
        #[cfg(test)]
        self.await_fast_path_gate();
        if self.generation() != generation || self.fingerprint_sample() != sample {
            return None;
        }
        let fingerprint = match sample {
            FingerprintSample::Present(fingerprint) => Some(fingerprint),
            FingerprintSample::Absent | FingerprintSample::Unknown => None,
        };
        Some(result.map(|file| FastPathLoad {
            file,
            generation,
            fingerprint,
        }))
    }

    #[cfg(test)]
    fn await_fast_path_gate(&self) {
        let gate = self.fast_path_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.reached.wait();
            gate.release.wait();
        }
    }

    /// The pre-fast-path read: load under the instance mutex.
    /// Mutations never use this (they reload inside
    /// `update_file`'s flock); it is the fallback when a
    /// fast-path read observed the file move mid-load.
    fn load_locked(&self) -> crate::Result<HostsFile> {
        let _guard = self.lock.lock().unwrap();
        self.load()
    }

    /// Read entry point for pure reads: fast path first, mutex
    /// path when the file moved during the fast-path load.
    fn load_for_read(&self) -> crate::Result<HostsFile> {
        if let Some(fast) = self.load_fast_path() {
            return fast.map(|fast| fast.file);
        }
        self.load_locked()
    }

    /// Reload-mutate-rename under the cross-process flock (plus
    /// this instance's mutex, the non-Unix fallback). The closure
    /// reports whether it changed anything; clean results and
    /// errors write nothing. A commit guard claims inside the
    /// flock closure, after version/validation and before the
    /// mutation (see [`CommitGuard`]): the flock wait (up to
    /// 10s on a blocking thread abort cannot recall) is part of
    /// the window a revocation can land in, so claiming before
    /// the wait would let an evicted/attenuated session, or an
    /// aborted handler, still register/retarget/remove a host.
    /// Even a no-op repeat/absent remove claims, because the
    /// caller's detached link-invalidate follows the commit.
    fn update_file<T>(
        &self,
        guard: Option<&CommitGuard>,
        mutate: impl FnOnce(&mut HostsFile) -> crate::Result<(T, bool)>,
    ) -> crate::Result<T> {
        let _guard = self.lock.lock().unwrap();
        let mut dirty = false;
        let result = agents_fs::file_lock::update_json_atomic(
            &self.path,
            crate::MAX_STATE_FILE_BYTES,
            std::time::Duration::from_secs(10),
            HostsFile::default(),
            |file| {
                check_hosts_version(file, &self.path)?;
                validate_hosts_file(file, &self.path)?;
                // Commit point: claim gate + epoch inside the
                // flock, before anything mutates.
                claim_guard(guard)?;
                let (value, changed) = mutate(file)?;
                dirty = changed;
                Ok((value, changed))
            },
        );
        // Bump while still holding the instance mutex, after
        // the write landed: a snapshot that takes the mutex
        // after this point reads the new file under the new
        // generation, never one without the other.
        if result.is_ok() && dirty {
            self.generation
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        result
    }

    pub fn list(&self) -> crate::Result<Vec<HostView>> {
        Ok(self
            .load_for_read()?
            .registrations
            .iter()
            .map(HostView::from)
            .collect())
    }

    /// Add a registration. Unchanged repeat by the same producer +
    /// source key returns the saved entry; changed input without
    /// `update` is an error. Unguarded local/CLI path; daemon
    /// RPCs use [`Self::add_gated`].
    pub fn add(
        &self,
        producer: &str,
        source_key: &str,
        label: Option<String>,
        target: HostTarget,
        update: bool,
    ) -> crate::Result<HostView> {
        self.add_gated(producer, source_key, label, target, update, None)
    }

    /// [`Self::add`] with a commit guard claimed inside the
    /// `hosts.json` flock (see `update_file`): eviction/
    /// attenuation/abort during the flock wait registers
    /// nothing (`permission_denied`).
    pub fn add_gated(
        &self,
        producer: &str,
        source_key: &str,
        label: Option<String>,
        target: HostTarget,
        update: bool,
        guard: Option<CommitGuard>,
    ) -> crate::Result<HostView> {
        check_host_field("producer", producer, MAX_HOST_PRODUCER_BYTES)?;
        check_host_field("sourceKey", source_key, MAX_HOST_SOURCE_KEY_BYTES)?;
        check_host_label(&label)?;
        validate_host_target(&target, false)?;
        self.update_file(guard.as_ref(), |file| {
            if let Some(existing) = file
                .registrations
                .iter_mut()
                .find(|r| r.producer == producer && r.source_key == source_key)
            {
                if existing.target.same_modeled(&target) && existing.label == label {
                    return Ok((HostView::from(&*existing), false));
                }
                if !update {
                    return Err(crate::AgentsError::Other(format!(
                        "host '{source_key}' already registered by this producer with different input; pass update to replace it"
                    )));
                }
                existing.label = label;
                // The replacement target is built by this build
                // (no unknown fields); keep the stored target's
                // unknown fields rather than stripping them.
                let mut target = target;
                if target.extra.is_empty() {
                    target.extra = std::mem::take(&mut existing.target.extra);
                }
                existing.target = target;
                // Connection changed: identity must be re-learned.
                existing.server_id = None;
                return Ok((HostView::from(&*existing), true));
            }
            if file.registrations.len() >= MAX_HOST_REGISTRATIONS {
                return Err(crate::AgentsError::Other(format!(
                    "host registration limit ({MAX_HOST_REGISTRATIONS}) reached"
                )));
            }
            let registration = HostRegistration {
                registration_id: uuid::Uuid::new_v4().to_string(),
                producer: producer.to_string(),
                source_key: source_key.to_string(),
                label,
                target,
                enabled: true,
                server_id: None,
                extra: Default::default(),
            };
            let view = HostView::from(&registration);
            file.registrations.push(registration);
            Ok((view, true))
        })
    }

    /// Internal view including credential, for the link layer only.
    /// Never serialize this into an RPC response.
    pub fn get_internal(&self, registration_id: &str) -> crate::Result<Option<HostRegistration>> {
        Ok(self
            .load_for_read()?
            .registrations
            .into_iter()
            .find(|r| r.registration_id == registration_id))
    }

    /// [`Self::get_internal`] plus the registry state it was
    /// read from. Tries the lock-free fast path first: a
    /// certified-stable fast load names its state exactly, so
    /// the snapshot is stable without taking the instance
    /// mutex (a writer queued on the flock cannot delay it).
    /// When the file moved mid-load, falls back to the locked
    /// snapshot below.
    pub fn get_internal_snapshot(
        &self,
        registration_id: &str,
    ) -> crate::Result<HostInternalSnapshot> {
        if let Some(fast) = self.load_fast_path() {
            let fast = fast?;
            return Ok(HostInternalSnapshot {
                registration: fast
                    .file
                    .registrations
                    .into_iter()
                    .find(|r| r.registration_id == registration_id),
                generation: fast.generation,
                fingerprint: fast.fingerprint,
                stable: true,
            });
        }
        self.get_internal_snapshot_locked(registration_id)
    }

    /// Locked snapshot: the fingerprint is sampled on both
    /// sides of the load under the instance mutex: local
    /// commits cannot interleave (they need the mutex), and an
    /// external rename-atomic write changes the fingerprint,
    /// so `stable` certifies the registration is exactly the
    /// state the stamp names.
    fn get_internal_snapshot_locked(
        &self,
        registration_id: &str,
    ) -> crate::Result<HostInternalSnapshot> {
        let _guard = self.lock.lock().unwrap();
        let generation = self.generation();
        let before = self.file_fingerprint();
        let registration = self
            .load()?
            .registrations
            .into_iter()
            .find(|r| r.registration_id == registration_id);
        let after = self.file_fingerprint();
        Ok(HostInternalSnapshot {
            registration,
            generation,
            fingerprint: after,
            stable: before == after && self.generation() == generation,
        })
    }

    /// Unguarded local/CLI path; daemon RPCs use
    /// [`Self::update_gated`].
    pub fn update(
        &self,
        registration_id: &str,
        label: Option<Option<String>>,
        enabled: Option<bool>,
        replace_identity: bool,
    ) -> crate::Result<HostView> {
        self.update_gated(registration_id, label, enabled, replace_identity, None)
    }

    /// [`Self::update`] with a commit guard claimed inside the
    /// `hosts.json` flock: eviction/attenuation/abort during
    /// the flock wait changes nothing (`permission_denied`).
    pub fn update_gated(
        &self,
        registration_id: &str,
        label: Option<Option<String>>,
        enabled: Option<bool>,
        replace_identity: bool,
        guard: Option<CommitGuard>,
    ) -> crate::Result<HostView> {
        check_host_field("registrationId", registration_id, MAX_HOST_SERVER_ID_BYTES)?;
        if let Some(label) = &label {
            check_host_label(label)?;
        }
        self.update_file(guard.as_ref(), |file| {
            let existing = file
                .registrations
                .iter_mut()
                .find(|r| r.registration_id == registration_id)
                .ok_or_else(|| crate::AgentsError::HostNotFound(registration_id.to_string()))?;
            if let Some(label) = label {
                existing.label = label;
            }
            if let Some(enabled) = enabled {
                existing.enabled = enabled;
            }
            if replace_identity {
                // Explicit identity replacement: clear the pin
                // so the next connection learns (and pins) the
                // destination's current identity instead of
                // failing changed-identity forever.
                existing.server_id = None;
            }
            Ok((HostView::from(&*existing), true))
        })
    }

    /// Unguarded local/CLI path; daemon RPCs use
    /// [`Self::remove_gated`].
    pub fn remove(&self, registration_id: &str) -> crate::Result<bool> {
        self.remove_gated(registration_id, None)
    }

    /// [`Self::remove`] with a commit guard claimed inside the
    /// `hosts.json` flock: eviction/attenuation/abort during
    /// the flock wait removes nothing (`permission_denied`).
    pub fn remove_gated(
        &self,
        registration_id: &str,
        guard: Option<CommitGuard>,
    ) -> crate::Result<bool> {
        check_host_field("registrationId", registration_id, MAX_HOST_SERVER_ID_BYTES)?;
        self.update_file(guard.as_ref(), |file| {
            let before = file.registrations.len();
            file.registrations
                .retain(|r| r.registration_id != registration_id);
            let removed = file.registrations.len() != before;
            Ok((removed, removed))
        })
    }

    /// Pin the learned destination identity. A different identity than
    /// the pinned one is an error until explicit replacement.
    pub fn pin_server_id(
        &self,
        registration_id: &str,
        server_id: &str,
        replace: bool,
    ) -> crate::Result<HostView> {
        self.pin_server_id_inner(registration_id, server_id, replace, None)
    }

    /// Pin only if the registration still points at
    /// `expected_target`: a registration retargeted mid-connect
    /// must not receive the old destination's identity pin.
    pub fn pin_server_id_if_target(
        &self,
        registration_id: &str,
        server_id: &str,
        expected_target: &HostTarget,
    ) -> crate::Result<HostView> {
        self.pin_server_id_inner(registration_id, server_id, false, Some(expected_target))
    }

    fn pin_server_id_inner(
        &self,
        registration_id: &str,
        server_id: &str,
        replace: bool,
        expected_target: Option<&HostTarget>,
    ) -> crate::Result<HostView> {
        check_host_field("serverId", server_id, MAX_HOST_SERVER_ID_BYTES)?;
        // Connect re-pins the identity it just verified on
        // every link establishment. When the pin already
        // matches, the write is a no-op: serve it from the
        // lock-free fast path instead of taking the
        // cross-process flock, so a contended registry cannot
        // fail an otherwise-healthy connect. A registration
        // retargeted after this snapshot is still caught by
        // the link layer's publish-time revalidation; any
        // state that needs a write (or an error) falls
        // through to the flock path below, which rechecks
        // everything under the lock.
        if let Some(Ok(fast)) = self.load_fast_path() {
            if let Some(existing) = fast
                .file
                .registrations
                .iter()
                .find(|r| r.registration_id == registration_id)
            {
                let target_ok = expected_target.is_none_or(|expected| {
                    existing.enabled && existing.target.same_modeled(expected)
                });
                if target_ok && existing.server_id.as_deref() == Some(server_id) {
                    return Ok(HostView::from(existing));
                }
            }
        }
        // Identity pinning is link-layer work with no issuing
        // session, so it stays on the unguarded path.
        self.update_file(None, |file| {
            let existing = file
                .registrations
                .iter_mut()
                .find(|r| r.registration_id == registration_id)
                .ok_or_else(|| {
                    crate::AgentsError::HostNotFound(registration_id.to_string())
                })?;
            if let Some(expected) = expected_target {
                if !existing.enabled || !existing.target.same_modeled(expected) {
                    return Err(crate::AgentsError::Other(format!(
                        "host registration '{registration_id}' changed during connect; \
                         refusing to pin identity onto the new target"
                    )));
                }
            }
            match &existing.server_id {
                Some(pinned) if pinned != server_id && !replace => {
                    return Err(crate::AgentsError::Other(format!(
                        "host identity changed: pinned '{pinned}', destination reports '{server_id}'; explicit replacement required"
                    )));
                }
                Some(pinned) if pinned == server_id => {
                    // Already pinned: no write, no generation bump.
                    return Ok((HostView::from(&*existing), false));
                }
                _ => existing.server_id = Some(server_id.to_string()),
            }
            Ok((HostView::from(&*existing), true))
        })
    }

    // -- async wrappers ------------------------------------------------------
    //
    // The sync mutations above take the instance mutex and
    // wait up to 10s on the cross-process flock and fsync on
    // write; pure reads try the lock-free fast path first and
    // take the mutex only when the file moved mid-load.
    // Running a mutation inline on an async worker pins that
    // worker for the whole wait, so async callers use these
    // wrappers: the registry is cloned as an `Arc` (owned
    // data only) and the sync operation runs on the blocking
    // pool. Serialization is unchanged — the same instance
    // mutex + flock order the mutations; only the waiting
    // thread differs. The sync API stays for CLI/MCP callers
    // with no runtime worker to protect.

    async fn run_blocking<T, F>(self: &Arc<Self>, op: F) -> crate::Result<T>
    where
        F: FnOnce(&Self) -> crate::Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let registry = self.clone();
        tokio::task::spawn_blocking(move || op(&registry))
            .await
            .map_err(|e| crate::AgentsError::Other(format!("host registry blocking task: {e}")))?
    }

    /// [`Self::list`] on the blocking pool.
    pub async fn list_async(self: &Arc<Self>) -> crate::Result<Vec<HostView>> {
        self.run_blocking(|registry| registry.list()).await
    }

    /// [`Self::add`] on the blocking pool.
    pub async fn add_async(
        self: &Arc<Self>,
        producer: String,
        source_key: String,
        label: Option<String>,
        target: HostTarget,
        update: bool,
    ) -> crate::Result<HostView> {
        self.add_gated_async(producer, source_key, label, target, update, None)
            .await
    }

    /// [`Self::add_gated`] on the blocking pool.
    pub async fn add_gated_async(
        self: &Arc<Self>,
        producer: String,
        source_key: String,
        label: Option<String>,
        target: HostTarget,
        update: bool,
        guard: Option<CommitGuard>,
    ) -> crate::Result<HostView> {
        self.run_blocking(move |registry| {
            registry.add_gated(&producer, &source_key, label, target, update, guard)
        })
        .await
    }

    /// [`Self::get_internal`] on the blocking pool.
    pub async fn get_internal_async(
        self: &Arc<Self>,
        registration_id: String,
    ) -> crate::Result<Option<HostRegistration>> {
        self.run_blocking(move |registry| registry.get_internal(&registration_id))
            .await
    }

    /// [`Self::get_internal_snapshot`] on the blocking pool.
    pub async fn get_internal_snapshot_async(
        self: &Arc<Self>,
        registration_id: String,
    ) -> crate::Result<HostInternalSnapshot> {
        self.run_blocking(move |registry| registry.get_internal_snapshot(&registration_id))
            .await
    }

    /// [`Self::update`] on the blocking pool.
    pub async fn update_async(
        self: &Arc<Self>,
        registration_id: String,
        label: Option<Option<String>>,
        enabled: Option<bool>,
        replace_identity: bool,
    ) -> crate::Result<HostView> {
        self.update_gated_async(registration_id, label, enabled, replace_identity, None)
            .await
    }

    /// [`Self::update_gated`] on the blocking pool.
    pub async fn update_gated_async(
        self: &Arc<Self>,
        registration_id: String,
        label: Option<Option<String>>,
        enabled: Option<bool>,
        replace_identity: bool,
        guard: Option<CommitGuard>,
    ) -> crate::Result<HostView> {
        self.run_blocking(move |registry| {
            registry.update_gated(&registration_id, label, enabled, replace_identity, guard)
        })
        .await
    }

    /// [`Self::remove`] on the blocking pool.
    pub async fn remove_async(self: &Arc<Self>, registration_id: String) -> crate::Result<bool> {
        self.remove_gated_async(registration_id, None).await
    }

    /// [`Self::remove_gated`] on the blocking pool.
    pub async fn remove_gated_async(
        self: &Arc<Self>,
        registration_id: String,
        guard: Option<CommitGuard>,
    ) -> crate::Result<bool> {
        self.run_blocking(move |registry| registry.remove_gated(&registration_id, guard))
            .await
    }

    /// [`Self::pin_server_id`] on the blocking pool.
    pub async fn pin_server_id_async(
        self: &Arc<Self>,
        registration_id: String,
        server_id: String,
        replace: bool,
    ) -> crate::Result<HostView> {
        self.run_blocking(move |registry| {
            registry.pin_server_id(&registration_id, &server_id, replace)
        })
        .await
    }

    /// [`Self::pin_server_id_if_target`] on the blocking pool.
    pub async fn pin_server_id_if_target_async(
        self: &Arc<Self>,
        registration_id: String,
        server_id: String,
        expected_target: HostTarget,
    ) -> crate::Result<HostView> {
        self.run_blocking(move |registry| {
            registry.pin_server_id_if_target(&registration_id, &server_id, &expected_target)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(url: &str) -> HostTarget {
        HostTarget {
            kind: "direct".into(),
            url: url.into(),
            credential: Some("test-credential".into()),
            auth_kind: None,
            extra: Default::default(),
        }
    }

    #[test]
    fn generation_bumps_only_on_committed_change() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        assert_eq!(registry.generation(), 0);
        assert_eq!(registry.file_fingerprint(), None);
        let view = registry
            .add(
                "producer",
                "key-1",
                None,
                target("ws://127.0.0.1:6767"),
                false,
            )
            .unwrap();
        assert_eq!(registry.generation(), 1);
        let fingerprint = registry.file_fingerprint();
        assert!(fingerprint.is_some());
        // A no-op repeat add commits nothing: no bump, no
        // fingerprint move.
        registry
            .add(
                "producer",
                "key-1",
                None,
                target("ws://127.0.0.1:6767"),
                false,
            )
            .unwrap();
        assert_eq!(registry.generation(), 1);
        assert_eq!(registry.file_fingerprint(), fingerprint);
        // A snapshot names the state it read, stably.
        let snapshot = registry
            .get_internal_snapshot(&view.registration_id)
            .unwrap();
        assert!(snapshot.stable);
        assert_eq!(snapshot.generation, 1);
        assert_eq!(snapshot.fingerprint, fingerprint);
        assert_eq!(
            snapshot.registration.unwrap().registration_id,
            view.registration_id
        );
        // A committed update bumps and moves the fingerprint.
        registry
            .update(&view.registration_id, None, Some(false), false)
            .unwrap();
        assert_eq!(registry.generation(), 2);
        assert_ne!(registry.file_fingerprint(), fingerprint);
    }

    /// A pure registry read must not queue behind a mutation
    /// that holds the instance mutex while waiting for the
    /// cross-process flock: the file is rename-atomic, so the
    /// last committed state can be read while the writer is
    /// still waiting to commit.
    #[cfg(unix)]
    #[test]
    fn reads_do_not_queue_behind_mutation_waiting_on_flock() {
        use std::sync::mpsc;

        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let seed = registry
            .add(
                "producer",
                "key-1",
                Some("Seed".into()),
                target("ws://127.0.0.1:6767"),
                false,
            )
            .unwrap();
        let mut external = Some(
            agents_fs::file_lock::FileLock::acquire(
                &agents_fs::file_lock::lock_path_for(&home.path().join(HOSTS_FILENAME)),
                std::time::Duration::from_secs(1),
            )
            .unwrap(),
        );
        let mutation = {
            let registry = registry.clone();
            let registration_id = seed.registration_id.clone();
            std::thread::spawn(move || {
                registry.update(&registration_id, Some(Some("New".into())), None, false)
            })
        };
        // The mutation holds the instance mutex while it waits
        // for the externally held flock.
        let mut queued = false;
        for _ in 0..400 {
            if registry.lock.try_lock().is_err() {
                queued = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(queued, "mutation never queued on the hosts flock");

        let (started_tx, started_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        let reader = {
            let registry = registry.clone();
            let registration_id = seed.registration_id.clone();
            std::thread::spawn(move || {
                let _ = started_tx.send(());
                let summary = (|| -> std::result::Result<String, String> {
                    let listed = registry.list().map_err(|e| e.to_string())?;
                    let internal = registry
                        .get_internal(&registration_id)
                        .map_err(|e| e.to_string())?;
                    let snapshot = registry
                        .get_internal_snapshot(&registration_id)
                        .map_err(|e| e.to_string())?;
                    Ok(format!(
                        "{}|{:?}|{:?}|{}|{}",
                        listed.len(),
                        listed.first().and_then(|view| view.label.clone()),
                        internal.and_then(|registration| registration.label),
                        snapshot.stable,
                        snapshot.generation
                    ))
                })();
                let _ = result_tx.send(summary);
            })
        };
        started_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("reader thread never started");
        let started = std::time::Instant::now();
        let prompt = result_rx.recv_timeout(std::time::Duration::from_millis(500));
        let elapsed = started.elapsed();
        let timed_out = prompt.is_err();
        let summary = match prompt {
            Ok(summary) => summary,
            Err(_) => {
                drop(external.take());
                result_rx
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .expect("reader never completed after flock release")
            }
        };
        if !timed_out {
            drop(external.take());
        }
        mutation.join().unwrap().unwrap();
        reader.join().unwrap();
        assert!(
            !timed_out,
            "registry reads queued behind the flock-waiting mutation for {elapsed:?}; \
             completed with {summary:?} after release"
        );
        assert_eq!(summary.unwrap(), "1|Some(\"Seed\")|Some(\"Seed\")|true|1");
        assert_eq!(
            registry.list().unwrap()[0].label.as_deref(),
            Some("New"),
            "queued mutation did not commit after the reads"
        );
    }

    /// A writer committing while a fast-path read is between
    /// its load and its stability re-sample must not produce
    /// a mixed result: the fingerprint move sends the reader
    /// to the locked fallback, which returns the fully-new
    /// state (label, enabled, and identity pin all from the
    /// same commit).
    #[test]
    fn fast_path_read_never_mixes_states_when_writer_commits_mid_read() {
        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let seed = registry
            .add(
                "producer",
                "key-1",
                Some("Old".into()),
                target("ws://127.0.0.1:6767"),
                false,
            )
            .unwrap();
        registry
            .pin_server_id(&seed.registration_id, "server-1", false)
            .unwrap();
        let gate = Arc::new(FastPathGate {
            reached: std::sync::Barrier::new(2),
            release: std::sync::Barrier::new(2),
        });
        *registry.fast_path_gate.lock().unwrap() = Some(gate.clone());
        let reader = {
            let registry = registry.clone();
            std::thread::spawn(move || registry.list())
        };
        gate.reached.wait();
        // External writer (separate instance, as a CLI process
        // would be): one commit changing three fields at once.
        let external = HostRegistry::new(home.path());
        external
            .update(
                &seed.registration_id,
                Some(Some("New".into())),
                Some(false),
                true,
            )
            .unwrap();
        gate.release.wait();
        let listed = reader.join().unwrap().unwrap();
        assert_eq!(listed.len(), 1);
        let view = &listed[0];
        assert_eq!(
            (
                view.label.as_deref(),
                view.enabled,
                view.server_id.as_deref()
            ),
            (Some("New"), false, None),
            "reader returned a mix of the old and new commits"
        );
        // The post-commit snapshot certifies the new state.
        let snapshot = registry
            .get_internal_snapshot(&seed.registration_id)
            .unwrap();
        assert!(snapshot.stable);
        assert_eq!(snapshot.generation, registry.generation());
        assert_eq!(snapshot.fingerprint, registry.file_fingerprint());
        assert_eq!(snapshot.registration.unwrap().label.as_deref(), Some("New"));
    }

    /// Fast-path reads keep the locked path's file semantics:
    /// a missing file is the empty registry, and a corrupt
    /// file errors (never silently reads as empty) and is
    /// left untouched.
    #[test]
    fn fast_path_reads_preserve_missing_and_corrupt_semantics() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let path = home.path().join(HOSTS_FILENAME);
        assert!(registry.list().unwrap().is_empty());
        assert!(registry.get_internal("missing").unwrap().is_none());
        let snapshot = registry.get_internal_snapshot("missing").unwrap();
        assert!(snapshot.stable);
        assert_eq!(snapshot.generation, 0);
        assert_eq!(snapshot.fingerprint, None);
        assert!(snapshot.registration.is_none());

        std::fs::write(&path, "{not json").unwrap();
        assert!(registry.list().is_err());
        assert!(registry.get_internal("missing").is_err());
        assert!(registry.get_internal_snapshot("missing").is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{not json");

        std::fs::remove_file(&path).unwrap();
        assert!(registry.list().unwrap().is_empty());
    }

    #[test]
    fn server_id_persists() {
        let home = tempfile::tempdir().unwrap();
        let first = load_or_create_server_id(home.path()).unwrap();
        let second = load_or_create_server_id(home.path()).unwrap();
        assert_eq!(first, second);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(home.path().join(SERVER_ID_FILENAME))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn server_id_concurrent_first_start_agrees_and_corrupt_refuses() {
        if agents_config::env_alias::is_present("SERVER_ID") {
            return;
        }
        let home = tempfile::tempdir().unwrap();
        let path = home.path().to_path_buf();
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let path = path.clone();
                std::thread::spawn(move || load_or_create_server_id(&path).unwrap())
            })
            .collect();
        let ids: std::collections::HashSet<_> =
            handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(ids.len(), 1);
        std::fs::write(home.path().join(SERVER_ID_FILENAME), "  \n").unwrap();
        let err = load_or_create_server_id(home.path()).unwrap_err();
        assert!(err.to_string().contains("AGENTS_CORE_SERVER_ID"), "{err}");
    }

    #[test]
    fn server_id_env_override_validation() {
        assert_eq!(server_id_override(None).unwrap(), None);
        assert_eq!(server_id_override(Some("  ")).unwrap(), None);
        assert_eq!(
            server_id_override(Some(" srv_pinned ")).unwrap().as_deref(),
            Some("srv_pinned")
        );
        let err = server_id_override(Some("has space")).unwrap_err();
        assert!(err.to_string().contains("AGENTS_CORE_SERVER_ID"), "{err}");
        assert!(server_id_override(Some(&"x".repeat(257))).is_err());
    }

    #[test]
    fn host_url_userinfo_rejected() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        assert!(registry
            .add(
                "producer",
                "k",
                None,
                target("ws://user:pass@127.0.0.1:6767"),
                false
            )
            .is_err());
    }

    #[test]
    fn host_url_backslash_and_controls_rejected() {
        for url in [
            "ws://evil.example\\@127.0.0.1:6767",
            "ws://127.0.0.1\\@evil.example",
            "ws://evil.example\t@127.0.0.1",
            "ws://127.0.0.1\r\n@evil.example",
        ] {
            assert!(
                validate_host_target(&target(url), false).is_err(),
                "{url:?}"
            );
            assert!(validate_host_target(&target(url), true).is_err(), "{url:?}");
        }
        assert!(validate_host_target(&target("ws://127.0.0.1:6767"), false).is_ok());
    }

    #[test]
    fn host_fields_capped_before_save() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let long = "x".repeat(MAX_HOST_LABEL_BYTES + 1);
        // Oversized label / source key / url / credential and a
        // bogus authKind all reject before hosts.json exists.
        assert!(registry
            .add(
                "producer",
                "key",
                Some(long.clone()),
                target("ws://127.0.0.1:6767"),
                false
            )
            .is_err());
        assert!(registry
            .add(
                "producer",
                &long,
                None,
                target("ws://127.0.0.1:6767"),
                false
            )
            .is_err());
        let mut bad_url = target("ws://127.0.0.1:6767");
        bad_url.url = format!("ws://127.0.0.1/{}", "x".repeat(MAX_HOST_URL_BYTES));
        assert!(registry
            .add("producer", "key", None, bad_url, false)
            .is_err());
        let mut bad_cred = target("ws://127.0.0.1:6767");
        bad_cred.credential = Some("x".repeat(MAX_HOST_CREDENTIAL_BYTES + 1));
        assert!(registry
            .add("producer", "key", None, bad_cred, false)
            .is_err());
        let mut bad_kind = target("ws://127.0.0.1:6767");
        bad_kind.auth_kind = Some("bogus".into());
        assert!(registry
            .add("producer", "key", None, bad_kind, false)
            .is_err());
        assert!(!home.path().join(HOSTS_FILENAME).exists());

        let view = registry
            .add(
                "producer",
                "key",
                Some("ok".into()),
                target("ws://127.0.0.1:6767"),
                false,
            )
            .unwrap();
        assert!(registry
            .update(&view.registration_id, Some(Some(long)), None, false)
            .is_err());
        assert!(registry
            .pin_server_id(&view.registration_id, &"x".repeat(257), false)
            .is_err());
        // The saved label is untouched by the rejected update.
        assert_eq!(registry.list().unwrap()[0].label.as_deref(), Some("ok"));
    }

    #[test]
    fn registry_add_repeat_update_remove_and_safe_view() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let view = registry
            .add(
                "producer-a",
                "key-1",
                Some("B".into()),
                target("ws://127.0.0.1:6767"),
                false,
            )
            .unwrap();
        assert!(view.has_credential);
        let json = serde_json::to_string(&view).unwrap();
        assert!(
            !json.contains("test-credential"),
            "credential leaked: {json}"
        );
        // Unchanged repeat returns saved entry, disabled state retained.
        registry
            .update(&view.registration_id, None, Some(false), false)
            .unwrap();
        let repeat = registry
            .add(
                "producer-a",
                "key-1",
                Some("B".into()),
                target("ws://127.0.0.1:6767"),
                false,
            )
            .unwrap();
        assert_eq!(repeat.registration_id, view.registration_id);
        assert!(!repeat.enabled);
        // Changed input needs explicit update.
        assert!(registry
            .add(
                "producer-a",
                "key-1",
                Some("B".into()),
                target("ws://127.0.0.1:9999"),
                false
            )
            .is_err());
        let updated = registry
            .add(
                "producer-a",
                "key-1",
                Some("B".into()),
                target("ws://127.0.0.1:9999"),
                true,
            )
            .unwrap();
        assert_eq!(updated.target_url, "ws://127.0.0.1:9999");
        // Another producer may reuse the source key independently.
        registry
            .add(
                "producer-b",
                "key-1",
                None,
                target("ws://127.0.0.1:6767"),
                false,
            )
            .unwrap();
        assert_eq!(registry.list().unwrap().len(), 2);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(home.path().join(HOSTS_FILENAME))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        assert!(registry.remove(&view.registration_id).unwrap());
        assert!(!registry.remove(&view.registration_id).unwrap());
    }

    /// A gated host mutation queued on the `hosts.json` flock
    /// (10s wait on a blocking thread abort cannot recall)
    /// must commit nothing when the issuing session is evicted
    /// (epoch bump) or its handler aborted (gate cancel)
    /// during the wait: add registers nothing, update changes
    /// nothing, remove removes nothing.
    #[cfg(unix)]
    #[test]
    fn gated_host_mutations_refused_when_evicted_or_aborted_during_flock_wait() {
        use crate::commit_gate::{AuthorityEpochSnapshot, CommitGate};
        use std::sync::atomic::{AtomicU64, Ordering};

        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let seed = registry
            .add(
                "producer-a",
                "key-1",
                Some("Seed".into()),
                target("ws://127.0.0.1:6767"),
                false,
            )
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
                &agents_fs::file_lock::lock_path_for(&home.path().join(HOSTS_FILENAME)),
                std::time::Duration::from_secs(1),
            )
            .unwrap()
        };
        // Wait until the spawned mutation holds the registry
        // mutex, i.e. it is queued on the externally held
        // flock and has not reached its commit point.
        let wait_queued = |registry: &Arc<HostRegistry>| {
            for _ in 0..400 {
                if registry.lock.try_lock().is_err() {
                    return;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            panic!("gated mutation never queued on the hosts flock");
        };

        // Add, evicted during the flock wait.
        let external = hold_flock();
        let add_registry = registry.clone();
        let add_guard = guard(&epoch);
        let add = std::thread::spawn(move || {
            add_registry.add_gated(
                "producer-a",
                "key-2",
                None,
                target("ws://127.0.0.1:9999"),
                false,
                add_guard,
            )
        });
        wait_queued(&registry);
        epoch.fetch_add(1, Ordering::SeqCst); // eviction
        drop(external);
        let err = add.join().unwrap().unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert_eq!(registry.list().unwrap().len(), 1, "revoked add registered");

        // Update, handler aborted during the flock wait.
        let external = hold_flock();
        let gate = CommitGate::new();
        let update_registry = registry.clone();
        let update_id = seed.registration_id.clone();
        let update_guard = Some(CommitGuard::new(
            gate.clone(),
            AuthorityEpochSnapshot::capture(epoch.clone()),
        ));
        let update = std::thread::spawn(move || {
            update_registry.update_gated(
                &update_id,
                Some(Some("Nope".into())),
                Some(false),
                true,
                update_guard,
            )
        });
        wait_queued(&registry);
        gate.cancel_if_pending(); // handler abort
        drop(external);
        let err = update.join().unwrap().unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        let listed = registry.list().unwrap();
        assert_eq!(listed[0].label.as_deref(), Some("Seed"));
        assert!(listed[0].enabled, "aborted update disabled the host");

        // Remove, evicted during the flock wait.
        let external = hold_flock();
        let remove_registry = registry.clone();
        let remove_id = seed.registration_id.clone();
        let remove_guard = guard(&epoch);
        let remove =
            std::thread::spawn(move || remove_registry.remove_gated(&remove_id, remove_guard));
        wait_queued(&registry);
        epoch.fetch_add(1, Ordering::SeqCst);
        drop(external);
        let err = remove.join().unwrap().unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert_eq!(registry.list().unwrap().len(), 1, "revoked remove removed");

        // Positive controls: current-epoch gated add, update,
        // and remove commit normally.
        let added = registry
            .add_gated(
                "producer-a",
                "key-2",
                None,
                target("ws://127.0.0.1:9999"),
                false,
                guard(&epoch),
            )
            .unwrap();
        let updated = registry
            .update_gated(
                &seed.registration_id,
                Some(Some("Renamed".into())),
                Some(false),
                false,
                guard(&epoch),
            )
            .unwrap();
        assert_eq!(updated.label.as_deref(), Some("Renamed"));
        assert!(!updated.enabled);
        assert!(registry
            .remove_gated(&added.registration_id, guard(&epoch))
            .unwrap());
        assert_eq!(registry.list().unwrap().len(), 1);
    }

    #[test]
    fn ssh_target_validated_by_kernel_parser() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let ssh = |url: &str| HostTarget {
            kind: "ssh".into(),
            url: url.into(),
            credential: None,
            auth_kind: None,
            extra: Default::default(),
        };
        let view = registry
            .add("p", "ssh-1", None, ssh("ssh://user@example.com"), false)
            .unwrap();
        assert_eq!(view.target_kind, "ssh");
        registry
            .add(
                "p",
                "ssh-2",
                None,
                ssh("ssh://example.com:2222?daemonPort=7000"),
                false,
            )
            .unwrap();
        // Password in URI, bad option, and relay kind are refused.
        assert!(registry
            .add(
                "p",
                "ssh-3",
                None,
                ssh("ssh://user:secret@example.com"),
                false
            )
            .is_err());
        assert!(registry
            .add("p", "ssh-4", None, ssh("ssh://example.com?bogus=1"), false)
            .is_err());
        assert!(registry
            .add(
                "p",
                "relay-1",
                None,
                HostTarget {
                    kind: "relay".into(),
                    url: "relay://example".into(),
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false
            )
            .is_err());
    }

    #[test]
    fn identity_pinning_requires_explicit_replacement() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let view = registry
            .add("p", "k", None, target("ws://127.0.0.1:6767"), false)
            .unwrap();
        registry
            .pin_server_id(&view.registration_id, "server-1", false)
            .unwrap();
        assert!(registry
            .pin_server_id(&view.registration_id, "server-2", false)
            .is_err());
        let replaced = registry
            .pin_server_id(&view.registration_id, "server-2", true)
            .unwrap();
        assert_eq!(replaced.server_id.as_deref(), Some("server-2"));
        // host.update replaceIdentity clears the pin so the next
        // connection re-learns it.
        let cleared = registry
            .update(&view.registration_id, None, None, true)
            .unwrap();
        assert_eq!(cleared.server_id, None);
        let relearned = registry
            .pin_server_id(&view.registration_id, "server-3", false)
            .unwrap();
        assert_eq!(relearned.server_id.as_deref(), Some("server-3"));
    }

    /// Regression: connect re-pins the identity it just
    /// verified on every link establishment. When the pin
    /// already matches, that is a no-op — it must not take
    /// the cross-process flock (a contended registry would
    /// otherwise fail an otherwise-healthy connect after
    /// the 10s flock timeout) and must not rewrite the file
    /// or bump the generation.
    #[cfg(unix)]
    #[test]
    fn noop_identity_pin_does_not_wait_for_flock() {
        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let view = registry
            .add("p", "k", None, target("ws://127.0.0.1:6767"), false)
            .unwrap();
        registry
            .pin_server_id(&view.registration_id, "server-1", false)
            .unwrap();
        let generation = registry.generation();
        let held = agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&home.path().join(HOSTS_FILENAME)),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let pin_registry = registry.clone();
        let registration_id = view.registration_id.clone();
        let pin = std::thread::spawn(move || {
            let result = pin_registry.pin_server_id_if_target(
                &registration_id,
                "server-1",
                &target("ws://127.0.0.1:6767"),
            );
            let _ = tx.send(result);
        });
        let pinned = rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("no-op pin must not wait for the flock")
            .unwrap();
        assert_eq!(pinned.server_id.as_deref(), Some("server-1"));
        assert_eq!(registry.generation(), generation);
        drop(held);
        pin.join().unwrap();
        // A pin that changes state still goes through the
        // flock path and errors on identity change.
        assert!(registry
            .pin_server_id(&view.registration_id, "server-2", false)
            .is_err());
    }

    #[test]
    fn unknown_hosts_fields_preserved_and_newer_version_refused() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let path = home.path().join(HOSTS_FILENAME);
        // No version field: loads as version 1. Unknown fields
        // at file, registration, and target level survive a
        // save triggered by an unrelated update.
        std::fs::write(
            &path,
            r#"{"futureSection":{"x":1},"registrations":[{"registrationId":"r1","producer":"p","sourceKey":"k","target":{"kind":"direct","url":"ws://127.0.0.1:6767","credential":"c","futureTarget":true},"enabled":true,"futureReg":2}]}"#,
        )
        .unwrap();
        assert_eq!(registry.list().unwrap().len(), 1);
        registry
            .update("r1", Some(Some("label".into())), None, false)
            .unwrap();
        let saved: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(saved["version"], 1);
        assert_eq!(saved["futureSection"], serde_json::json!({"x": 1}));
        assert_eq!(saved["registrations"][0]["futureReg"], 2);
        assert_eq!(saved["registrations"][0]["target"]["futureTarget"], true);
        // Unchanged repeat add still coalesces despite the
        // stored target's unknown field.
        let repeat = registry
            .add(
                "p",
                "k",
                Some("label".into()),
                HostTarget {
                    kind: "direct".into(),
                    url: "ws://127.0.0.1:6767".into(),
                    credential: Some("c".into()),
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .unwrap();
        assert_eq!(repeat.registration_id, "r1");

        // Newer version: load and update both refuse, file intact.
        std::fs::write(&path, r#"{"version":2,"registrations":[]}"#).unwrap();
        assert!(registry.list().is_err());
        assert!(registry
            .add("p", "k2", None, target("ws://127.0.0.1:6767"), false)
            .is_err());
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            r#"{"version":2,"registrations":[]}"#
        );
    }

    /// Regression: an async host add waiting on a contended
    /// flock must not pin the async worker. On a current-thread
    /// runtime a timer can only fire while the add waits if the
    /// wait happens on the blocking pool.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn async_add_waits_on_flock_without_pinning_worker() {
        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let held = agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&home.path().join(HOSTS_FILENAME)),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
        let add = {
            let registry = registry.clone();
            tokio::spawn(async move {
                registry
                    .add_async(
                        "producer".to_string(),
                        "key".to_string(),
                        None,
                        target("ws://127.0.0.1:6767"),
                        false,
                    )
                    .await
            })
        };
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::time::sleep(std::time::Duration::from_millis(100)),
        )
        .await
        .expect("timer must progress while the add waits on the flock");
        assert!(!add.is_finished(), "add must still wait on the flock");
        drop(held);
        let view = add.await.unwrap().unwrap();
        assert_eq!(view.source_key, "key");
        assert_eq!(registry.list_async().await.unwrap().len(), 1);
    }

    #[test]
    fn concurrent_registries_lose_no_registrations() {
        // Separate registry instances (as daemon and CLI processes
        // each construct): only the hosts.json.lock flock can
        // serialize their reload-mutate-rename cycles.
        let home = tempfile::tempdir().unwrap();
        std::thread::scope(|scope| {
            for i in 0..16 {
                let home = home.path();
                scope.spawn(move || {
                    let registry = HostRegistry::new(home);
                    registry
                        .add(
                            "producer",
                            &format!("key-{i}"),
                            None,
                            target("ws://127.0.0.1:6767"),
                            false,
                        )
                        .unwrap();
                });
            }
        });
        let registry = HostRegistry::new(home.path());
        let listed = registry.list().unwrap();
        assert_eq!(listed.len(), 16, "{listed:?}");
        let mut keys: Vec<&str> = listed.iter().map(|v| v.source_key.as_str()).collect();
        keys.sort_unstable();
        keys.dedup();
        assert_eq!(keys.len(), 16);
    }

    #[test]
    fn hosts_load_validation_fails_closed() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let path = home.path().join(HOSTS_FILENAME);
        let reg = |id: &str, producer: &str, key: &str, url: &str| {
            format!(
                r#"{{"registrationId":"{id}","producer":"{producer}","sourceKey":"{key}","target":{{"kind":"direct","url":"{url}"}},"enabled":true}}"#
            )
        };
        // Duplicate registrationId.
        std::fs::write(
            &path,
            format!(
                r#"{{"registrations":[{}.{}]}}"#,
                reg("r1", "p", "k1", "ws://127.0.0.1:6767"),
                reg("r1", "p", "k2", "ws://127.0.0.1:6768")
            )
            .replace("}.", "},"),
        )
        .unwrap();
        assert!(registry.list().is_err());
        // Duplicate producer/sourceKey.
        std::fs::write(
            &path,
            format!(
                r#"{{"registrations":[{},{}]}}"#,
                reg("r1", "p", "k", "ws://127.0.0.1:6767"),
                reg("r2", "p", "k", "ws://127.0.0.1:6768")
            ),
        )
        .unwrap();
        assert!(registry.list().is_err());
        // Userinfo URL never loads; file untouched by update.
        let body = format!(
            r#"{{"registrations":[{}]}}"#,
            reg("r1", "p", "k", "ws://user:pass@127.0.0.1:6767")
        );
        std::fs::write(&path, &body).unwrap();
        assert!(registry.list().is_err());
        assert!(registry.update("r1", None, Some(false), false).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), body);
        // Over the registration cap.
        let many: Vec<String> = (0..=MAX_HOST_REGISTRATIONS)
            .map(|i| {
                reg(
                    &format!("r{i}"),
                    "p",
                    &format!("k{i}"),
                    "ws://127.0.0.1:6767",
                )
            })
            .collect();
        std::fs::write(
            &path,
            format!(r#"{{"registrations":[{}]}}"#, many.join(",")),
        )
        .unwrap();
        assert!(registry.list().is_err());
        // Legacy query URL still loads, stripped in the view.
        std::fs::write(
            &path,
            format!(
                r#"{{"registrations":[{}]}}"#,
                reg("r1", "p", "k", "ws://127.0.0.1:6767/?token=legacy")
            ),
        )
        .unwrap();
        let views = registry.list().unwrap();
        assert_eq!(views[0].target_url, "ws://127.0.0.1:6767/");
    }

    #[test]
    fn debug_redacts_credential() {
        let target = HostTarget {
            kind: "direct".into(),
            url: "ws://127.0.0.1:1".into(),
            credential: Some("PLANTED-SECRET".into()),
            auth_kind: None,
            extra: Default::default(),
        };
        let out = format!("{target:?}");
        assert!(!out.contains("PLANTED-SECRET"), "{out}");
        assert!(out.contains("[redacted]"));
    }
}
