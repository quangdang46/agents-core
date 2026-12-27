//! `DaemonConfigStore`: the single writer for `$HOME/config.json`
//! (docs/data-model.md §2).
//!
//! The store patches the *raw* JSON document: only the fields a
//! patch requests are written, resolved defaults and launch
//! overrides never leak into the file, and unknown sections a
//! newer binary wrote survive untouched. Patch semantics:
//!
//! * Objects merge recursively; a patch names only the leaves it
//!   changes (sparse patch).
//! * `null` removes the key (removal restores the field's
//!   default semantics). Removing an absent key is a no-op.
//! * Arrays replace whole — lists such as `terminalProfiles`,
//!   `agentProfiles`, `daemon.cors.allowedOrigins`, and provider
//!   `models`/`args` are never merged entry-wise.
//! * Known fields are validated (type and shape) before anything
//!   is written; a malformed patch — or a patch whose result no
//!   longer parses as [`DaemonConfig`] — leaves the file
//!   byte-for-byte unchanged. Unknown fields pass through raw
//!   for forward compatibility.
//! * `relay.requireProtectedSecurity` in a patch maps to the
//!   stored `daemon.relay.requireProtectedSecurity`
//!   (docs/relay-endpoint-security.md); the read view mirrors
//!   the effective value at both paths. Legacy aliases
//!   `daemon.allowedHosts` and `plugins_enabled` map to their
//!   canonical keys the same way.
//! * `daemon.auth` is not patchable: password changes
//!   go through `daemon.auth.password.set` (`daemon.manage` +
//!   `access.manage`), never through a config patch.
//!
//! Live vs restart vs stored-no-consumer: fields a consumer
//! re-reads per session or per operation apply live;
//! startup-only fields are compared against the launch snapshot
//! taken when the store was created (daemon launch), so a mixed
//! patch applies its live subset and still names every path
//! that requires a restart — including paths an earlier patch
//! changed, until a patch reverts them to the launch value.
//! Fields with no consumer at all — known target-contract
//! sections such as `log.*` or `daemon.relay.*`, and far-unknown
//! keys inside a known section (provider overrides included) —
//! are neither: they persist for forward compatibility and are
//! reported as stored-no-consumer, never as applied or
//! restart-required — a restart would not make them take
//! effect either.
//!
//! Reads redact secrets: `daemon.auth.password`, every
//! `agents.providers.<id>.env` value, plugin `settings`, and
//! any secret-named field (`apiKey`, `token`, …) or
//! `env`/`headers` map value anywhere in the document come
//! back as `[redacted]` (keys stay visible so clients see
//! which variables are set; see `crate::redact`).
//! Patching an env value to the redaction sentinel is refused,
//! so a get-modify-update round trip cannot overwrite a secret
//! with the sentinel; omit unchanged env entries instead.
//!
//! Writes run under the cross-process flock in
//! `agents-fs::file_lock` (reload → patch → atomic rename), so
//! the daemon, CLI skills writer, and any other process sharing
//! the home cannot lose each other's fields.

use crate::commit_gate::{claim_guard, CommitGuard};
use crate::config::{
    ensure_core_home, near_miss_config_key, parse_listen, provider_override_field_no_consumer,
    DaemonConfig, MAX_CATALOG_REFRESH_TIMEOUT_MS, PROVIDER_OVERRIDE_KEYS,
};
use crate::{AgentsError, Result};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Sentinel replacing secret values in the read view.
pub const REDACTED: &str = crate::redact::REDACTED;

/// Serialized cap for one config patch and for the document
/// a patch produces: the state-file cap the stored
/// `config.json` is read and written under. A patch past it
/// can never land (the result would exceed the file cap),
/// so it is refused before normalize/validate/flock work
/// instead of after cloning and merging it under the flock.
pub const MAX_CONFIG_PATCH_BYTES: usize = crate::MAX_STATE_FILE_BYTES as usize;

/// Refuse `value` when its serialized form exceeds
/// [`MAX_CONFIG_PATCH_BYTES`] (counted with the capped
/// writer, never allocated to measure).
fn check_config_bytes(value: &Value, what: &str) -> Result<()> {
    if crate::serialized_len_capped(value, MAX_CONFIG_PATCH_BYTES) > MAX_CONFIG_PATCH_BYTES {
        return Err(AgentsError::InvalidConfig(format!(
            "config {what} exceeds {MAX_CONFIG_PATCH_BYTES} byte limit"
        )));
    }
    Ok(())
}

/// Bound one caller-supplied path segment echoed in an
/// error or a reported path list. Segments are config keys
/// of any length (the patch/document cap is MiB-sized):
/// echoing one whole built a MiB error/log line from a key
/// name alone. At or under the echo cap the segment renders
/// exactly as before.
fn bound_config_segment(segment: &str) -> String {
    // Idempotent: a segment already bounded at construction
    // (provider/plugin base, env name) passes through the
    // central `invalid` bound again, and re-truncating it
    // would eat the marker naming the original length. A
    // literal segment shaped like a bounded one is already
    // within the output bound either way.
    if let Some((prefix, marker)) = segment.split_once("…[truncated, ") {
        if prefix.len() <= crate::provider::MAX_ECHO_KEY_BYTES && marker.ends_with(" bytes total]")
        {
            return segment.to_string();
        }
    }
    crate::provider::bound_echo_key(segment)
}

/// Bound every segment of a dotted config path echo. The
/// known prefixes (`daemon.relay`, `agents.providers`, …)
/// are far under the cap and render unchanged; only a
/// caller-supplied segment past it truncates, with the
/// marker naming its full byte length.
fn bound_config_path(path: &str) -> String {
    path.split('.')
        .map(bound_config_segment)
        .collect::<Vec<_>>()
        .join(".")
}

/// Bound a borrowed segment stack (the redaction-sentinel
/// walk) without joining it whole first: each segment is
/// capped, and a deep stack collapses its middle so the
/// leaf segment — the field the error is about — stays
/// visible. Short stacks render exactly as the plain join.
fn bound_config_path_segments(segments: &[&str]) -> String {
    const MAX_SHOWN_SEGMENTS: usize = 16;
    if segments.len() <= MAX_SHOWN_SEGMENTS {
        return segments
            .iter()
            .map(|segment| bound_config_segment(segment))
            .collect::<Vec<_>>()
            .join(".");
    }
    let head = MAX_SHOWN_SEGMENTS / 2;
    let tail = segments.len() - head;
    let mut shown: Vec<String> = segments[..head]
        .iter()
        .map(|segment| bound_config_segment(segment))
        .collect();
    shown.push(format!(
        "… ({} more segments)",
        segments.len() - MAX_SHOWN_SEGMENTS
    ));
    shown.extend(
        segments[tail..]
            .iter()
            .map(|segment| bound_config_segment(segment)),
    );
    shown.join(".")
}

/// Redacted read view of the persisted config.
#[derive(Debug, Clone)]
pub struct ConfigView {
    /// Raw stored config, secrets redacted, with the effective
    /// `relay.requireProtectedSecurity` mirrored at both
    /// `relay.*` and `daemon.relay.*`.
    pub config: Value,
    /// Startup-only paths whose stored value differs from the
    /// launch snapshot: a restart is required for them to take
    /// effect.
    pub restart_required: Vec<String>,
    /// Stored leaf paths under known sections no consumer reads
    /// (see module docs): persisted, but inert.
    pub stored_no_consumer: Vec<String>,
}

/// Result of one applied patch.
#[derive(Debug, Clone)]
pub struct ConfigPatchResult {
    /// Redacted config after the patch (same view as `get`).
    pub config: Value,
    /// Requested paths that changed and take effect live,
    /// without a restart.
    pub applied: Vec<String>,
    /// Startup-only paths differing from the launch snapshot
    /// after the patch (see [`ConfigView::restart_required`]).
    pub restart_required: Vec<String>,
    /// Changed paths with no consumer: stored, not applied, and
    /// no restart makes them take effect.
    pub stored_no_consumer: Vec<String>,
}

/// Single-writer owner for `config.json` in one core home.
pub struct DaemonConfigStore {
    path: PathBuf,
    /// Raw config as read at store creation (daemon launch).
    /// A missing or malformed file snapshots as `{}`: launch
    /// consumers fall back to defaults in both cases, so the
    /// effective launch config is the default one. Mutex: a
    /// live provider-registry reload advances the providers
    /// subtree so `get` stops reporting it restart-required.
    /// `Arc` so a patch clones the snapshot handle, not the
    /// document; advancing it copy-on-writes via
    /// `Arc::make_mut`, so a patch in flight keeps the
    /// snapshot it started with.
    launch: Mutex<Arc<Value>>,
    /// Serializes this instance; the flock in
    /// `update_json_atomic` serializes across processes (and
    /// across store instances in one process, e.g. the core's
    /// store vs the skills controller's).
    lock: Mutex<()>,
}

impl DaemonConfigStore {
    pub fn new(home: &Path) -> Self {
        let path = home.join("config.json");
        let launch = read_raw_file(&path).unwrap_or_else(|_| Value::Object(Map::new()));
        DaemonConfigStore {
            path,
            launch: Mutex::new(Arc::new(launch)),
            lock: Mutex::new(()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Ensure the config file's parent (the core home) exists
    /// at 0700 before generic lock/atomic parents create it
    /// loose. An empty parent (relative `config.json`) is the
    /// caller's cwd and is left alone.
    fn ensure_home(&self) -> Result<()> {
        if let Some(home) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            ensure_core_home(home)?;
        }
        Ok(())
    }

    /// Raw stored document (`{}` when absent). A malformed or
    /// non-object file is an error, never a silent reset.
    pub fn read_raw(&self) -> Result<Value> {
        read_raw_file(&self.path)
    }

    /// Typed config (`DaemonConfig::default()` when absent).
    /// A malformed file is an error, never a silent reset.
    pub fn load_typed(&self) -> Result<DaemonConfig> {
        match crate::read_to_string_capped(&self.path, crate::MAX_STATE_FILE_BYTES) {
            Ok(text) => Ok(serde_json::from_str(&text)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(DaemonConfig::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// Redacted read view plus pending restart paths.
    pub fn get(&self) -> Result<ConfigView> {
        let raw = self.read_raw()?;
        Ok(ConfigView {
            restart_required: restart_required_paths(&self.launch.lock().unwrap(), &raw),
            stored_no_consumer: stored_no_consumer_paths(&raw),
            config: read_view(&raw),
        })
    }

    /// Advance the launch snapshot's `agents.providers`
    /// subtree to the stored value after a live registry
    /// reload applied it: `get`/later patches must not keep
    /// reporting those paths restart-required.
    pub fn mark_providers_live_applied(&self) -> Result<()> {
        let raw = self.read_raw()?;
        let providers = raw
            .get("agents")
            .and_then(|agents| agents.get("providers"))
            .cloned();
        let mut launch = self.launch.lock().unwrap();
        if let Some(launch_map) = Arc::make_mut(&mut launch).as_object_mut() {
            let agents = launch_map
                .entry("agents".to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            if let Some(agents) = agents.as_object_mut() {
                match providers {
                    Some(providers) => {
                        agents.insert("providers".to_string(), providers);
                    }
                    None => {
                        agents.remove("providers");
                    }
                }
            }
        }
        Ok(())
    }

    /// Whole-file typed save under the same instance mutex +
    /// cross-process flock a patch takes. Without the flock a
    /// typed save racing a daemon/CLI config patch could land
    /// between the patch's reload and rename and silently
    /// clobber it (or be clobbered by it) — whole-file vs
    /// sparse writers must serialize on one lock.
    pub fn save_typed(&self, config: &DaemonConfig) -> Result<()> {
        if config.version > 1 {
            return Err(AgentsError::InvalidConfig(format!(
                "config version {} is newer than supported (1); refusing to write it",
                config.version
            )));
        }
        // The store owns `$HOME/config.json`: create/tighten
        // the home (0700, no symlink leaf) before the lock and
        // atomic-write parents can create it with a default mode.
        self.ensure_home()?;
        let _guard = self.lock.lock().unwrap();
        let _file_lock = agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&self.path),
            Duration::from_secs(10),
        )?;
        crate::registry::write_json_atomic(&self.path, config)
    }

    /// Apply one sparse patch atomically. On any validation
    /// error the file is unchanged. Unguarded local/CLI path;
    /// daemon RPCs use [`Self::apply_patch_gated`].
    pub fn apply_patch(&self, patch: &Value) -> Result<ConfigPatchResult> {
        self.apply_patch_gated(patch, None)
    }

    /// [`Self::apply_patch`] with a commit guard claimed
    /// inside the `config.json` flock closure, after the
    /// merged result validates and immediately before it
    /// replaces the stored document (see [`CommitGuard`]):
    /// the flock wait (up to 10s on a blocking thread abort
    /// cannot recall) is part of the window a revocation can
    /// land in, so claiming before the wait would let an
    /// evicted/attenuated session, or an aborted handler,
    /// still patch the config (and trigger the caller's
    /// detached provider reload). Even a no-op patch claims,
    /// because that reload follows the commit. Refusal is
    /// `permission_denied` and writes nothing.
    pub fn apply_patch_gated(
        &self,
        patch: &Value,
        guard: Option<CommitGuard>,
    ) -> Result<ConfigPatchResult> {
        // Early cap, before normalize, validation, and the
        // flock wait: a patch
        // past the state-file cap can never produce a
        // storable document.
        check_config_bytes(patch, "patch")?;
        let patch = normalize_patch(patch)?;
        validate_patch(&patch)?;
        // As in `save_typed`: the home leaf is ensured 0700
        // before the flock/atomic parents create it loose.
        self.ensure_home()?;
        let _guard = self.lock.lock().unwrap();
        let launch = self.launch.lock().unwrap().clone();
        agents_fs::file_lock::update_json_atomic(
            &self.path,
            crate::MAX_STATE_FILE_BYTES,
            Duration::from_secs(10),
            Value::Object(Map::new()),
            move |current| {
                // Merge in place into the reloaded document
                // instead of cloning it whole and comparing
                // for dirtiness afterwards. Safe for the
                // file: `update_json_atomic` writes only
                // when this closure returns `Ok` with
                // `dirty`, so an error below discards the
                // mutated in-memory document and leaves
                // `config.json` byte-for-byte unchanged.
                // Error precedence is unchanged: result cap,
                // then typed parse, then the claim guard,
                // then the write.
                let Some(current_map) = current.as_object_mut() else {
                    return Err(AgentsError::InvalidConfig(
                        "config.json is not a JSON object; refusing to overwrite it".into(),
                    ));
                };
                let mut changed = PathCollector::default();
                merge_patch(current_map, &patch, &mut Vec::new(), &mut changed);
                // A canonical-key patch retires the legacy alias
                // spelling in the file, so the two never coexist
                // (the typed parse reads them as one field).
                // Alias retirement alone is dirty even when
                // the canonical value was already as patched.
                let mut alias_removed = false;
                if patch
                    .get("daemon")
                    .and_then(Value::as_object)
                    .is_some_and(|daemon| daemon.contains_key("hostnames"))
                {
                    if let Some(daemon) = current.get_mut("daemon").and_then(Value::as_object_mut) {
                        alias_removed |= daemon.remove("allowedHosts").is_some();
                    }
                }
                if patch.contains_key("pluginsEnabled") {
                    if let Some(map) = current.as_object_mut() {
                        alias_removed |= map.remove("plugins_enabled").is_some();
                    }
                }
                // Early result cap, before the typed parse
                // and the read-view/diff walks: a small
                // patch on a near-cap stored document must not
                // pay those copies just to be refused by the
                // write cap after them.
                check_config_bytes(current, "patch result")?;
                // The result must still parse as the typed
                // config. This also refuses unrelated patches
                // while a hand-edited known field is malformed:
                // a patch that fixes the field parses and lands,
                // anything else leaves the file untouched.
                <DaemonConfig as serde::Deserialize>::deserialize(&*current).map_err(|e| {
                    AgentsError::InvalidConfig(format!(
                        "config patch would leave config.json invalid: {e}"
                    ))
                })?;
                // Dirtiness from the merge itself: the
                // collector records every mutation (omitted
                // paths included), alias retirement is
                // tracked above — no whole-document compare.
                let dirty = changed.total() > 0 || alias_removed;
                // Omitted changed paths were never retained,
                // so they cannot be classified after the
                // fact: both lists carry the truncation
                // marker (with the total omitted count) so
                // neither reads as complete.
                let applied = join_paths_bounded(
                    changed
                        .paths
                        .iter()
                        .filter(|path| is_live_path(path, current)),
                    changed.omitted,
                );
                let stored_no_consumer = join_paths_bounded(
                    changed
                        .paths
                        .iter()
                        .filter(|path| is_stored_no_consumer_path(path, current)),
                    changed.omitted,
                );
                let result = ConfigPatchResult {
                    config: read_view(current),
                    applied,
                    restart_required: restart_required_paths(&launch, current),
                    stored_no_consumer,
                };
                // Commit point: claim gate + epoch inside the
                // flock, after validation, before the patched
                // document replaces the stored one.
                claim_guard(guard.as_ref())?;
                Ok((result, dirty))
            },
        )
    }

    // -- async wrappers ------------------------------------------------------
    //
    // The sync operations above take the instance mutex, wait up
    // to 10s on the cross-process flock, and fsync on write.
    // Running them inline on an async worker pins that worker
    // for the whole wait, so async callers use these wrappers:
    // the store is cloned as an `Arc` (owned data only) and the
    // sync operation runs on the blocking pool. Serialization
    // is unchanged — the same instance mutex + flock order the
    // operations; only the waiting thread differs. The sync API
    // stays for CLI/MCP/startup callers with no runtime worker
    // to protect.

    async fn run_blocking<T, F>(self: &Arc<Self>, op: F) -> Result<T>
    where
        F: FnOnce(&Self) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let store = self.clone();
        tokio::task::spawn_blocking(move || op(&store))
            .await
            .map_err(|e| AgentsError::Other(format!("config blocking task: {e}")))?
    }

    /// [`Self::load_typed`] on the blocking pool.
    pub async fn load_typed_async(self: &Arc<Self>) -> Result<DaemonConfig> {
        self.run_blocking(|store| store.load_typed()).await
    }

    /// [`Self::get`] on the blocking pool.
    pub async fn get_async(self: &Arc<Self>) -> Result<ConfigView> {
        self.run_blocking(|store| store.get()).await
    }

    /// [`Self::apply_patch`] on the blocking pool.
    pub async fn apply_patch_async(self: &Arc<Self>, patch: Value) -> Result<ConfigPatchResult> {
        self.apply_patch_gated_async(patch, None).await
    }

    /// [`Self::apply_patch_gated`] on the blocking pool.
    pub async fn apply_patch_gated_async(
        self: &Arc<Self>,
        patch: Value,
        guard: Option<CommitGuard>,
    ) -> Result<ConfigPatchResult> {
        self.run_blocking(move |store| store.apply_patch_gated(&patch, guard))
            .await
    }

    /// [`Self::mark_providers_live_applied`] on the blocking pool.
    pub async fn mark_providers_live_applied_async(self: &Arc<Self>) -> Result<()> {
        self.run_blocking(|store| store.mark_providers_live_applied())
            .await
    }
}

fn read_raw_file(path: &Path) -> Result<Value> {
    match crate::read_to_string_capped(path, crate::MAX_STATE_FILE_BYTES) {
        Ok(text) => {
            let value: Value = serde_json::from_str(&text).map_err(|e| {
                AgentsError::InvalidConfig(format!("config.json is not valid JSON: {e}"))
            })?;
            if !value.is_object() {
                return Err(AgentsError::InvalidConfig(
                    "config.json is not a JSON object".into(),
                ));
            }
            Ok(value)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Value::Object(Map::new())),
        Err(e) => Err(e.into()),
    }
}

/// Effective `daemon.relay.requireProtectedSecurity` from a raw
/// document: `true` unless explicitly stored `false`
/// (fail-closed, docs/relay-endpoint-security.md).
fn effective_require_protected_security(raw: &Value) -> bool {
    raw.get("daemon")
        .and_then(|daemon| daemon.get("relay"))
        .and_then(|relay| relay.get("requireProtectedSecurity"))
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

/// Redacted view: raw document with secrets replaced and the
/// effective relay enforcement flag mirrored at `relay.*` (the
/// config-RPC path) and `daemon.relay.*` (the stored path), so
/// clients see the default `true` even when nothing is stored.
/// The file itself is never materialized this way.
fn read_view(raw: &Value) -> Value {
    let mut view = raw.clone();
    // Recursive secret-key + env/headers redaction first:
    // provider `options.apiKey`, MCP env/headers, and any
    // secret-named field in a stored-no-consumer section must
    // not ride the read view just because no explicit path
    // below names it. The explicit paths after this keep the
    // documented whole-value redactions (plugin settings).
    crate::redact::redact_secret_values(&mut view);
    let effective = effective_require_protected_security(raw);
    if let Some(map) = view.as_object_mut() {
        if let Some(password) = map
            .get_mut("daemon")
            .and_then(|daemon| daemon.get_mut("auth"))
            .and_then(|auth| auth.get_mut("password"))
        {
            *password = Value::String(REDACTED.to_string());
        }
        if let Some(providers) = map
            .get_mut("agents")
            .and_then(|agents| agents.get_mut("providers"))
            .and_then(Value::as_object_mut)
        {
            for provider in providers.values_mut() {
                if let Some(env) = provider.get_mut("env").and_then(Value::as_object_mut) {
                    for value in env.values_mut() {
                        *value = Value::String(REDACTED.to_string());
                    }
                }
            }
        }
        if let Some(plugins) = map.get_mut("plugins").and_then(Value::as_object_mut) {
            for plugin in plugins.values_mut() {
                if let Some(settings) = plugin.get_mut("settings") {
                    *settings = Value::String(REDACTED.to_string());
                }
            }
        }
        // Mirror into daemon.relay when the stored shape allows;
        // a malformed stored relay value stays visible as-is and
        // the top-level mirror still reports the effective flag.
        let daemon = map
            .entry("daemon".to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(daemon) = daemon.as_object_mut() {
            let relay = daemon
                .entry("relay".to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            if let Some(relay) = relay.as_object_mut() {
                relay.insert(
                    "requireProtectedSecurity".to_string(),
                    Value::Bool(effective),
                );
            }
        }
        let relay = map
            .entry("relay".to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(relay) = relay.as_object_mut() {
            relay.insert(
                "requireProtectedSecurity".to_string(),
                Value::Bool(effective),
            );
        } else {
            // Stored top-level `relay` is not an effective path
            // (only the RPC patch shape); never let a malformed
            // stored value shadow the effective flag.
            map.insert(
                "relay".to_string(),
                serde_json::json!({ "requireProtectedSecurity": effective }),
            );
        }
    }
    view
}

/// Map RPC/legacy patch shapes onto stored paths:
/// `relay.requireProtectedSecurity` → `daemon.relay.*`,
/// `daemon.allowedHosts` → `daemon.hostnames`,
/// `plugins_enabled` → `pluginsEnabled`. Conflicting spellings
/// of one field in a single patch are an error.
fn normalize_patch(patch: &Value) -> Result<Cow<'_, Map<String, Value>>> {
    let Some(patch) = patch.as_object() else {
        return Err(AgentsError::InvalidConfig(
            "config patch must be a JSON object".into(),
        ));
    };
    // Only the legacy spellings below need rewriting, so a
    // canonical patch is borrowed as-is instead of cloned
    // whole. The owned path keeps the exact rewrite (and
    // error) order: relay, then daemon.allowedHosts, then
    // plugins_enabled.
    let has_legacy = patch.contains_key("relay")
        || patch.contains_key("plugins_enabled")
        || patch
            .get("daemon")
            .and_then(Value::as_object)
            .is_some_and(|daemon| daemon.contains_key("allowedHosts"));
    if !has_legacy {
        return Ok(Cow::Borrowed(patch));
    }
    let mut patch = patch.clone();
    if let Some(relay) = patch.remove("relay") {
        // `relay: null` removes the mapped flag, restoring its
        // fail-closed default, like any other null removal.
        let relay = if relay.is_null() {
            serde_json::json!({ "requireProtectedSecurity": null })
        } else {
            relay
        };
        let Some(relay) = relay.as_object() else {
            return Err(AgentsError::InvalidConfig(
                "relay patch must be an object or null".into(),
            ));
        };
        for key in relay.keys() {
            if key != "requireProtectedSecurity" {
                let key = bound_config_segment(key);
                return Err(AgentsError::InvalidConfig(format!(
                    "relay.{key} is not a config-RPC path; use daemon.relay.{key}"
                )));
            }
        }
        if let Some(value) = relay.get("requireProtectedSecurity") {
            insert_mapped(
                &mut patch,
                &["daemon", "relay", "requireProtectedSecurity"],
                value.clone(),
                "relay.requireProtectedSecurity",
            )?;
        }
    }
    if let Some(allowed) = patch
        .get_mut("daemon")
        .and_then(Value::as_object_mut)
        .and_then(|daemon| daemon.remove("allowedHosts"))
    {
        insert_mapped(
            &mut patch,
            &["daemon", "hostnames"],
            allowed,
            "daemon.allowedHosts",
        )?;
    }
    if let Some(enabled) = patch.remove("plugins_enabled") {
        insert_mapped(&mut patch, &["pluginsEnabled"], enabled, "plugins_enabled")?;
    }
    Ok(Cow::Owned(patch))
}

fn insert_mapped(
    patch: &mut Map<String, Value>,
    path: &[&str],
    value: Value,
    spelling: &str,
) -> Result<()> {
    let mut cursor = patch;
    for segment in &path[..path.len() - 1] {
        let entry = cursor
            .entry(segment.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        let Some(next) = entry.as_object_mut() else {
            return Err(AgentsError::InvalidConfig(format!(
                "config patch field '{}' must be an object",
                path[..path.len() - 1].join(".")
            )));
        };
        cursor = next;
    }
    let leaf = path[path.len() - 1];
    match cursor.get(leaf) {
        Some(existing) if existing != &value => Err(AgentsError::InvalidConfig(format!(
            "config patch sets {} twice with different values ({spelling} and {})",
            path.join("."),
            path.join(".")
        ))),
        _ => {
            cursor.insert(leaf.to_string(), value);
            Ok(())
        }
    }
}

/// One config leaf path. Segments are shared `Arc<str>` so a
/// deep prefix is interned once per walk instead of cloned
/// into every leaf under it (a 4MiB document can otherwise
/// amplify into gigabytes of path clones).
type ConfigPath = Vec<Arc<str>>;

/// Charged bytes one path list (applied /
/// restart-required / stored-no-consumer) may retain.
/// Past the budget, remaining paths are counted, not
/// retained, and a truncation marker names the omission
/// — a partial list must never read as complete.
const MAX_JOINED_PATH_BYTES: usize = 1024 * 1024;

/// Budgeted collector for config leaf paths. The bound
/// is charged at collection time, before a path is
/// pushed — not at join time, when every leaf's path vec
/// is already retained: a deep prefix over many leaves
/// otherwise amplifies a capped document into an
/// unbounded `Vec<ConfigPath>` (each entry a heap vec of
/// segment slots) before the joined list is ever
/// bounded. The charge covers the joined string the
/// path will become, its segment slots, and the vec /
/// string headers, so retained memory stays within the
/// budget. Collection never stops the walk that feeds
/// it (merge and diff continue; only reporting is
/// truncated): an over-budget path increments `omitted`
/// and later, smaller paths may still fit.
#[derive(Default)]
struct PathCollector {
    paths: Vec<ConfigPath>,
    retained: usize,
    omitted: usize,
}

impl PathCollector {
    fn push(&mut self, path: &ConfigPath) {
        let joined_len = path.iter().map(|s| s.len()).sum::<usize>() + path.len().saturating_sub(1);
        let charge = joined_len
            + path.len() * std::mem::size_of::<Arc<str>>()
            + std::mem::size_of::<ConfigPath>()
            + std::mem::size_of::<String>();
        if self.retained.saturating_add(charge) > MAX_JOINED_PATH_BYTES {
            self.omitted += 1;
            return;
        }
        self.retained += charge;
        self.paths.push(path.clone());
    }

    /// Retained + omitted: whether the walk reported any
    /// path at all, even one the budget refused.
    fn total(&self) -> usize {
        self.paths.len() + self.omitted
    }
}

/// Join retained paths for reporting: sorted, deduped,
/// truncation marker last when the collector omitted
/// paths. Under budget this is exactly the full list.
fn join_paths_bounded<'a>(
    paths: impl Iterator<Item = &'a ConfigPath>,
    omitted: usize,
) -> Vec<String> {
    // Each segment is echo-bounded: the collector budget
    // caps the retained total, but one retained path could
    // still carry a near-budget single segment into the
    // RPC response. Below-cap paths join exactly as before.
    let mut joined: Vec<String> = paths
        .map(|path| {
            path.iter()
                .map(|segment| bound_config_segment(segment))
                .collect::<Vec<_>>()
                .join(".")
        })
        .collect();
    joined.sort();
    joined.dedup();
    if omitted > 0 {
        joined.push(format!("… (truncated: {omitted} more paths)"));
    }
    joined
}

/// Recursive sparse merge. Objects merge, `null` removes,
/// everything else (arrays included) replaces whole. Changed
/// leaf paths are collected at patch granularity.
fn merge_patch(
    target: &mut Map<String, Value>,
    patch: &Map<String, Value>,
    path: &mut ConfigPath,
    changed: &mut PathCollector,
) {
    for (key, value) in patch {
        path.push(Arc::from(key.as_str()));
        match value {
            Value::Null => {
                if target.remove(key).is_some() {
                    changed.push(path);
                }
            }
            Value::Object(patch_obj) => match target.get_mut(key) {
                Some(Value::Object(target_obj)) => {
                    merge_patch(target_obj, patch_obj, path, changed);
                }
                _ => {
                    // Absent (or non-object) target: build the
                    // subtree first so a patch of pure removals
                    // does not materialize empty objects.
                    let mut subtree = Map::new();
                    let before = changed.total();
                    merge_patch(&mut subtree, patch_obj, path, changed);
                    if !subtree.is_empty() || target.contains_key(key) {
                        if changed.total() == before {
                            changed.push(path);
                        }
                        target.insert(key.clone(), Value::Object(subtree));
                    }
                }
            },
            _ => {
                if target.get(key) != Some(value) {
                    changed.push(path);
                    target.insert(key.clone(), value.clone());
                }
            }
        }
        path.pop();
    }
}

/// Known keys per config section. A near-miss key in a known
/// section is rejected at patch time (e.g.
/// `plugins.<id>.permission` would silently leave permissions
/// ungranted/unrestricted as written); a far-unknown key in a
/// known section is stored for forward compatibility but
/// classified stored-no-consumer — never applied, never
/// restart-required, because no consumer in this binary reads
/// it and a restart would not change that.
const TOP_KEYS: &[&str] = &[
    "version",
    "daemon",
    "agents",
    "pluginsEnabled",
    "plugins",
    "worktrees",
    "app",
    "providers",
    "features",
    "log",
];
const DAEMON_KEYS: &[&str] = &[
    "listen",
    "hostnames",
    "trustedProxies",
    "appendSystemPrompt",
    "git",
    "cors",
    "tools",
    "mcp",
    "browserTools",
    "relay",
    "auth",
    "terminalProfiles",
    "agentProfiles",
];
const AGENTS_KEYS: &[&str] = &[
    "skills",
    "providers",
    "resumeOnStartup",
    "idleRuntimeCleanup",
    "resumePrompt",
    "catalogRefreshTimeoutMs",
    "metadataGeneration",
];
const PLUGIN_KEYS: &[&str] = &[
    "source",
    "path",
    "url",
    "ref",
    "revision",
    "subdir",
    "enabled",
    "permissions",
    "settings",
];

fn is_unknown_in_known_section(path: &[Arc<str>]) -> bool {
    // Specific (longer) prefixes first: a general arm would
    // match and return before the sub-section check runs.
    let s: Vec<&str> = path.iter().map(|s| &**s).collect();
    let unknown = |key: &str, known: &[&str]| !known.contains(&key);
    match s.as_slice() {
        ["daemon", "git", key, ..] => {
            unknown(key, &["maxProcessesPerSecond", "maxProcessConcurrency"])
        }
        ["daemon", "cors", key, ..] => unknown(key, &["allowedOrigins"]),
        ["daemon", "tools", "groups", key, ..] => unknown(
            key,
            &["orchestration", "schedules", "changeRequests", "browser"],
        ),
        ["daemon", "tools", key, ..] => unknown(key, &["enabled", "groups"]),
        ["daemon", "mcp", key, ..] => unknown(key, &["enabled", "injectIntoAgents"]),
        ["daemon", "browserTools", key, ..] => unknown(key, &["enabled"]),
        ["daemon", "relay", key, ..] => unknown(
            key,
            &[
                "enabled",
                "useTls",
                "publicUseTls",
                "requireProtectedSecurity",
                "endpoint",
                "publicEndpoint",
            ],
        ),
        ["daemon", key, ..] => unknown(key, DAEMON_KEYS),
        ["agents", "skills", "selection", key, ..] => unknown(key, &["mode", "skills"]),
        ["agents", "skills", key, ..] => unknown(key, &["selection"]),
        ["agents", "metadataGeneration", key, ..] => unknown(key, &["providers", "instructions"]),
        ["agents", "providers", _, "paseoTools" | "agentsTools", key, ..] => {
            unknown(key, &["enabled", "disabledTools"])
        }
        // Provider overrides are a known section too: a
        // far-unknown key is preserved in `extra` but no
        // consumer reads it, so it is stored-no-consumer —
        // never restart-required, which the daemon would move
        // to applied after a registry rebuild.
        ["agents", "providers", _, key, ..] => unknown(key, PROVIDER_OVERRIDE_KEYS),
        ["agents", key, ..] => unknown(key, AGENTS_KEYS),
        ["plugins", _, key, ..] => unknown(key, PLUGIN_KEYS),
        ["worktrees", "servicePorts", key, ..] => unknown(key, &["range", "portScript"]),
        ["worktrees", key, ..] => unknown(key, &["root", "servicePorts"]),
        ["app", key, ..] => unknown(key, &["baseUrl"]),
        ["providers", "local", key, ..] => unknown(key, &["modelsDir"]),
        ["providers", key, ..] => unknown(key, &["local"]),
        ["features", key, ..] => unknown(key, &["dictation", "voiceMode"]),
        ["log", "console" | "file", "rotate", key, ..] => unknown(key, &["maxSize", "maxFiles"]),
        ["log", "console" | "file", key, ..] => {
            unknown(key, &["level", "format", "path", "rotate"])
        }
        ["log", key, ..] => unknown(key, &["level", "format", "console", "file"]),
        _ => false,
    }
}

/// Reject a near-miss key in a known section, naming the
/// likely intended key. Far-unknown keys pass (stored).
fn reject_near_miss(key: &str, known: &[&str], path: &str) -> Result<()> {
    if let Some(suggested) = near_miss_config_key(key, known) {
        return Err(invalid(
            path,
            &format!("unknown key; did you mean '{suggested}'?"),
        ));
    }
    Ok(())
}

/// Fields whose consumers re-read config per session/operation,
/// so a patch applies without a restart. Provider
/// `options`/`disallowedTools`/`paseoTools` resolve per
/// session, while the provider registry itself (command, env,
/// enabled, models, and Pi's `options.rpcTimeoutMs`) is built
/// at launch and rebuilt by the daemon on a provider patch.
/// Paths that are neither live nor stored-no-consumer are
/// startup-only. `doc` is the stored document after the
/// patch, used to resolve each provider's base driver for
/// the per-base no-consumer fields.
fn is_live_path(path: &[Arc<str>], doc: &Value) -> bool {
    if is_stored_no_consumer_path(path, doc) {
        return false;
    }
    let segments: Vec<&str> = path.iter().map(|s| &**s).collect();
    // Known leaves only: a typo'd subkey must not report applied.
    // Pi rpcTimeoutMs is captured at registry construction
    // (restart-required); off Pi it and clientCapabilities
    // have no consumer (stored, excluded above).
    if matches!(
        segments.as_slice(),
        ["agents", "providers", _, "options", "rpcTimeoutMs", ..]
            | [
                "agents",
                "providers",
                _,
                "options",
                "clientCapabilities",
                ..
            ]
    ) {
        return false;
    }
    matches!(
        segments.as_slice(),
        ["daemon", "appendSystemPrompt"]
            | ["daemon", "tools", "enabled"]
            | [
                "daemon",
                "tools",
                "groups",
                "orchestration" | "schedules" | "changeRequests" | "browser"
            ]
            | ["daemon", "mcp", "enabled" | "injectIntoAgents"]
            | ["agents", "skills", "selection"]
            | ["agents", "skills", "selection", "mode" | "skills"]
            | ["agents", "idleRuntimeCleanup"]
            | ["agents", "catalogRefreshTimeoutMs"]
            | ["agents", "providers", _, "options", ..]
            | ["agents", "providers", _, "disallowedTools"]
            | [
                "agents",
                "providers",
                _,
                "paseoTools" | "agentsTools",
                "enabled" | "disabledTools"
            ]
            | ["worktrees", "root"]
    )
}

/// Known fields no consumer reads today (verified per field:
/// validation/persistence only — no daemon, CLI, MCP, or core
/// runtime path reads them). They persist so a future consumer
/// or an older/newer binary keeps the value, but classifying
/// them live or restart-required would claim an effect a
/// restart cannot deliver. Far-unknown keys inside a known
/// section (provider overrides included) are the same class;
/// an unknown top-level section is startup-only instead.
/// Provider fields are per base driver
/// (`provider_override_field_no_consumer`): mock/muse launch
/// fields, mock models, and `options.rpcTimeoutMs` off Pi
/// are stored here, never restart-required or applied by a
/// registry rebuild — the registry also refuses to register
/// such an entry as written. `doc` resolves the base from
/// the entry's `extends` (else the provider id itself).
fn is_stored_no_consumer_path(path: &[Arc<str>], doc: &Value) -> bool {
    if is_unknown_in_known_section(path) {
        return true;
    }
    let segments: Vec<&str> = path.iter().map(|s| &**s).collect();
    if let ["agents", "providers", id, field @ ..] = segments.as_slice() {
        let base = doc
            .get("agents")
            .and_then(|agents| agents.get("providers"))
            .and_then(|providers| providers.get(id))
            .and_then(|entry| entry.get("extends"))
            .and_then(Value::as_str)
            .unwrap_or(id);
        if provider_override_field_no_consumer(base, field) {
            return true;
        }
        // A Pi rpcTimeoutMs that is not a positive integer is
        // ignored by the driver (registry diagnostic), so it
        // is stored, not restart-required. An ill-typed
        // supportsMcpServers (`"false"`, `0`) is the same
        // class on every base: the opt-out read ignores it
        // (registry diagnostic), so a patch must not report
        // it applied/live.
        if matches!(
            field,
            ["options", "rpcTimeoutMs", ..] | ["options", "supportsMcpServers", ..]
        ) {
            let key = field[1];
            let value = doc
                .get("agents")
                .and_then(|agents| agents.get("providers"))
                .and_then(|providers| providers.get(id))
                .and_then(|entry| entry.get("options"))
                .and_then(|options| options.get(key));
            if let Some(value) = value.filter(|value| !value.is_null()) {
                return if key == "rpcTimeoutMs" {
                    base == "pi" && !value.as_u64().is_some_and(|ms| ms > 0)
                } else {
                    !value.is_boolean()
                };
            }
        }
    }
    matches!(
        segments.as_slice(),
        // No file/console logging consumer: the daemon logs to
        // stderr unconditionally (docs/data-model.md).
        ["log", ..]
            | ["daemon", "log", ..]
            | ["daemon", "trustedProxies", ..]
            | ["daemon", "agentProfiles", ..]
            | ["daemon", "terminalProfiles", ..]
            // No relay transport consumes any relay field yet,
            // requireProtectedSecurity included.
            | ["daemon", "relay", ..]
            | ["daemon", "browserTools", ..]
            | ["agents", "providers", _, "options", "clientCapabilities", ..]
            | ["app", "baseUrl", ..]
            | ["worktrees", "servicePorts", ..]
            | ["providers", "local", "modelsDir", ..]
            | ["agents", "metadataGeneration", ..]
            // Speech runtime excised; persisted compat only.
            | ["features", "dictation", ..]
            | ["features", "voiceMode", ..]
    )
}

/// Stored leaf paths under no-consumer sections, from the raw
/// document (the read view's mirrored relay default is not
/// stored and is not listed).
fn stored_no_consumer_paths(raw: &Value) -> Vec<String> {
    // Filter during collection: only stored-no-consumer
    // leaves are charged against the budget, so unrelated
    // leaves cannot crowd them out or inflate the marker.
    let mut leaves = PathCollector::default();
    collect_leaves(raw, &mut Vec::new(), &mut leaves, &|path| {
        is_stored_no_consumer_path(path, raw)
    });
    join_paths_bounded(leaves.paths.iter(), leaves.omitted)
}

/// Startup-only leaf paths where `current` differs from the
/// launch snapshot. Both sides are normalized through the typed
/// config first, so spelling an explicit default (or a legacy
/// alias) is not a change, and empty objects left by removals
/// do not count.
fn restart_required_paths(launch: &Value, current: &Value) -> Vec<String> {
    // Filter during collection, as in
    // `stored_no_consumer_paths`: only restart-required
    // leaves charge the budget and count as omitted.
    let mut leaves = PathCollector::default();
    diff_leaves(
        &normalize_for_diff(launch),
        &normalize_for_diff(current),
        &mut Vec::new(),
        &mut leaves,
        &|path| {
            !is_live_path(path, current)
                && !is_stored_no_consumer_path(path, current)
                // A field stored-no-consumer under the launch
                // base stays out even if the entry (and its
                // `extends`) was removed since.
                && !is_stored_no_consumer_path(path, launch)
        },
    );
    join_paths_bounded(leaves.paths.iter(), leaves.omitted)
}

fn normalize_for_diff(raw: &Value) -> Value {
    // Borrowed typed parse: no whole-document clone on
    // the success path (the fallback clone is only for a
    // document the typed config refuses).
    let mut normalized = <DaemonConfig as serde::Deserialize>::deserialize(raw)
        .ok()
        .and_then(|config| serde_json::to_value(config).ok())
        .unwrap_or_else(|| raw.clone());
    prune_empty_objects(&mut normalized);
    // Top-level `relay` is an RPC patch shape, never an
    // effective stored path; a hand-written one must not read
    // as a pending restart change.
    if let Some(map) = normalized.as_object_mut() {
        map.remove("relay");
    }
    normalized
}

/// Drop empty objects in place (removals leave them
/// behind; they are not a change). Arrays are not
/// entered, matching the previous rebuilding prune.
fn prune_empty_objects(value: &mut Value) {
    if let Value::Object(map) = value {
        for inner in map.values_mut() {
            prune_empty_objects(inner);
        }
        map.retain(|_, inner| !matches!(inner, Value::Object(inner) if inner.is_empty()));
    }
}

fn diff_leaves(
    launch: &Value,
    current: &Value,
    path: &mut ConfigPath,
    leaves: &mut PathCollector,
    keep: &dyn Fn(&[Arc<str>]) -> bool,
) {
    match (launch, current) {
        (Value::Object(a), Value::Object(b)) => {
            let mut seen = std::collections::HashSet::new();
            for key in a.keys().chain(b.keys()) {
                if !seen.insert(key) {
                    continue;
                }
                path.push(Arc::from(key.as_str()));
                match (a.get(key), b.get(key)) {
                    (Some(x), Some(y)) => diff_leaves(x, y, path, leaves, keep),
                    (Some(x), None) | (None, Some(x)) => collect_leaves(x, path, leaves, keep),
                    (None, None) => {}
                }
                path.pop();
            }
        }
        _ => {
            if launch != current && keep(path) {
                leaves.push(path);
            }
        }
    }
}

fn collect_leaves(
    value: &Value,
    path: &mut ConfigPath,
    leaves: &mut PathCollector,
    keep: &dyn Fn(&[Arc<str>]) -> bool,
) {
    match value {
        Value::Object(map) if !map.is_empty() => {
            for (key, inner) in map {
                path.push(Arc::from(key.as_str()));
                collect_leaves(inner, path, leaves, keep);
                path.pop();
            }
        }
        _ => {
            if keep(path) {
                leaves.push(path);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Known-field validation. Only fields present in the patch are
// checked here (null = removal, always allowed except the
// password); the merged result additionally has to parse as
// `DaemonConfig` in `apply_patch`.
// ---------------------------------------------------------------------------

fn invalid(path: &str, expected: &str) -> AgentsError {
    // Central bound: every validation error names its field
    // through here, and the path can embed a caller-supplied
    // provider/plugin id or env name of any length.
    AgentsError::InvalidConfig(format!(
        "config patch field '{}' must be {expected}",
        bound_config_path(path)
    ))
}

fn check_bool(value: &Value, path: &str) -> Result<()> {
    if value.is_null() || value.is_boolean() {
        Ok(())
    } else {
        Err(invalid(path, "a boolean or null"))
    }
}

fn check_string(value: &Value, path: &str) -> Result<()> {
    if value.is_null() || value.is_string() {
        Ok(())
    } else {
        Err(invalid(path, "a string or null"))
    }
}

fn check_string_list(value: &Value, path: &str) -> Result<()> {
    if value.is_null()
        || value
            .as_array()
            .is_some_and(|items| items.iter().all(Value::is_string))
    {
        Ok(())
    } else {
        Err(invalid(path, "an array of strings or null"))
    }
}

fn check_bool_or_string_list(value: &Value, path: &str) -> Result<()> {
    if value.is_boolean() {
        Ok(())
    } else {
        check_string_list(value, path)
    }
}

fn check_object<'a>(value: &'a Value, path: &str) -> Result<Option<&'a Map<String, Value>>> {
    match value {
        Value::Null => Ok(None),
        Value::Object(map) => Ok(Some(map)),
        _ => Err(invalid(path, "an object or null")),
    }
}

/// A get-modify-update round trip must not overwrite a secret
/// with the `[redacted]` sentinel the read view showed: any
/// secret-named or `env`/`headers` value carrying the sentinel
/// is refused, wherever it sits in the patch. Omit unchanged
/// secret entries instead.
/// The path rides as a borrowed segment stack, joined
/// only when an error actually names it: the previous
/// shape cloned/formatted the full dotted path for every
/// key at every level, so a deep or wide patch paid
/// O(depth) string work per node on the happy path.
fn reject_redaction_sentinel_map<'a>(
    map: &'a Map<String, Value>,
    path: &mut Vec<&'a str>,
) -> Result<()> {
    for (key, entry) in map {
        path.push(key.as_str());
        let env_map = matches!(key.as_str(), "env" | "headers" | "environment");
        if crate::redact::is_secret_key(key) && entry.as_str() == Some(REDACTED) {
            return Err(AgentsError::InvalidConfig(format!(
                "config patch field '{}' carries the redaction \
                         sentinel; omit unchanged secret entries instead of \
                         writing the redacted value back",
                bound_config_path_segments(path)
            )));
        }
        if env_map {
            if let Some(env) = entry.as_object() {
                for (name, env_value) in env {
                    if env_value.as_str() == Some(REDACTED) {
                        path.push(name.as_str());
                        return Err(AgentsError::InvalidConfig(format!(
                            "config patch field '{}' carries \
                                     the redaction sentinel; omit unchanged env \
                                     entries instead of writing the redacted \
                                     value back",
                            bound_config_path_segments(path)
                        )));
                    }
                }
            }
        }
        reject_redaction_sentinel(entry, path)?;
        path.pop();
    }
    Ok(())
}

fn reject_redaction_sentinel<'a>(value: &'a Value, path: &mut Vec<&'a str>) -> Result<()> {
    match value {
        Value::Object(map) => reject_redaction_sentinel_map(map, path),
        Value::Array(items) => {
            for item in items {
                reject_redaction_sentinel(item, path)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn validate_patch(patch: &Map<String, Value>) -> Result<()> {
    reject_redaction_sentinel_map(patch, &mut Vec::new())?;
    for (key, value) in patch {
        match key.as_str() {
            "version" => {
                if !value.is_null() && value.as_u64() != Some(1) {
                    return Err(invalid("version", "1 or null"));
                }
            }
            "daemon" => validate_daemon_patch(value)?,
            "agents" => validate_agents_patch(value)?,
            "pluginsEnabled" => check_bool(value, "pluginsEnabled")?,
            "plugins" => validate_plugins_patch(value)?,
            "worktrees" => {
                if let Some(worktrees) = check_object(value, "worktrees")? {
                    for key in worktrees.keys() {
                        reject_near_miss(
                            key,
                            &["root", "servicePorts"],
                            &format!("worktrees.{key}"),
                        )?;
                    }
                    if let Some(root) = worktrees.get("root") {
                        check_string(root, "worktrees.root")?;
                        // Blank/tilde roots would land checkouts
                        // in the cwd or a literal `~` directory;
                        // a relative root is home-relative
                        // (resolve_worktrees_root).
                        if let Some(root) = root.as_str() {
                            if root.trim().is_empty()
                                || root == "~"
                                || root.starts_with("~/")
                                || root.starts_with("~\\")
                            {
                                return Err(invalid(
                                    "worktrees.root",
                                    "a non-empty absolute or home-relative path or null",
                                ));
                            }
                        }
                    }
                    if let Some(ports) = worktrees.get("servicePorts") {
                        if let Some(ports) = check_object(ports, "worktrees.servicePorts")? {
                            for key in ports.keys() {
                                reject_near_miss(
                                    key,
                                    &["range", "portScript"],
                                    &format!("worktrees.servicePorts.{key}"),
                                )?;
                            }
                            if let Some(range) = ports.get("range") {
                                check_string(range, "worktrees.servicePorts.range")?;
                            }
                            if let Some(script) = ports.get("portScript") {
                                check_string(script, "worktrees.servicePorts.portScript")?;
                            }
                        }
                    }
                }
            }
            "app" => {
                if let Some(app) = check_object(value, "app")? {
                    for key in app.keys() {
                        reject_near_miss(key, &["baseUrl"], &format!("app.{key}"))?;
                    }
                    if let Some(base_url) = app.get("baseUrl") {
                        check_string(base_url, "app.baseUrl")?;
                    }
                }
            }
            "providers" => {
                if let Some(providers) = check_object(value, "providers")? {
                    for key in providers.keys() {
                        reject_near_miss(key, &["local"], &format!("providers.{key}"))?;
                    }
                    if let Some(local) = providers.get("local") {
                        if let Some(local) = check_object(local, "providers.local")? {
                            for key in local.keys() {
                                reject_near_miss(
                                    key,
                                    &["modelsDir"],
                                    &format!("providers.local.{key}"),
                                )?;
                            }
                            if let Some(dir) = local.get("modelsDir") {
                                check_string(dir, "providers.local.modelsDir")?;
                            }
                        }
                    }
                }
            }
            "features" => {
                if let Some(features) = check_object(value, "features")? {
                    for key in features.keys() {
                        reject_near_miss(
                            key,
                            &["dictation", "voiceMode"],
                            &format!("features.{key}"),
                        )?;
                    }
                    for name in ["dictation", "voiceMode"] {
                        if let Some(feature) = features.get(name) {
                            check_object(feature, &format!("features.{name}"))?;
                        }
                    }
                }
            }
            "log" => validate_log_patch(value)?,
            // Unknown top-level sections pass through raw, but
            // a near-miss of a known section is a typo, not a
            // future section.
            _ => reject_near_miss(key, TOP_KEYS, key)?,
        }
    }
    Ok(())
}

fn validate_daemon_patch(value: &Value) -> Result<()> {
    if value.is_null() {
        // Removing the whole section would also remove a stored
        // `daemon.auth.password`, bypassing the password gate.
        return Err(AgentsError::InvalidConfig(
            "daemon section is not removable through config; patch its fields".into(),
        ));
    }
    let Some(daemon) = check_object(value, "daemon")? else {
        return Ok(());
    };
    for (key, value) in daemon {
        match key.as_str() {
            "listen" => {
                check_string(value, "daemon.listen")?;
                if let Some(listen) = value.as_str() {
                    if parse_listen(listen).is_none() {
                        return Err(AgentsError::InvalidConfig(format!(
                            "config patch field 'daemon.listen' must be host:port, got {:?}",
                            bound_config_segment(listen)
                        )));
                    }
                }
            }
            "hostnames" | "trustedProxies" => {
                check_bool_or_string_list(value, &format!("daemon.{key}"))?;
            }
            "appendSystemPrompt" => check_string(value, "daemon.appendSystemPrompt")?,
            "git" => {
                if let Some(git) = check_object(value, "daemon.git")? {
                    for key in git.keys() {
                        reject_near_miss(
                            key,
                            &["maxProcessesPerSecond", "maxProcessConcurrency"],
                            &format!("daemon.git.{key}"),
                        )?;
                    }
                    for name in ["maxProcessesPerSecond", "maxProcessConcurrency"] {
                        if let Some(limit) = git.get(name) {
                            if !limit.is_null()
                                && !limit
                                    .as_u64()
                                    .is_some_and(|n| (1..=u32::MAX as u64).contains(&n))
                            {
                                return Err(invalid(
                                    &format!("daemon.git.{name}"),
                                    "a positive integer or null",
                                ));
                            }
                        }
                    }
                }
            }
            "cors" => {
                if let Some(cors) = check_object(value, "daemon.cors")? {
                    for key in cors.keys() {
                        reject_near_miss(key, &["allowedOrigins"], &format!("daemon.cors.{key}"))?;
                    }
                    if let Some(origins) = cors.get("allowedOrigins") {
                        check_string_list(origins, "daemon.cors.allowedOrigins")?;
                    }
                }
            }
            "tools" => {
                if let Some(tools) = check_object(value, "daemon.tools")? {
                    for key in tools.keys() {
                        reject_near_miss(
                            key,
                            &["enabled", "groups"],
                            &format!("daemon.tools.{key}"),
                        )?;
                    }
                    if let Some(enabled) = tools.get("enabled") {
                        check_bool(enabled, "daemon.tools.enabled")?;
                    }
                    if let Some(groups) = tools.get("groups") {
                        if let Some(groups) = check_object(groups, "daemon.tools.groups")? {
                            for name in groups.keys() {
                                reject_near_miss(
                                    name,
                                    &["orchestration", "schedules", "changeRequests", "browser"],
                                    &format!("daemon.tools.groups.{name}"),
                                )?;
                            }
                            for (name, group) in groups {
                                check_bool(
                                    group,
                                    &format!("daemon.tools.groups.{}", bound_config_segment(name)),
                                )?;
                            }
                        }
                    }
                }
            }
            "mcp" => {
                if let Some(mcp) = check_object(value, "daemon.mcp")? {
                    for key in mcp.keys() {
                        reject_near_miss(
                            key,
                            &["enabled", "injectIntoAgents"],
                            &format!("daemon.mcp.{key}"),
                        )?;
                    }
                    for name in ["enabled", "injectIntoAgents"] {
                        if let Some(flag) = mcp.get(name) {
                            check_bool(flag, &format!("daemon.mcp.{name}"))?;
                        }
                    }
                }
            }
            "browserTools" => {
                if let Some(browser) = check_object(value, "daemon.browserTools")? {
                    for key in browser.keys() {
                        reject_near_miss(key, &["enabled"], &format!("daemon.browserTools.{key}"))?;
                    }
                    if let Some(enabled) = browser.get("enabled") {
                        check_bool(enabled, "daemon.browserTools.enabled")?;
                    }
                }
            }
            "relay" => {
                if let Some(relay) = check_object(value, "daemon.relay")? {
                    for key in relay.keys() {
                        reject_near_miss(
                            key,
                            &[
                                "enabled",
                                "useTls",
                                "publicUseTls",
                                "requireProtectedSecurity",
                                "endpoint",
                                "publicEndpoint",
                            ],
                            &format!("daemon.relay.{key}"),
                        )?;
                    }
                    for name in [
                        "enabled",
                        "useTls",
                        "publicUseTls",
                        "requireProtectedSecurity",
                    ] {
                        if let Some(flag) = relay.get(name) {
                            check_bool(flag, &format!("daemon.relay.{name}"))?;
                        }
                    }
                    for name in ["endpoint", "publicEndpoint"] {
                        if let Some(endpoint) = relay.get(name) {
                            check_string(endpoint, &format!("daemon.relay.{name}"))?;
                        }
                    }
                }
            }
            "auth" => {
                // Any touch — set, replace, or null-remove —
                // could create or delete the stored password
                // hash under `daemon.manage` alone.
                return Err(AgentsError::InvalidConfig(
                    "daemon.auth is not patchable through config; \
                     use daemon.auth.password.set"
                        .into(),
                ));
            }
            "terminalProfiles" | "agentProfiles" => {
                // Whole-list fields: the patch replaces the list.
                if !value.is_null()
                    && !value
                        .as_array()
                        .is_some_and(|items| items.iter().all(Value::is_object))
                {
                    return Err(invalid(
                        &format!("daemon.{key}"),
                        "an array of profile objects or null",
                    ));
                }
            }
            _ => reject_near_miss(key, DAEMON_KEYS, &format!("daemon.{key}"))?,
        }
    }
    Ok(())
}

fn validate_agents_patch(value: &Value) -> Result<()> {
    let Some(agents) = check_object(value, "agents")? else {
        return Ok(());
    };
    for (key, value) in agents {
        match key.as_str() {
            "skills" => {
                if let Some(skills) = check_object(value, "agents.skills")? {
                    for key in skills.keys() {
                        reject_near_miss(key, &["selection"], &format!("agents.skills.{key}"))?;
                    }
                    if let Some(selection) = skills.get("selection") {
                        validate_skill_selection(selection)?;
                    }
                }
            }
            "providers" => {
                if let Some(providers) = check_object(value, "agents.providers")? {
                    for (id, provider) in providers {
                        if id.trim().is_empty() {
                            return Err(invalid("agents.providers", "keyed by non-empty ids"));
                        }
                        validate_provider_patch(id, provider)?;
                    }
                }
            }
            "resumeOnStartup" | "idleRuntimeCleanup" => {
                check_bool(value, &format!("agents.{key}"))?;
            }
            "resumePrompt" => check_string(value, "agents.resumePrompt")?,
            "catalogRefreshTimeoutMs" => {
                // Bounded: the value feeds a timer deadline, so
                // an over-cap write is rejected here instead of
                // being clamped silently at resolve time.
                if !value.is_null()
                    && !value
                        .as_u64()
                        .is_some_and(|ms| ms > 0 && ms <= MAX_CATALOG_REFRESH_TIMEOUT_MS)
                {
                    return Err(invalid(
                        "agents.catalogRefreshTimeoutMs",
                        &format!(
                            "a positive integer up to {MAX_CATALOG_REFRESH_TIMEOUT_MS} or null"
                        ),
                    ));
                }
            }
            "metadataGeneration" => {
                if let Some(generation) = check_object(value, "agents.metadataGeneration")? {
                    for key in generation.keys() {
                        reject_near_miss(
                            key,
                            &["providers", "instructions"],
                            &format!("agents.metadataGeneration.{key}"),
                        )?;
                    }
                    if let Some(providers) = generation.get("providers") {
                        if !providers.is_null() && !providers.is_array() {
                            return Err(invalid(
                                "agents.metadataGeneration.providers",
                                "an array or null",
                            ));
                        }
                    }
                    if let Some(instructions) = generation.get("instructions") {
                        check_string(instructions, "agents.metadataGeneration.instructions")?;
                    }
                }
            }
            _ => reject_near_miss(key, AGENTS_KEYS, &format!("agents.{key}"))?,
        }
    }
    Ok(())
}

fn validate_skill_selection(selection: &Value) -> Result<()> {
    if selection.is_null() {
        return Ok(());
    }
    let Some(selection) = selection.as_object() else {
        return Err(invalid(
            "agents.skills.selection",
            "{mode:\"all\"} | {mode:\"custom\",skills:string[]} or null",
        ));
    };
    for key in selection.keys() {
        reject_near_miss(
            key,
            &["mode", "skills"],
            &format!("agents.skills.selection.{key}"),
        )?;
    }
    match selection.get("mode").and_then(Value::as_str) {
        Some("all") => Ok(()),
        Some("custom") => match selection.get("skills") {
            Some(skills) => check_string_list(skills, "agents.skills.selection.skills"),
            None => Err(invalid(
                "agents.skills.selection.skills",
                "an array of strings",
            )),
        },
        _ => Err(invalid(
            "agents.skills.selection.mode",
            "\"all\" or \"custom\"",
        )),
    }
}

fn validate_provider_patch(id: &str, value: &Value) -> Result<()> {
    // The id segment is bounded once here so every derived
    // error path (and its happy-path formatting) stays small
    // however long the configured id is.
    let base = format!("agents.providers.{}", bound_config_segment(id));
    let Some(provider) = check_object(value, &base)? else {
        return Ok(());
    };
    for (key, value) in provider {
        match key.as_str() {
            "extends" | "label" | "description" => {
                check_string(value, &format!("{base}.{key}"))?;
            }
            "order" => {
                if !value.is_null() && !value.is_number() {
                    return Err(invalid(&format!("{base}.order"), "a number or null"));
                }
            }
            "command" => {
                if !value.is_null() && !value.is_string() {
                    check_string_list(value, &format!("{base}.command"))?;
                }
            }
            "args" | "envPassThrough" => check_string_list(value, &format!("{base}.{key}"))?,
            "enabled" => check_bool(value, &format!("{base}.enabled"))?,
            "env" => {
                if let Some(env) = check_object(value, &format!("{base}.env"))? {
                    for (name, entry) in env {
                        let name = bound_config_segment(name);
                        check_string(entry, &format!("{base}.env.{name}"))?;
                        if entry.as_str() == Some(REDACTED) {
                            return Err(AgentsError::InvalidConfig(format!(
                                "config patch field '{base}.env.{name}' carries the \
                                 redaction sentinel; omit unchanged env entries \
                                 instead of writing the redacted value back"
                            )));
                        }
                    }
                }
            }
            "models" | "additionalModels" => {
                if !value.is_null() {
                    let Some(models) = value.as_array() else {
                        return Err(invalid(&format!("{base}.{key}"), "an array or null"));
                    };
                    for model in models {
                        let valid = model.is_string()
                            || model
                                .as_object()
                                .is_some_and(|m| m.get("id").is_some_and(Value::is_string));
                        if !valid {
                            return Err(invalid(
                                &format!("{base}.{key}"),
                                "entries that are model ids or {id, …} objects",
                            ));
                        }
                    }
                }
            }
            "paseoTools" | "agentsTools" => {
                // Error paths echo the spelling the caller used
                // (`agentsTools` canonical, `paseoTools` legacy
                // alias), not always the legacy name.
                if let Some(tools) = check_object(value, &format!("{base}.{key}"))? {
                    for tool_key in tools.keys() {
                        reject_near_miss(
                            tool_key,
                            &["enabled", "disabledTools"],
                            &format!("{base}.{key}.{tool_key}"),
                        )?;
                    }
                    if let Some(enabled) = tools.get("enabled") {
                        check_bool(enabled, &format!("{base}.{key}.enabled"))?;
                    }
                    if let Some(disabled) = tools.get("disabledTools") {
                        check_string_list(disabled, &format!("{base}.{key}.disabledTools"))?;
                    }
                }
            }
            "options" => {
                check_object(value, &format!("{base}.options"))?;
            }
            "disallowedTools" => {
                check_string_list(value, &format!("{base}.disallowedTools"))?;
            }
            _ => {
                // A near-miss key would be stored and ignored
                // (`enable: false` leaving the provider enabled);
                // refuse the patch naming the likely key. Far
                // unknown keys pass through for forward compat.
                if let Some(suggested) = near_miss_config_key(key, PROVIDER_OVERRIDE_KEYS) {
                    return Err(invalid(
                        &format!("{base}.{key}"),
                        &format!("unknown key; did you mean '{suggested}'?"),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn validate_plugins_patch(value: &Value) -> Result<()> {
    let Some(plugins) = check_object(value, "plugins")? else {
        return Ok(());
    };
    for (id, plugin) in plugins {
        if id.trim().is_empty() {
            return Err(invalid("plugins", "keyed by non-empty ids"));
        }
        let base = format!("plugins.{}", bound_config_segment(id));
        let Some(plugin) = check_object(plugin, &base)? else {
            continue;
        };
        for key in plugin.keys() {
            reject_near_miss(key, PLUGIN_KEYS, &format!("{base}.{key}"))?;
        }
        for name in ["source", "path", "url", "ref", "revision", "subdir"] {
            if let Some(field) = plugin.get(name) {
                check_string(field, &format!("{base}.{name}"))?;
            }
        }
        if let Some(enabled) = plugin.get("enabled") {
            check_bool(enabled, &format!("{base}.enabled"))?;
        }
        if let Some(permissions) = plugin.get("permissions") {
            check_string_list(permissions, &format!("{base}.permissions"))?;
        }
    }
    Ok(())
}

fn validate_log_patch(value: &Value) -> Result<()> {
    let Some(log) = check_object(value, "log")? else {
        return Ok(());
    };
    for key in log.keys() {
        reject_near_miss(
            key,
            &["level", "format", "console", "file"],
            &format!("log.{key}"),
        )?;
    }
    for name in ["level", "format"] {
        if let Some(field) = log.get(name) {
            check_string(field, &format!("log.{name}"))?;
        }
    }
    for section in ["console", "file"] {
        if let Some(section_value) = log.get(section) {
            if let Some(section_map) = check_object(section_value, &format!("log.{section}"))? {
                for key in section_map.keys() {
                    reject_near_miss(
                        key,
                        &["level", "format", "path", "rotate"],
                        &format!("log.{section}.{key}"),
                    )?;
                }
                for name in ["level", "format", "path"] {
                    if let Some(field) = section_map.get(name) {
                        check_string(field, &format!("log.{section}.{name}"))?;
                    }
                }
                if let Some(rotate) = section_map.get("rotate") {
                    if let Some(rotate) = check_object(rotate, &format!("log.{section}.rotate"))? {
                        for key in rotate.keys() {
                            reject_near_miss(
                                key,
                                &["maxSize", "maxFiles"],
                                &format!("log.{section}.rotate.{key}"),
                            )?;
                        }
                        for name in ["maxSize", "maxFiles"] {
                            if let Some(field) = rotate.get(name) {
                                if !field.is_null() && !field.is_number() && !field.is_string() {
                                    return Err(invalid(
                                        &format!("log.{section}.rotate.{name}"),
                                        "a number, string, or null",
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn store_with(home: &Path, config: Option<&str>) -> DaemonConfigStore {
        if let Some(config) = config {
            std::fs::write(home.join("config.json"), config).unwrap();
        }
        DaemonConfigStore::new(home)
    }

    fn stored(home: &Path) -> Value {
        serde_json::from_str(&std::fs::read_to_string(home.join("config.json")).unwrap()).unwrap()
    }

    /// Queued proof: wait (30s deadline, not a fixed poll
    /// count) until a spawned writer holds the store
    /// mutex, i.e. it is queued on the externally held
    /// flock and cannot have committed.
    fn wait_queued_on_flock(store: &Arc<DaemonConfigStore>) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if store.lock.try_lock().is_err() {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "writer never queued on the config flock"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Bounded join: the spawned writer sends its result
    /// over mpsc; `recv_timeout` bounds the wait instead
    /// of an unbounded `join` hanging the suite.
    fn recv_writer<T>(rx: std::sync::mpsc::Receiver<T>, what: &str) -> T {
        rx.recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|e| panic!("{what} never finished: {e}"))
    }

    #[test]
    fn typed_save_serializes_on_the_patch_flock() {
        // A whole-file typed save must wait for the same flock a
        // sparse patch holds, not rename over its reload window.
        let home = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(store_with(
            home.path(),
            Some(r#"{"version":1,"daemon":{"listen":"127.0.0.1:6767"}}"#),
        ));
        let held = agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&home.path().join("config.json")),
            Duration::from_secs(30),
        )
        .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let saver = {
            let store = store.clone();
            std::thread::spawn(move || {
                let _ = tx.send(store.save_typed(&DaemonConfig::default()));
            })
        };
        // Queued proof instead of a negative sleep: the
        // saver holds the store mutex and cannot finish
        // while the flock is held externally.
        wait_queued_on_flock(&store);
        assert!(
            matches!(rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)),
            "typed save must wait on the flock"
        );
        drop(held);
        recv_writer(rx, "typed save").unwrap();
        saver.join().unwrap();
        assert_eq!(stored(home.path())["daemon"]["listen"], "127.0.0.1:6767");
    }

    /// A gated config patch queued on the `config.json` flock
    /// (10s wait on a blocking thread abort cannot recall)
    /// must write nothing when the issuing session is evicted
    /// (epoch bump) or its handler aborted (gate cancel)
    /// during the wait.
    #[cfg(unix)]
    #[test]
    fn gated_patch_refused_when_evicted_or_aborted_during_flock_wait() {
        use crate::commit_gate::{AuthorityEpochSnapshot, CommitGate};
        use std::sync::atomic::{AtomicU64, Ordering};

        let home = tempfile::tempdir().unwrap();
        let store = Arc::new(store_with(home.path(), Some(r#"{"version":1}"#)));
        store
            .apply_patch(&json!({"daemon": {"appendSystemPrompt": "seed"}}))
            .unwrap();
        let seeded = std::fs::read_to_string(home.path().join("config.json")).unwrap();
        let epoch = Arc::new(AtomicU64::new(0));
        let hold_flock = || {
            agents_fs::file_lock::FileLock::acquire(
                &agents_fs::file_lock::lock_path_for(&home.path().join("config.json")),
                Duration::from_secs(30),
            )
            .unwrap()
        };

        // Evicted during the flock wait.
        let external = hold_flock();
        let patch_store = store.clone();
        let patch_guard = Some(CommitGuard::new(
            CommitGate::new(),
            AuthorityEpochSnapshot::capture(epoch.clone()),
        ));
        let (tx, rx) = std::sync::mpsc::channel();
        let patch = std::thread::spawn(move || {
            let _ = tx.send(patch_store.apply_patch_gated(
                &json!({"daemon": {"appendSystemPrompt": "revoked"}}),
                patch_guard,
            ));
        });
        wait_queued_on_flock(&store);
        epoch.fetch_add(1, Ordering::SeqCst); // eviction
        drop(external);
        let err = recv_writer(rx, "gated patch").unwrap_err();
        patch.join().unwrap();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.json")).unwrap(),
            seeded,
            "revoked patch wrote config"
        );

        // Handler aborted during the flock wait.
        let external = hold_flock();
        let gate = CommitGate::new();
        let patch_store = store.clone();
        let patch_guard = Some(CommitGuard::new(
            gate.clone(),
            AuthorityEpochSnapshot::capture(epoch.clone()),
        ));
        let (tx, rx) = std::sync::mpsc::channel();
        let patch = std::thread::spawn(move || {
            let _ = tx.send(patch_store.apply_patch_gated(
                &json!({"daemon": {"appendSystemPrompt": "aborted"}}),
                patch_guard,
            ));
        });
        wait_queued_on_flock(&store);
        gate.cancel_if_pending(); // handler abort
        drop(external);
        let err = recv_writer(rx, "gated patch").unwrap_err();
        patch.join().unwrap();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.json")).unwrap(),
            seeded,
            "aborted patch wrote config"
        );

        // Positive control: a current-epoch gated patch commits.
        store
            .apply_patch_gated(
                &json!({"daemon": {"appendSystemPrompt": "applied"}}),
                Some(CommitGuard::new(
                    CommitGate::new(),
                    AuthorityEpochSnapshot::capture(epoch.clone()),
                )),
            )
            .unwrap();
        assert_eq!(
            stored(home.path())["daemon"]["appendSystemPrompt"],
            "applied"
        );
    }

    /// Regression: an async config update waiting on a contended
    /// flock must not pin the async worker. On a current-thread
    /// runtime a timer can only fire while the patch waits if
    /// the wait happens on the blocking pool.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn async_patch_waits_on_flock_without_pinning_worker() {
        let home = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(store_with(home.path(), Some(r#"{"version":1}"#)));
        let held = agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&home.path().join("config.json")),
            Duration::from_secs(30),
        )
        .unwrap();
        let patch = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .apply_patch_async(json!({"daemon": {"appendSystemPrompt": "async"}}))
                    .await
            })
        };
        // Queued proof: the blocking writer holds the
        // store mutex, queued on the external flock.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while store.lock.try_lock().is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "async patch never queued on the flock"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::timeout(
            Duration::from_secs(30),
            tokio::time::sleep(Duration::from_millis(100)),
        )
        .await
        .expect("timer must progress while the patch waits on the flock");
        assert!(!patch.is_finished(), "patch must still wait on the flock");
        drop(held);
        tokio::time::timeout(Duration::from_secs(30), patch)
            .await
            .expect("async patch never finished")
            .unwrap()
            .unwrap();
        assert_eq!(stored(home.path())["daemon"]["appendSystemPrompt"], "async");
    }

    /// Concurrent async patches serialize on the store mutex +
    /// flock: neither field is lost.
    #[tokio::test(flavor = "current_thread")]
    async fn concurrent_async_patches_lose_no_fields() {
        let home = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(store_with(home.path(), Some(r#"{"version":1}"#)));
        let first = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .apply_patch_async(json!({"daemon": {"appendSystemPrompt": "one"}}))
                    .await
            })
        };
        let second = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .apply_patch_async(json!({"agents": {"idleRuntimeCleanup": false}}))
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(30), first)
            .await
            .expect("first patch never finished")
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), second)
            .await
            .expect("second patch never finished")
            .unwrap()
            .unwrap();
        let stored = stored(home.path());
        assert_eq!(stored["daemon"]["appendSystemPrompt"], "one");
        assert_eq!(stored["agents"]["idleRuntimeCleanup"], false);
    }

    #[test]
    fn patch_and_result_serialized_caps_checked_early() {
        // Huge patch: refused on size before normalize (the
        // relay key below is also a normalize error) and
        // before the flock (no lock or config file created).
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), None);
        let huge = json!({
            "relay": { "bogus": "x".repeat(MAX_CONFIG_PATCH_BYTES) }
        });
        let err = store.apply_patch(&huge).unwrap_err();
        assert!(err.to_string().contains("config patch exceeds"), "{err}");
        assert!(!home.path().join("config.json").exists());
        assert!(!home.path().join("config.json.lock").exists());

        // Valid near-cap patch passes and lands.
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        let prompt = "x".repeat(MAX_CONFIG_PATCH_BYTES - 4096);
        store
            .apply_patch(&json!({ "daemon": { "appendSystemPrompt": prompt } }))
            .unwrap();
        let before = std::fs::read(home.path().join("config.json")).unwrap();
        assert_eq!(
            stored(home.path())["daemon"]["appendSystemPrompt"]
                .as_str()
                .unwrap()
                .len(),
            MAX_CONFIG_PATCH_BYTES - 4096
        );

        // A small patch whose result crosses the cap is
        // refused on the result, file byte-for-byte unchanged.
        let err = store
            .apply_patch(&json!({ "daemon": { "futureKnob": "y".repeat(8192) } }))
            .unwrap_err();
        assert!(
            err.to_string().contains("config patch result exceeds"),
            "{err}"
        );
        assert_eq!(
            std::fs::read(home.path().join("config.json")).unwrap(),
            before,
            "over-cap result wrote config"
        );
    }

    #[test]
    fn near_miss_in_known_sections_rejected_far_unknown_stored_no_consumer() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        // Security: singular `permission` must not silently
        // store while the operator believes grants changed.
        let err = store
            .apply_patch(&json!({"plugins": {"p1": {"permission": ["tools"]}}}))
            .unwrap_err();
        assert!(err.to_string().contains("permissions"), "{err}");
        // Near-miss in other known sections likewise.
        for patch in [
            json!({"daemon": {"listn": "127.0.0.1:1"}}),
            json!({"agents": {"idleRuntimeCleanp": true}}),
            json!({"daemon": {"tools": {"groups": {"orchestrations": false}}}}),
            json!({"pluginEnabled": true}),
        ] {
            assert!(store.apply_patch(&patch).is_err(), "{patch}");
        }
        // Far-unknown key in a known section: stored, but
        // neither applied nor restart-required.
        let result = store
            .apply_patch(&json!({"daemon": {"futureKnob": 3}}))
            .unwrap();
        assert!(result.applied.is_empty(), "{:?}", result.applied);
        assert!(
            result.restart_required.is_empty(),
            "{:?}",
            result.restart_required
        );
        assert_eq!(result.stored_no_consumer, ["daemon.futureKnob"]);
        let view = store.get().unwrap();
        assert!(view.restart_required.is_empty());
        assert_eq!(view.stored_no_consumer, ["daemon.futureKnob"]);
    }

    /// Drift table for the three classification classes
    /// (docs/data-model.md §2): each patch lands in exactly the
    /// named list. Provider registry paths are restart-required
    /// at the store; the daemon moves known ones to applied
    /// after its registry rebuild, stored-no-consumer ones
    /// never move.
    #[test]
    fn classification_table_applied_restart_stored() {
        // (case, patch, applied, restart_required, stored)
        type Case = (
            &'static str,
            Value,
            &'static [&'static str],
            &'static [&'static str],
            &'static [&'static str],
        );
        let cases: &[Case] = &[
            (
                "browserTools",
                json!({"daemon": {"browserTools": {"enabled": true}}}),
                &[],
                &[],
                &["daemon.browserTools.enabled"],
            ),
            (
                "daemon.log",
                json!({"daemon": {"log": {"level": "debug"}}}),
                &[],
                &[],
                &["daemon.log.level"],
            ),
            (
                "clientCapabilities",
                json!({"agents": {"providers": {"claude": {
                    "options": {"clientCapabilities": {"fs": true}},
                }}}}),
                &[],
                &[],
                &["agents.providers.claude.options.clientCapabilities.fs"],
            ),
            (
                // rpcTimeoutMs is Pi-only: off Pi it has no
                // consumer, never restart-required/applied.
                "rpcTimeoutMs off Pi",
                json!({"agents": {"providers": {"claude": {
                    "options": {"rpcTimeoutMs": 5000},
                }}}}),
                &[],
                &[],
                &["agents.providers.claude.options.rpcTimeoutMs"],
            ),
            (
                "rpcTimeoutMs on Pi",
                json!({"agents": {"providers": {"pi": {
                    "options": {"rpcTimeoutMs": 5000},
                }}}}),
                &[],
                &["agents.providers.pi.options.rpcTimeoutMs"],
                &[],
            ),
            (
                // Ill-typed supportsMcpServers is ignored by
                // the opt-out read (registry diagnostic), so
                // it is stored, never applied/live; the
                // boolean form is live (classification test
                // above).
                "supportsMcpServers ill-typed",
                json!({"agents": {"providers": {"claude": {
                    "options": {"supportsMcpServers": "false"},
                }}}}),
                &[],
                &[],
                &["agents.providers.claude.options.supportsMcpServers"],
            ),
            (
                "rpcTimeoutMs invalid on Pi",
                json!({"agents": {"providers": {"pi": {
                    "options": {"rpcTimeoutMs": 0},
                }}}}),
                &[],
                &[],
                &["agents.providers.pi.options.rpcTimeoutMs"],
            ),
            (
                // Mock is in-process with a fixed catalog:
                // launch and model fields are inert per base,
                // resolved through `extends`.
                "mock launch/models fields",
                json!({"agents": {"providers": {"mine": {
                    "extends": "mock",
                    "env": {"TOKEN": "x"},
                    "models": ["m1"],
                }}}}),
                &[],
                &["agents.providers.mine.extends"],
                &[
                    "agents.providers.mine.env.TOKEN",
                    "agents.providers.mine.models",
                ],
            ),
            (
                // Muse is catalog-only: launch fields inert,
                // models reach the catalog (restart class).
                "muse launch field",
                json!({"agents": {"providers": {"muse": {
                    "command": ["muse", "serve"],
                }}}}),
                &[],
                &[],
                &["agents.providers.muse.command"],
            ),
            (
                "disallowedTools",
                json!({"agents": {"providers": {"claude": {
                    "disallowedTools": ["WebSearch"],
                }}}}),
                &["agents.providers.claude.disallowedTools"],
                &[],
                &[],
            ),
            (
                "far-unknown known-section",
                json!({"daemon": {"futureKnob": 3}}),
                &[],
                &[],
                &["daemon.futureKnob"],
            ),
            (
                "far-unknown provider key",
                json!({"agents": {"providers": {"claude": {"futureKnob": 3}}}}),
                &[],
                &[],
                &["agents.providers.claude.futureKnob"],
            ),
            (
                "known provider key",
                json!({"agents": {"providers": {"claude": {"label": "Claude"}}}}),
                &[],
                &["agents.providers.claude.label"],
                &[],
            ),
        ];
        for (case, patch, applied, restart, stored_paths) in cases {
            let home = tempfile::tempdir().unwrap();
            let store = store_with(home.path(), Some(r#"{"version":1}"#));
            let result = store.apply_patch(patch).unwrap();
            assert_eq!(result.applied, *applied, "{case}: applied");
            assert_eq!(result.restart_required, *restart, "{case}: restart");
            assert_eq!(result.stored_no_consumer, *stored_paths, "{case}: stored");
            // `get` agrees on the stored class from the raw file,
            // and the unknown provider key really is preserved.
            let view = store.get().unwrap();
            assert_eq!(view.stored_no_consumer, *stored_paths, "{case}: get stored");
            if *case == "far-unknown provider key" {
                assert_eq!(
                    stored(home.path())["agents"]["providers"]["claude"]["futureKnob"],
                    json!(3)
                );
            }
        }
    }

    #[test]
    fn mark_providers_live_applied_clears_restart_required() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        let result = store
            .apply_patch(&json!({"agents": {"providers": {"mine": {"extends": "codex"}}}}))
            .unwrap();
        assert!(
            result
                .restart_required
                .iter()
                .any(|p| p.starts_with("agents.providers.")),
            "{:?}",
            result.restart_required
        );
        store.mark_providers_live_applied().unwrap();
        let view = store.get().unwrap();
        assert!(
            view.restart_required.is_empty(),
            "live-reloaded providers must not stay restart-required: {:?}",
            view.restart_required
        );
        // agents:null removal also advances cleanly.
        store.apply_patch(&json!({"agents": null})).unwrap();
        store.mark_providers_live_applied().unwrap();
        assert!(store.get().unwrap().restart_required.is_empty());
    }

    #[test]
    fn sparse_patch_writes_only_requested_fields() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(
            home.path(),
            Some(r#"{"version":1,"futureSection":{"x":1},"daemon":{"listen":"127.0.0.1:7000"}}"#),
        );
        let result = store
            .apply_patch(&json!({"daemon": {"appendSystemPrompt": "be terse"}}))
            .unwrap();
        assert_eq!(result.applied, ["daemon.appendSystemPrompt"]);
        assert!(
            result.restart_required.is_empty(),
            "{:?}",
            result.restart_required
        );
        // Only the requested leaf was added: unknown sections
        // survive and no defaults (git limits, pluginsEnabled,
        // providers, …) leak into the file.
        assert_eq!(
            stored(home.path()),
            json!({
                "version": 1,
                "futureSection": {"x": 1},
                "daemon": {"listen": "127.0.0.1:7000", "appendSystemPrompt": "be terse"},
            })
        );
    }

    #[test]
    fn patch_on_missing_file_creates_only_requested_fields() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), None);
        store
            .apply_patch(&json!({"agents": {"skills": {"selection": {"mode": "all"}}}}))
            .unwrap();
        assert_eq!(
            stored(home.path()),
            json!({"agents": {"skills": {"selection": {"mode": "all"}}}})
        );
        // A pure-removal patch on a missing file writes nothing.
        let home2 = tempfile::tempdir().unwrap();
        let store2 = store_with(home2.path(), None);
        let result = store2
            .apply_patch(&json!({"daemon": {"listen": null}}))
            .unwrap();
        assert!(result.applied.is_empty());
        assert!(!home2.path().join("config.json").exists());
    }

    #[test]
    fn null_removes_and_arrays_replace_whole() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(
            home.path(),
            Some(
                r#"{"daemon":{"appendSystemPrompt":"old","cors":{"allowedOrigins":["https://a.example","https://b.example"]},"terminalProfiles":[{"id":"a"},{"id":"b"}]}}"#,
            ),
        );
        let result = store
            .apply_patch(&json!({
                "daemon": {
                    "appendSystemPrompt": null,
                    "cors": {"allowedOrigins": ["https://c.example"]},
                    "terminalProfiles": [{"id": "c"}],
                }
            }))
            .unwrap();
        assert_eq!(result.applied, ["daemon.appendSystemPrompt"]);
        assert_eq!(result.restart_required, ["daemon.cors.allowedOrigins"]);
        assert_eq!(result.stored_no_consumer, ["daemon.terminalProfiles"]);
        let file = stored(home.path());
        assert!(file["daemon"].get("appendSystemPrompt").is_none());
        assert_eq!(
            file["daemon"]["cors"]["allowedOrigins"],
            json!(["https://c.example"]),
            "whole list replaced, never merged"
        );
        assert_eq!(file["daemon"]["terminalProfiles"], json!([{"id": "c"}]));
        // Empty list is a real value, distinct from absent.
        store
            .apply_patch(&json!({"daemon": {"terminalProfiles": []}}))
            .unwrap();
        assert_eq!(stored(home.path())["daemon"]["terminalProfiles"], json!([]));
    }

    #[test]
    fn worktrees_root_blank_or_tilde_patch_rejected() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), None);
        for bad in ["", "   ", "~", "~/wt"] {
            assert!(
                store
                    .apply_patch(&json!({ "worktrees": { "root": bad } }))
                    .is_err(),
                "{bad:?}"
            );
        }
        // Relative (home-relative) and absolute roots store.
        for good in ["wt", "/abs/wt"] {
            store
                .apply_patch(&json!({ "worktrees": { "root": good } }))
                .unwrap();
            assert_eq!(stored(home.path())["worktrees"]["root"], json!(good));
        }
    }

    #[test]
    fn dead_config_is_stored_no_consumer_not_live_or_restart() {
        // Every known section with no consumer (verified: only
        // validation/persistence reads them) persists inert:
        // reported stored-no-consumer, never applied, never
        // restart-required — a restart cannot activate them.
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), None);
        let result = store
            .apply_patch(&json!({
                "log": {"level": "debug", "file": {"path": "/tmp/x.log"}},
                "daemon": {
                    "trustedProxies": ["loopback"],
                    "agentProfiles": [{"id": "a"}],
                    "terminalProfiles": [{"id": "t"}],
                    "relay": {"enabled": true, "endpoint": "relay.example"},
                },
                "app": {"baseUrl": "https://app.example"},
                "worktrees": {"servicePorts": {"range": "3000-4000"}},
                "providers": {"local": {"modelsDir": "/models"}},
                "agents": {"metadataGeneration": {"instructions": "be brief"}},
            }))
            .unwrap();
        assert!(result.applied.is_empty(), "{:?}", result.applied);
        assert!(
            result.restart_required.is_empty(),
            "{:?}",
            result.restart_required
        );
        assert_eq!(
            result.stored_no_consumer,
            [
                "agents.metadataGeneration.instructions",
                "app.baseUrl",
                "daemon.agentProfiles",
                "daemon.relay.enabled",
                "daemon.relay.endpoint",
                "daemon.terminalProfiles",
                "daemon.trustedProxies",
                "log.file.path",
                "log.level",
                "providers.local.modelsDir",
                "worktrees.servicePorts.range",
            ]
        );
        // The values really are stored, and `get` names the same
        // inert paths from the stored document.
        assert_eq!(stored(home.path())["log"]["level"], json!("debug"));
        let view = store.get().unwrap();
        assert_eq!(view.stored_no_consumer, result.stored_no_consumer);
        assert!(view.restart_required.is_empty());
    }

    #[test]
    fn live_and_restart_classification_against_launch_snapshot() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(
            home.path(),
            Some(
                r#"{"daemon":{"listen":"127.0.0.1:6767"},"agents":{"providers":{"claude":{"env":{"A":"1"}}}}}"#,
            ),
        );
        // Mixed patch: live subset applies, startup-only paths
        // are named. Provider env is launch-built (restart);
        // provider options resolve per session (live).
        let result = store
            .apply_patch(&json!({
                "daemon": {"listen": "127.0.0.1:7001", "appendSystemPrompt": "x"},
                "agents": {"providers": {"claude": {
                    "env": {"B": "2"},
                    "options": {"supportsMcpServers": false},
                }}},
            }))
            .unwrap();
        assert_eq!(
            result.applied,
            [
                "agents.providers.claude.options.supportsMcpServers",
                "daemon.appendSystemPrompt",
            ]
        );
        assert_eq!(
            result.restart_required,
            ["agents.providers.claude.env.B", "daemon.listen"]
        );
        // A later unrelated patch still reports the pending
        // restart paths from the earlier patch.
        let result = store
            .apply_patch(&json!({"agents": {"idleRuntimeCleanup": false}}))
            .unwrap();
        assert_eq!(result.applied, ["agents.idleRuntimeCleanup"]);
        assert_eq!(
            result.restart_required,
            ["agents.providers.claude.env.B", "daemon.listen"]
        );
        assert_eq!(
            store.get().unwrap().restart_required,
            result.restart_required
        );
        // Reverting to the launch value clears the pending path.
        let result = store
            .apply_patch(&json!({
                "daemon": {"listen": "127.0.0.1:6767"},
                "agents": {"providers": {"claude": {"env": {"B": null}}}},
            }))
            .unwrap();
        assert!(
            result.restart_required.is_empty(),
            "{:?}",
            result.restart_required
        );
        // Spelling an explicit default is not a change.
        let home2 = tempfile::tempdir().unwrap();
        let store2 = store_with(home2.path(), Some(r#"{"version":1}"#));
        let result = store2
            .apply_patch(&json!({"daemon": {"listen": "127.0.0.1:6767", "git": {"maxProcessesPerSecond": 64}}}))
            .unwrap();
        assert!(
            result.restart_required.is_empty(),
            "{:?}",
            result.restart_required
        );
    }

    #[test]
    fn catalog_refresh_timeout_patch_is_live_and_nullable() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        let result = store
            .apply_patch(&json!({"agents": {"catalogRefreshTimeoutMs": 180000}}))
            .unwrap();
        assert_eq!(result.applied, ["agents.catalogRefreshTimeoutMs"]);
        assert!(result.restart_required.is_empty());
        assert_eq!(
            stored(home.path())["agents"]["catalogRefreshTimeoutMs"],
            180000
        );
        // The 1h ceiling itself is accepted.
        store
            .apply_patch(&json!({"agents": {"catalogRefreshTimeoutMs": 3_600_000}}))
            .unwrap();
        assert_eq!(
            stored(home.path())["agents"]["catalogRefreshTimeoutMs"],
            3_600_000
        );
        // Null removes it, restoring env/default resolution.
        let result = store
            .apply_patch(&json!({"agents": {"catalogRefreshTimeoutMs": null}}))
            .unwrap();
        assert_eq!(result.applied, ["agents.catalogRefreshTimeoutMs"]);
        assert!(stored(home.path())["agents"]
            .get("catalogRefreshTimeoutMs")
            .is_none());
    }

    #[test]
    fn get_redacts_password_and_provider_env() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(
            home.path(),
            Some(
                r#"{"daemon":{"auth":{"password":"$2b$hash"}},"agents":{"providers":{"claude":{"label":"C","env":{"ANTHROPIC_API_KEY":"sk-secret","PLAIN":"visible-too"}}}}}"#,
            ),
        );
        let view = store.get().unwrap();
        assert_eq!(view.config["daemon"]["auth"]["password"], REDACTED);
        assert_eq!(
            view.config["agents"]["providers"]["claude"]["env"]["ANTHROPIC_API_KEY"],
            REDACTED
        );
        assert_eq!(
            view.config["agents"]["providers"]["claude"]["env"]["PLAIN"], REDACTED,
            "every env value is redacted, keys stay visible"
        );
        assert_eq!(view.config["agents"]["providers"]["claude"]["label"], "C");
        let text = view.config.to_string();
        assert!(
            !text.contains("sk-secret") && !text.contains("$2b$hash"),
            "{text}"
        );
        // Secret-named fields anywhere (provider options, MCP
        // env/headers, plugin settings, unknown sections) are
        // redacted too, not only the explicit paths.
        let home2 = tempfile::tempdir().unwrap();
        let store2 = store_with(
            home2.path(),
            Some(
                r#"{"agents":{"providers":{"custom":{"options":{"apiKey":"PLANTED-OPT","supportsMcpServers":false}}}},"daemon":{"mcp":{"servers":{"srv":{"env":{"K":"PLANTED-MCP"},"headers":{"Authorization":"Bearer PLANTED-HDR"}}}}},"plugins":{"p":{"settings":{"apiToken":"PLANTED-PLUGIN"}}},"future":{"refreshToken":"PLANTED-FUTURE"}}"#,
            ),
        );
        let view2 = store2.get().unwrap();
        let text2 = view2.config.to_string();
        assert!(!text2.contains("PLANTED"), "{text2}");
        assert_eq!(
            view2.config["agents"]["providers"]["custom"]["options"]["supportsMcpServers"],
            false
        );
        // Writing the sentinel back into a secret field refuses.
        assert!(store2
            .apply_patch(
                &json!({"agents": {"providers": {"custom": {"options": {"apiKey": REDACTED}}}}})
            )
            .is_err());
        // Named key kinds / one-time codes in an unknown
        // section redact too: `daemon.config.get` is only
        // `daemon.read`, so these must never leave in the view.
        let fake = concat!("PLA", "NTED");
        let home3 = tempfile::tempdir().unwrap();
        let store3 = store_with(
            home3.path(),
            Some(&format!(
                r#"{{"future":{{"sshKey":"{fake}-1","deployKey":"{fake}-2","licenseKey":"{fake}-3","sharedKey":"{fake}-4","hmacKey":"{fake}-5","webhookKey":"{fake}-6","totp":"{fake}-7","publicKey":"visible"}}}}"#
            )),
        );
        let view3 = store3.get().unwrap();
        assert!(!view3.config.to_string().contains(fake), "{}", view3.config);
        assert_eq!(view3.config["future"]["publicKey"], "visible");
        // Writing the sentinel back into one of these refuses.
        assert!(store3
            .apply_patch(&json!({"future": {"sshKey": REDACTED}}))
            .is_err());
        // The file still holds the real values.
        assert!(std::fs::read_to_string(home.path().join("config.json"))
            .unwrap()
            .contains("sk-secret"));
    }

    /// Sentinel path stack: the joined path in the refusal
    /// is exact at depth — through nested objects, an
    /// `env` map, and an array (no index segment, as
    /// before) — and segments pop between siblings, so a
    /// secret after a deep clean subtree names only its
    /// own path.
    #[test]
    fn redaction_sentinel_deep_path_exact() {
        let patch = json!({"future": {"a": {"b": {"c": {"env": {"TOKEN_X": REDACTED}}}}}});
        let err = validate_patch(patch.as_object().unwrap())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(
                "config patch field 'future.a.b.c.env.TOKEN_X' carries the redaction sentinel"
            ),
            "{err}"
        );
        let patch = json!({"future": {"list": [{"deep": {"apiKey": REDACTED}}]}});
        let err = validate_patch(patch.as_object().unwrap())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(
                "config patch field 'future.list.deep.apiKey' carries the redaction sentinel"
            ),
            "{err}"
        );
        let patch = json!({"future": {
            "aaa": {"bbb": {"ccc": {"note": "clean"}}},
            "apiKey": REDACTED,
        }});
        let err = validate_patch(patch.as_object().unwrap())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("config patch field 'future.apiKey' carries"),
            "{err}"
        );
        // A deep clean patch passes (stack fully unwound).
        let patch = json!({"future": {"a": {"b": {"env": {"K": "v"}, "note": "ok"}}}});
        assert!(validate_patch(patch.as_object().unwrap()).is_ok());
    }

    #[test]
    fn relay_patch_mapping_and_fail_closed_read() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        // Default true is mirrored in the view, not the file.
        let view = store.get().unwrap();
        assert_eq!(view.config["relay"]["requireProtectedSecurity"], true);
        assert_eq!(
            view.config["daemon"]["relay"]["requireProtectedSecurity"],
            true
        );
        assert_eq!(stored(home.path()), json!({"version": 1}));
        // RPC spelling maps to the stored path; live per the
        // relay contract (read at each admission).
        let result = store
            .apply_patch(&json!({"relay": {"requireProtectedSecurity": false}}))
            .unwrap();
        // No relay transport consumes the flag yet: stored, not
        // applied, and no restart changes that.
        assert!(result.applied.is_empty(), "{:?}", result.applied);
        assert_eq!(
            result.stored_no_consumer,
            ["daemon.relay.requireProtectedSecurity"]
        );
        assert!(result.restart_required.is_empty());
        assert!(result.restart_required.is_empty());
        assert_eq!(
            stored(home.path()),
            json!({"version": 1, "daemon": {"relay": {"requireProtectedSecurity": false}}})
        );
        assert_eq!(result.config["relay"]["requireProtectedSecurity"], false);
        // Removal restores the default.
        store
            .apply_patch(&json!({"relay": {"requireProtectedSecurity": null}}))
            .unwrap();
        assert_eq!(
            store.get().unwrap().config["relay"]["requireProtectedSecurity"],
            true
        );
        store
            .apply_patch(&json!({"relay": {"requireProtectedSecurity": false}}))
            .unwrap();
        store.apply_patch(&json!({"relay": null})).unwrap();
        assert_eq!(
            store.get().unwrap().config["relay"]["requireProtectedSecurity"],
            true
        );
        // Conflicting spellings and unknown relay paths refuse.
        assert!(store
            .apply_patch(&json!({
                "relay": {"requireProtectedSecurity": false},
                "daemon": {"relay": {"requireProtectedSecurity": true}},
            }))
            .is_err());
        assert!(store
            .apply_patch(&json!({"relay": {"enabled": true}}))
            .is_err());
        // Malformed stored value reads fail-closed (true).
        let home2 = tempfile::tempdir().unwrap();
        let store2 = store_with(
            home2.path(),
            Some(r#"{"daemon":{"relay":{"requireProtectedSecurity":"false"}}}"#),
        );
        assert_eq!(
            store2.get().unwrap().config["relay"]["requireProtectedSecurity"],
            true
        );
        // …but a non-boolean patch value is rejected outright.
        assert!(store2
            .apply_patch(&json!({"relay": {"requireProtectedSecurity": "false"}}))
            .is_err());
    }

    #[test]
    fn malformed_patch_leaves_file_unchanged() {
        let home = tempfile::tempdir().unwrap();
        let original = r#"{"version":1,"daemon":{"listen":"127.0.0.1:6767"}}"#;
        let store = store_with(home.path(), Some(original));
        for patch in [
            json!({"daemon": {"listen": "not-a-listen"}}),
            json!({"daemon": {"listen": 6767}}),
            json!({"daemon": {"git": {"maxProcessesPerSecond": 0}}}),
            json!({"daemon": {"git": {"maxProcessConcurrency": "8"}}}),
            json!({"daemon": {"auth": {"password": "plaintext"}}}),
            json!({"daemon": {"auth": {"password": null}}}),
            json!({"daemon": {"auth": null}}),
            json!({"daemon": null}),
            json!({"agents": {"providers": {"claude": {"env": {"A": REDACTED}}}}}),
            json!({"agents": {"skills": {"selection": {"mode": "some"}}}}),
            json!({"pluginsEnabled": "yes"}),
            json!({"agents": {"catalogRefreshTimeoutMs": 0}}),
            json!({"agents": {"catalogRefreshTimeoutMs": -5}}),
            json!({"agents": {"catalogRefreshTimeoutMs": 1.5}}),
            json!({"agents": {"catalogRefreshTimeoutMs": "180000"}}),
            json!({"agents": {"catalogRefreshTimeoutMs": 3_600_001}}),
            json!({"agents": {"catalogRefreshTimeoutMs": u64::MAX}}),
            json!({"version": 2}),
            json!({"daemon": {"terminalProfiles": {"id": "a"}}}),
            json!(["not", "an", "object"]),
        ] {
            assert!(store.apply_patch(&patch).is_err(), "{patch}");
            assert_eq!(
                std::fs::read_to_string(home.path().join("config.json")).unwrap(),
                original,
                "unchanged after {patch}"
            );
        }
    }

    #[test]
    fn malformed_stored_file_is_never_overwritten() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some("{not json"));
        assert!(store.get().is_err());
        assert!(store
            .apply_patch(&json!({"daemon": {"appendSystemPrompt": "x"}}))
            .is_err());
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.json")).unwrap(),
            "{not json"
        );
        // A known field malformed in the file blocks unrelated
        // patches but a patch fixing it lands.
        let home2 = tempfile::tempdir().unwrap();
        let store2 = store_with(
            home2.path(),
            Some(r#"{"daemon":{"git":{"maxProcessesPerSecond":"64"}}}"#),
        );
        assert!(store2
            .apply_patch(&json!({"daemon": {"appendSystemPrompt": "x"}}))
            .is_err());
        store2
            .apply_patch(&json!({"daemon": {"git": {"maxProcessesPerSecond": 32}}}))
            .unwrap();
        assert_eq!(
            stored(home2.path())["daemon"]["git"]["maxProcessesPerSecond"],
            32
        );
    }

    #[test]
    fn alias_spellings_map_to_canonical_keys() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(
            home.path(),
            Some(r#"{"daemon":{"allowedHosts":[".example.com"]},"plugins_enabled":true}"#),
        );
        store
            .apply_patch(&json!({"daemon": {"hostnames": [".other.example"]}}))
            .unwrap();
        let file = stored(home.path());
        assert_eq!(file["daemon"]["hostnames"], json!([".other.example"]));
        assert!(file["daemon"].get("allowedHosts").is_none(), "{file}");
        store
            .apply_patch(&json!({"plugins_enabled": false}))
            .unwrap();
        let file = stored(home.path());
        assert_eq!(file["pluginsEnabled"], false);
        assert!(file.get("plugins_enabled").is_none(), "{file}");
    }

    #[test]
    fn provider_tools_error_paths_echo_the_spelling_used() {
        // Drift guard: `agentsTools` is canonical and
        // `paseoTools` the legacy alias; validation errors must
        // name the key the caller actually wrote.
        for spelling in ["agentsTools", "paseoTools"] {
            let patch = json!({ spelling: { "enabled": "yes" } });
            let err = validate_provider_patch("claude", &patch).unwrap_err();
            let msg = err.to_string();
            assert!(
                msg.contains(&format!("agents.providers.claude.{spelling}.enabled")),
                "{spelling}: {msg}"
            );
            let other = if spelling == "agentsTools" {
                "paseoTools"
            } else {
                "agentsTools"
            };
            assert!(!msg.contains(other), "{spelling}: {msg}");
        }
    }
    #[test]
    fn deep_prefix_many_leaves_path_list_is_bounded() {
        // daemon.relay.* is stored-no-consumer: a deep prefix
        // over many leaves must not amplify into an unbounded
        // joined-path list.
        let mut bottom = Map::new();
        for i in 0..2000 {
            bottom.insert(format!("leaf{i}"), json!(1));
        }
        let mut value = Value::Object(bottom);
        for _ in 0..40 {
            let mut map = Map::new();
            map.insert("x".repeat(64), value);
            value = Value::Object(map);
        }
        let raw = json!({"daemon": {"relay": value}});
        let paths = stored_no_consumer_paths(&raw);
        let total: usize = paths.iter().map(String::len).sum();
        assert!(total <= MAX_JOINED_PATH_BYTES + 64, "{total}");
        assert!(
            paths.last().is_some_and(|p| p.contains("truncated")),
            "{:?}",
            paths.last()
        );
    }

    #[test]
    fn path_collector_charges_before_push_and_counts_omitted() {
        let big: ConfigPath = vec![Arc::from("x".repeat(600_000).as_str())];
        let mut collector = PathCollector::default();
        collector.push(&big);
        collector.push(&big);
        // Over budget: counted, not retained — and a later
        // small path still fits (collection continues).
        collector.push(&vec![Arc::from("a")]);
        assert_eq!(collector.paths.len(), 2);
        assert_eq!(collector.omitted, 1);
        assert_eq!(collector.total(), 3);
        assert!(collector.retained <= MAX_JOINED_PATH_BYTES);
        let joined = join_paths_bounded(collector.paths.iter(), collector.omitted);
        assert_eq!(joined.len(), 3);
        assert_eq!(joined[0], "a", "sorted order unchanged");
        assert_eq!(joined[2], "… (truncated: 1 more paths)");

        // Under budget: full list, sorted/deduped, no marker.
        let mut collector = PathCollector::default();
        collector.push(&vec![Arc::from("daemon"), Arc::from("listen")]);
        collector.push(&vec![Arc::from("daemon"), Arc::from("appendSystemPrompt")]);
        collector.push(&vec![Arc::from("daemon"), Arc::from("listen")]);
        assert_eq!(
            join_paths_bounded(collector.paths.iter(), collector.omitted),
            ["daemon.appendSystemPrompt", "daemon.listen"]
        );
    }

    /// Deep prefix over many leaves, through a real patch:
    /// every reported list stays within the charged
    /// budget with a truncation marker, the merge itself
    /// still lands every leaf, and a normal patch reports
    /// exactly as before.
    #[test]
    fn deep_wide_patch_path_lists_bounded_merge_continues() {
        fn deep_wide() -> Value {
            let mut bottom = Map::new();
            for i in 0..2000 {
                bottom.insert(format!("leaf{i}"), json!(1));
            }
            let mut value = Value::Object(bottom);
            for _ in 0..40 {
                let mut map = Map::new();
                map.insert("x".repeat(64), value);
                value = Value::Object(map);
            }
            value
        }
        fn leaf_count(mut value: &Value) -> usize {
            for _ in 0..40 {
                value = value.get("x".repeat(64).as_str()).unwrap();
            }
            value.as_object().unwrap().len()
        }
        fn assert_bounded(paths: &[String], what: &str) {
            let total: usize = paths.iter().map(String::len).sum();
            assert!(total <= MAX_JOINED_PATH_BYTES + 64, "{what}: {total}");
            assert!(
                paths.last().is_some_and(|p| p.contains("truncated")),
                "{what}: {:?}",
                paths.last()
            );
        }

        // Stored-no-consumer subtree (daemon.relay.*).
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        let result = store
            .apply_patch(&json!({"daemon": {"relay": deep_wide()}}))
            .unwrap();
        assert_bounded(&result.stored_no_consumer, "patch stored");
        assert!(
            result.restart_required.is_empty(),
            "stored leaves never charge the restart list: {:?}",
            result.restart_required.last()
        );
        // Omitted changed paths cannot be classified, so
        // the applied list carries the marker too instead
        // of reading as complete.
        assert_eq!(result.applied.len(), 1, "{:?}", result.applied);
        assert!(result.applied[0].contains("truncated"));
        assert_eq!(
            leaf_count(&stored(home.path())["daemon"]["relay"]),
            2000,
            "merge lands every leaf past the reporting budget"
        );
        assert_bounded(&store.get().unwrap().stored_no_consumer, "get stored");

        // Startup-only subtree (unknown top-level section):
        // the restart list is bounded the same way.
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        let result = store
            .apply_patch(&json!({"futureSection": deep_wide()}))
            .unwrap();
        assert_bounded(&result.restart_required, "patch restart");
        assert_eq!(leaf_count(&stored(home.path())["futureSection"]), 2000);
        assert_bounded(&store.get().unwrap().restart_required, "get restart");

        // Normal patch under budget: exact lists, no marker.
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        let result = store
            .apply_patch(&json!({
                "daemon": {"appendSystemPrompt": "hi", "futureKnob": 3},
                "agents": {"idleRuntimeCleanup": false},
            }))
            .unwrap();
        assert_eq!(
            result.applied,
            ["agents.idleRuntimeCleanup", "daemon.appendSystemPrompt"]
        );
        assert_eq!(result.stored_no_consumer, ["daemon.futureKnob"]);
        assert!(result.restart_required.is_empty());
    }

    /// In-place merge dirtiness: a patch that changes
    /// nothing (same values, absent removal, empty
    /// object) must not rewrite the file — the seeded
    /// compact formatting would not survive a rewrite.
    #[test]
    fn no_op_patch_does_not_rewrite_file() {
        let home = tempfile::tempdir().unwrap();
        let original = r#"{"version":1,"daemon":{"appendSystemPrompt":"hi"},"agents":{"idleRuntimeCleanup":false}}"#;
        let store = store_with(home.path(), Some(original));
        let result = store
            .apply_patch(&json!({
                "daemon": {"appendSystemPrompt": "hi", "listen": null},
                "agents": {"idleRuntimeCleanup": false},
                "worktrees": {},
            }))
            .unwrap();
        assert!(result.applied.is_empty(), "{:?}", result.applied);
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.json")).unwrap(),
            original,
            "no-op patch rewrote config"
        );
    }

    /// Alias retirement alone is dirty: patching the
    /// canonical key to its already-stored value still
    /// removes the legacy spelling from the file.
    #[test]
    fn alias_retirement_alone_rewrites_file() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(
            home.path(),
            Some(r#"{"daemon":{"hostnames":[".example.com"],"allowedHosts":[".example.com"]}}"#),
        );
        store
            .apply_patch(&json!({"daemon": {"hostnames": [".example.com"]}}))
            .unwrap();
        let file = stored(home.path());
        assert_eq!(file["daemon"]["hostnames"], json!([".example.com"]));
        assert!(file["daemon"].get("allowedHosts").is_none(), "{file}");

        let home = tempfile::tempdir().unwrap();
        let store = store_with(
            home.path(),
            Some(r#"{"pluginsEnabled":true,"plugins_enabled":true}"#),
        );
        store.apply_patch(&json!({"pluginsEnabled": true})).unwrap();
        let file = stored(home.path());
        assert_eq!(file["pluginsEnabled"], true);
        assert!(file.get("plugins_enabled").is_none(), "{file}");
    }

    /// Error precedence inside the flock closure, with
    /// the in-place merge already applied to the
    /// in-memory document: result cap before typed parse
    /// before claim guard, and the file byte-identical
    /// after every refusal.
    #[test]
    fn patch_error_precedence_cap_then_typed_then_guard() {
        use crate::commit_gate::{AuthorityEpochSnapshot, CommitGate};
        use std::sync::atomic::AtomicU64;

        let refused_guard = || {
            let gate = CommitGate::new();
            gate.cancel_if_pending();
            Some(CommitGuard::new(
                gate,
                AuthorityEpochSnapshot::capture(Arc::new(AtomicU64::new(0))),
            ))
        };

        // Cap + typed-invalid + refused guard: cap wins.
        let home = tempfile::tempdir().unwrap();
        let seeded = json!({
            "daemon": {
                "appendSystemPrompt": "x".repeat(MAX_CONFIG_PATCH_BYTES - 4096),
                "git": {"maxProcessesPerSecond": "64"},
            }
        })
        .to_string();
        let store = store_with(home.path(), Some(&seeded));
        let err = store
            .apply_patch_gated(
                &json!({"daemon": {"futureKnob": "y".repeat(8192)}}),
                refused_guard(),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("config patch result exceeds"),
            "{err}"
        );
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.json")).unwrap(),
            seeded
        );

        // Typed-invalid + refused guard: typed wins.
        let home = tempfile::tempdir().unwrap();
        let seeded = r#"{"daemon":{"git":{"maxProcessesPerSecond":"64"}}}"#;
        let store = store_with(home.path(), Some(seeded));
        let err = store
            .apply_patch_gated(
                &json!({"daemon": {"appendSystemPrompt": "x"}}),
                refused_guard(),
            )
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("config patch would leave config.json invalid"),
            "{err}"
        );
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.json")).unwrap(),
            seeded
        );

        // Valid patch + refused guard: guard wins, no write.
        let home = tempfile::tempdir().unwrap();
        let seeded = r#"{"version":1}"#;
        let store = store_with(home.path(), Some(seeded));
        let err = store
            .apply_patch_gated(
                &json!({"daemon": {"appendSystemPrompt": "x"}}),
                refused_guard(),
            )
            .unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied", "{err}");
        assert_eq!(
            std::fs::read_to_string(home.path().join("config.json")).unwrap(),
            seeded
        );
    }

    #[test]
    fn config_echoes_bound_segments_paths_listen_and_relay() {
        let home = tempfile::tempdir().unwrap();
        let store = store_with(home.path(), Some(r#"{"version":1}"#));
        let long = "x".repeat(4096);

        // Below the cap every echo is byte-identical to the
        // unbounded rendering.
        let err = store
            .apply_patch(&json!({"daemon": {"listen": "not-a-listen"}}))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid agent config: config patch field 'daemon.listen' must be host:port, got \"not-a-listen\""
        );
        let err = store
            .apply_patch(&json!({"relay": {"enabled": true}}))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid agent config: relay.enabled is not a config-RPC path; use daemon.relay.enabled"
        );
        let err = store
            .apply_patch(&json!({"agents": {"providers": {"claude": {"enabled": "yes"}}}}))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid agent config: config patch field 'agents.providers.claude.enabled' must be a boolean or null"
        );

        // Provider id segment in a validation path.
        let err = store
            .apply_patch(&json!({"agents": {"providers": {long.clone(): {"enabled": "yes"}}}}))
            .unwrap_err()
            .to_string();
        assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
        assert!(err.contains(".enabled' must be a boolean or null"), "{err}");
        assert!(err.len() < 512, "{} bytes: {err}", err.len());

        // Plugin id + env name segments.
        let err = store
            .apply_patch(&json!({"plugins": {long.clone(): {"enabled": "yes"}}}))
            .unwrap_err()
            .to_string();
        assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
        assert!(err.len() < 512, "{} bytes: {err}", err.len());
        let err = store
            .apply_patch(&json!({"agents": {"providers": {"claude": {"env": {long.clone(): 1}}}}}))
            .unwrap_err()
            .to_string();
        assert!(err.contains(".env."), "{err}");
        assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
        assert!(err.len() < 512, "{} bytes: {err}", err.len());

        // Listen value echo.
        let err = store
            .apply_patch(&json!({"daemon": {"listen": long.clone()}}))
            .unwrap_err()
            .to_string();
        assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
        assert!(err.len() < 512, "{} bytes: {err}", err.len());

        // Relay key echo (named twice, bounded both times).
        let err = store
            .apply_patch(&json!({"relay": {long.clone(): true}}))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err.matches("[truncated, 4096 bytes total]").count(),
            2,
            "{err}"
        );
        assert!(err.len() < 512, "{} bytes: {err}", err.len());

        // Redaction-sentinel path: a long segment and a deep
        // stack both bound, leaf segment stays visible.
        let err = store
            .apply_patch(&json!({long.clone(): {"apiKey": REDACTED}}))
            .unwrap_err()
            .to_string();
        assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
        assert!(err.contains(".apiKey' carries"), "{err}");
        assert!(err.len() < 512, "{} bytes: {err}", err.len());
        let mut deep = json!({"apiKey": REDACTED});
        for i in (0..40).rev() {
            deep = json!({format!("level{i}"): deep});
        }
        let err = store.apply_patch(&deep).unwrap_err().to_string();
        assert!(err.contains("more segments"), "{err}");
        assert!(err.contains(".apiKey' carries"), "{err}");
        assert!(err.len() < 512, "{} bytes: {err}", err.len());

        // Reported path lists bound each segment; a normal
        // path reports exactly as before.
        let result = store
            .apply_patch(&json!({long.clone(): 1, "daemon": {"appendSystemPrompt": "hi"}}))
            .unwrap();
        assert!(
            result
                .restart_required
                .iter()
                .any(|path| path.contains("[truncated, 4096 bytes total]")),
            "{:?}",
            result.restart_required
        );
        assert!(
            result.restart_required.iter().all(|path| path.len() < 256),
            "{:?}",
            result.restart_required
        );
        assert_eq!(result.applied, ["daemon.appendSystemPrompt"]);
    }

    #[test]
    fn prune_empty_objects_in_place() {
        let mut value = json!({"a": {"b": {}}, "c": 1, "d": [{"e": {}}], "f": {}});
        prune_empty_objects(&mut value);
        assert_eq!(value, json!({"c": 1, "d": [{"e": {}}]}));
    }
}
