//! Daemon authentication and authorization (issue #8).
//!
//! Model (see `docs/permissions.md`, `SECURITY.md`): a *principal* is the
//! durable identity the daemon authorizes, with explicit semantic
//! permissions. A *credential* proves a device/service represents a
//! principal. A *pairing invitation* is an expiring, single-use exchange
//! that creates a principal + credential with issuer-selected permissions.
//! Sessions may attenuate (`hello.sessionPermissions`), never widen.
//! Missing authority denies.
//!
//! Admission paths, in the TS hello shape:
//! `{kind:"password",password}` | `{kind:"localCredential",token}` |
//! `{kind:"credential",token:"cred_<id>.<secret>"}`. Pairing is *not* a
//! hello kind (an unknown union variant would break old-daemon hello
//! parsing); a pre-auth connection redeems via
//! `daemon.auth.pairing.redeem.request`, then hellos with the credential.
//!
//! Secrets at rest: only hashes. Credential/invitation secrets are stored
//! as SHA-256 digests and compared in constant time after lookup by id.
//! The optional shared password is bcrypt (cost 12, max 72 UTF-8 bytes),
//! matching the TS daemon. The local credential is a random 32-byte
//! base64url token written to `$HOME/local-credential` (mode `0600`) on
//! every run and removed on shutdown; a same-user process can read it, so
//! it protects against network clients and other OS users only.
//!
//! The persistent store (`$HOME/daemon-auth.json`, mode `0600`, atomic
//! rename) is reloaded from disk on every operation so CLI
//! pair/revoke/principals work while the daemon runs. Mutations hold
//! an exclusive flock on the sibling `daemon-auth.json.lock` across
//! reload → mutate → rename (`agents_fs::file_lock::update_json_atomic`),
//! so concurrent daemon/CLI writers cannot lose each other's
//! principals, credentials, or invitations. It never contains
//! a plaintext token, code, or password.
//!
//! One exception: the password-configured/epoch facts are cached
//! (see `AuthManager::password_epoch`), because they are read inline
//! on async workers — under session locks, in `server.info`, hello
//! rejection, and admission — where a store reload queued behind a
//! mutation waiting on the flock (up to 10s) would pin the worker.
//! The cache is keyed by stat fingerprints of the store and
//! `config.json`; an external CLI password set/clear is reflected
//! on the first call after its rename changes a fingerprint, and
//! only the changed file is re-parsed, without the store lock or
//! flock. Internal mutations update the cache before returning.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::io::Read;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// ---------------------------------------------------------------------------
// Permissions (kernel is the source of truth for the permission list)
// ---------------------------------------------------------------------------

pub const PERM_DAEMON_READ: &str = "daemon.read";
pub const PERM_DAEMON_MANAGE: &str = "daemon.manage";
pub const PERM_TUNNEL_MANAGE: &str = "tunnel.manage";
pub const PERM_ACCESS_MANAGE: &str = "access.manage";
pub const PERM_WORKSPACE_READ: &str = "workspace.read";
pub const PERM_WORKSPACE_WRITE: &str = "workspace.write";
pub const PERM_WORKSPACE_MANAGE: &str = "workspace.manage";
pub const PERM_AUTOMATION_MANAGE: &str = "automation.manage";
pub const PERM_HUB_EXECUTE: &str = "hub.execute";

/// All daemon permissions (owner grant set).
pub fn owner_permissions() -> Vec<String> {
    agents_host::session_authorization::daemon_permissions()
}

/// UI presets expanded into explicit permissions; never persisted as roles.
pub fn expand_preset(name: &str) -> Option<Vec<String>> {
    let perms: &[&str] = match name {
        "owner" => return Some(owner_permissions()),
        "operator" => &[
            PERM_DAEMON_READ,
            PERM_WORKSPACE_READ,
            PERM_WORKSPACE_WRITE,
            PERM_WORKSPACE_MANAGE,
            PERM_AUTOMATION_MANAGE,
        ],
        "viewer" => &[PERM_DAEMON_READ, PERM_WORKSPACE_READ],
        _ => return None,
    };
    Some(perms.iter().map(|s| s.to_string()).collect())
}

/// Validate permission strings. Invalid strings are an error, never
/// silently dropped.
pub fn validate_permissions(perms: &[String]) -> Result<Vec<String>, AuthError> {
    let values: Vec<serde_json::Value> = perms
        .iter()
        .map(|p| serde_json::Value::String(p.clone()))
        .collect();
    agents_host::session_authorization::parse_daemon_permissions(&values)
        .map_err(|_| AuthError::InvalidPermission)
}

/// Default grant for a pairing invitation whose issuer did not select
/// permissions over RPC: the viewer preset. (The local CLI defaults to
/// owner instead: filesystem access to the daemon home is already
/// owner-equivalent trust.)
pub fn default_pairing_permissions() -> Vec<String> {
    expand_preset("viewer").expect("viewer preset exists")
}

pub const DEFAULT_INVITATION_TTL_SECS: i64 = 600;
pub const MAX_INVITATION_TTL_SECS: i64 = 3600;
pub const BCRYPT_COST: u32 = 12;
/// Highest bcrypt cost accepted for verification of a stored or
/// legacy hash. Minting uses [`BCRYPT_COST`]; the headroom lets a
/// hash minted at a somewhat higher cost by another build keep
/// verifying. The cost is read from the hash itself, so without
/// this cap a planted `$2b$31$…` in the store or legacy
/// config.json would make every password attempt burn
/// 2^31 rounds — an unbounded CPU DoS behind the attempt
/// limiter's concurrency bound. Over-cap hashes fail closed
/// (never verified, never migrated) instead of being honoured.
pub const MAX_BCRYPT_VERIFY_COST: u32 = 14;
pub const MAX_PASSWORD_BYTES: usize = 72;

/// Parse a bcrypt hash's cost, validating the full shape:
/// `$2a$`/`$2b$`/`$2y$`, a two-digit cost, then 53 chars of
/// bcrypt base64 (`./0-9A-Za-z`: 22-char salt + 31-char hash),
/// 60 chars total. `None` for anything else. The cost range
/// itself is the caller's policy (see [`is_bcrypt_hash`]).
fn parse_bcrypt_cost(value: &str) -> Option<u32> {
    let bytes = value.as_bytes();
    if bytes.len() != 60
        || bytes[0] != b'$'
        || bytes[1] != b'2'
        || !matches!(bytes[2], b'a' | b'b' | b'y')
        || bytes[3] != b'$'
        || bytes[6] != b'$'
        || !bytes[7..]
            .iter()
            .all(|b| matches!(b, b'.' | b'/' | b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z'))
    {
        return None;
    }
    let digits = value.get(4..6)?;
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Whether `value` is a bcrypt hash this build will verify:
/// well-formed (see [`parse_bcrypt_cost`]) with a cost in
/// `4..=MAX_BCRYPT_VERIFY_COST` (4 is bcrypt's minimum).
/// Stored and legacy hashes are both gated on this before
/// `bcrypt::verify` ever sees them.
fn is_bcrypt_hash(value: &str) -> bool {
    parse_bcrypt_cost(value).is_some_and(|cost| (4..=MAX_BCRYPT_VERIFY_COST).contains(&cost))
}
/// Pairing/principal label cap, enforced before anything is
/// persisted (labels are echoed in principal views forever).
pub const MAX_LABEL_BYTES: usize = 256;
/// Live (unused, unexpired) invitations cap: pairing creation is
/// an `access.manage` operation, but the store must stay bounded
/// even under a buggy or hostile issuer loop.
pub const MAX_LIVE_INVITATIONS: usize = 256;
/// Stored principal/credential caps (revoked rows included: they
/// are retained for audit/revalidation). Pairing creation is
/// access.manage-gated and live invitations are capped, but
/// redeeming in a loop otherwise grows the store — and every
/// store reload, live-ids poll, and principal listing — without
/// bound. Redeem refuses past the cap instead of minting.
pub const MAX_PRINCIPALS: usize = 1024;
pub const MAX_CREDENTIALS: usize = 4096;
/// Stored invitation cap on load (live + retained used/expired):
/// creation caps live invitations and pruning bounds retention,
/// but a hand-edited/hostile store must not make every load,
/// listing, and redeem scan an unbounded list.
pub const MAX_STORED_INVITATIONS: usize = 4096;
/// Permission entries per principal/invitation on load. Unknown
/// permission names are NOT rejected on load (forward compat: a
/// newer daemon's grant must survive an older reader); only the
/// list length is bounded.
pub const MAX_PERMISSIONS_PER_GRANT: usize = 64;
/// Used/expired invitations are kept this long so a repeat redeem
/// still answers `invitation_used`/`invitation_expired` instead
/// of `invalid_credential`, then pruned on the next creation.
pub const INVITATION_RETENTION_SECS: i64 = 24 * 3600;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub enum AuthError {
    InvalidCredential,
    InvitationExpired,
    InvitationUsed,
    InvalidPermission,
    /// An explicitly empty grant. Rejected by decision (see
    /// `create_invitation_typed`): omission selects the default.
    EmptyPermissions,
    InvalidExternalSubject,
    InvalidLabel,
    TooManyInvitations,
    TooManyPrincipals,
    /// Requested grants exceed the issuer's own authority; carries
    /// the permissions the issuer does not hold, so the error can
    /// name them instead of leaving the caller to diff the sets.
    PermissionDenied(Vec<String>),
    ManagedByEnv,
    InvalidPassword,
    /// The stored password changed between proof and write
    /// (rotation race): the caller's proof is stale.
    PasswordChanged,
    /// The issuing session's authority ended (evicted,
    /// attenuated, or its principal/credential revoked)
    /// between the RPC gate and the store commit: the
    /// mutation was refused under the store flock and
    /// nothing was written.
    AuthorityChanged,
    NotFound,
    Io(std::io::Error),
}

impl AuthError {
    pub fn code(&self) -> &'static str {
        match self {
            AuthError::InvalidCredential => "invalid_credential",
            AuthError::InvitationExpired => "invitation_expired",
            AuthError::InvitationUsed => "invitation_used",
            AuthError::InvalidPermission => "invalid_permission",
            AuthError::EmptyPermissions => "invalid_permission",
            AuthError::InvalidExternalSubject => "invalid_external_subject",
            AuthError::InvalidLabel => "invalid_label",
            AuthError::TooManyInvitations => "too_many_invitations",
            AuthError::TooManyPrincipals => "too_many_principals",
            AuthError::PermissionDenied(_) => "permission_denied",
            AuthError::ManagedByEnv => "managed_by_env",
            AuthError::InvalidPassword => "invalid_password",
            AuthError::PasswordChanged => "password_changed",
            AuthError::AuthorityChanged => "permission_denied",
            AuthError::NotFound => "not_found",
            AuthError::Io(_) => "auth_store_error",
        }
    }
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let msg = match self {
            AuthError::InvalidCredential => "invalid credential",
            AuthError::InvitationExpired => "pairing invitation expired",
            AuthError::InvitationUsed => "pairing invitation already used",
            AuthError::InvalidPermission => "invalid daemon permission",
            AuthError::EmptyPermissions => {
                "permissions must not be empty; omit the grant to use the default, \
                 or name at least one permission"
            }
            AuthError::InvalidExternalSubject => {
                "externalSubject must be 1-256 bytes with no control characters"
            }
            AuthError::InvalidLabel => "label must be at most 256 bytes with no control characters",
            AuthError::TooManyInvitations => "too many live pairing invitations",
            AuthError::TooManyPrincipals => {
                "too many stored principals/credentials; revoke is not                  deletion, so this store needs operator cleanup"
            }
            AuthError::PermissionDenied(missing) => {
                return write!(
                    f,
                    "cannot grant permissions the issuer does not hold: {} \
                     (the requested grant must be a subset of the issuer's permissions)",
                    missing.join(", ")
                );
            }
            AuthError::ManagedByEnv => "password is managed by environment",
            AuthError::InvalidPassword => "password must be non-empty and at most 72 UTF-8 bytes",
            AuthError::PasswordChanged => {
                "daemon password changed while this request was in flight; retry"
            }
            AuthError::AuthorityChanged => {
                "session authority changed before the mutation committed"
            }
            AuthError::NotFound => "not found",
            AuthError::Io(e) => return write!(f, "auth store error: {e}"),
        };
        f.write_str(msg)
    }
}

impl std::error::Error for AuthError {}

impl From<std::io::Error> for AuthError {
    fn from(e: std::io::Error) -> Self {
        AuthError::Io(e)
    }
}

pub type AuthResult<T> = Result<T, AuthError>;

/// The commit gate + authority-epoch snapshot live in
/// `agents-core` (`commit_gate`) so core mutations that queue
/// on a flock (schedules) claim the same gate the daemon
/// handler cancels on abort; re-exported here for the auth
/// call sites that grew up around them.
pub use agents_core::{AuthorityEpochSnapshot, CommitGate};

/// Authority snapshot captured when an auth-mutation RPC
/// passes its gate, rechecked at commit time inside
/// `with_store` — under the store flock, against the
/// freshly reloaded store, immediately before the mutation
/// runs. The gate-to-commit window includes the flock wait
/// (up to 10s behind an external writer) on a blocking
/// thread that abort cannot recall, so a revocation landing
/// in that window must refuse the commit, not just future
/// RPCs. Two signals, either one refuses:
///
/// - the session epoch moved: eviction, attenuation, or
///   re-admission bumps the shared counter the RPC layer
///   captured here (covers owner sessions, which have no
///   principal/credential row to revalidate);
/// - the store no longer shows the issuing principal live
///   with every required grant, or the issuing credential
///   live on it (covers an external CLI revoke whose
///   session eviction has not landed yet).
#[derive(Debug, Clone)]
pub struct CommitAuthority {
    principal_id: Option<String>,
    credential_id: Option<String>,
    required_permissions: Vec<String>,
    epoch: AuthorityEpochSnapshot,
}

impl CommitAuthority {
    pub fn new(
        principal_id: Option<String>,
        credential_id: Option<String>,
        required_permissions: Vec<String>,
        epoch: AuthorityEpochSnapshot,
    ) -> Self {
        Self {
            principal_id,
            credential_id,
            required_permissions,
            epoch,
        }
    }

    #[cfg(test)]
    pub(crate) fn epoch_is_current(&self) -> bool {
        self.epoch.is_current()
    }

    fn check(&self, store: &AuthStore) -> AuthResult<()> {
        if !self.epoch.is_current() {
            return Err(AuthError::AuthorityChanged);
        }
        if let Some(principal_id) = &self.principal_id {
            let principal = store
                .principals
                .iter()
                .find(|p| &p.id == principal_id && p.revoked_at.is_none())
                .ok_or(AuthError::AuthorityChanged)?;
            if !self
                .required_permissions
                .iter()
                .all(|perm| principal.permissions.contains(perm))
            {
                return Err(AuthError::AuthorityChanged);
            }
        }
        if let Some(credential_id) = &self.credential_id {
            let live = store.credentials.iter().any(|c| {
                &c.id == credential_id
                    && c.revoked_at.is_none()
                    && self
                        .principal_id
                        .as_ref()
                        .is_none_or(|principal_id| &c.principal_id == principal_id)
            });
            if !live {
                return Err(AuthError::AuthorityChanged);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Crypto helpers
// ---------------------------------------------------------------------------

/// Constant-time byte equality. Length mismatch still walks the longer
/// input so timing does not reveal the expected length class.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff: u8 = (a.len() != b.len()) as u8;
    let n = a.len().max(b.len());
    for i in 0..n {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= x ^ y;
    }
    diff == 0
}

fn random_bytes(n: usize) -> std::io::Result<Vec<u8>> {
    let mut buf = vec![0u8; n];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut buf)?;
    Ok(buf)
}

/// base64url without padding (RFC 4648 §5), as used by the TS daemon.
pub fn base64url_encode(data: &[u8]) -> String {
    agents_text::base64_codec::base64url_encode(data)
}

/// Random 32-byte base64url token (local credential shape).
pub fn generate_token() -> std::io::Result<String> {
    Ok(base64url_encode(&random_bytes(32)?))
}

fn generate_id(prefix: &str) -> std::io::Result<String> {
    Ok(format!("{prefix}_{}", base64url_encode(&random_bytes(9)?)))
}

/// Generate an id that does not collide with an existing one,
/// regenerating on collision (bounded). Ids are lookup keys:
/// minting a duplicate would make authentication/revocation
/// hit whichever row the lookup finds first.
fn generate_unique_id(prefix: &str, exists: impl Fn(&str) -> bool) -> std::io::Result<String> {
    generate_unique_id_with(|| generate_id(prefix), exists)
}

fn generate_unique_id_with(
    mut generate: impl FnMut() -> std::io::Result<String>,
    exists: impl Fn(&str) -> bool,
) -> std::io::Result<String> {
    for _ in 0..100 {
        let id = generate()?;
        if !exists(&id) {
            return Ok(id);
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "could not generate a unique auth id after 100 attempts",
    ))
}

/// SHA-256 of a secret, base64url — the only form stored at rest.
fn hash_secret(secret: &str) -> String {
    let digest = Sha256::digest(secret.as_bytes());
    base64url_encode(&digest)
}

fn secret_matches(secret: &str, stored_hash: &str) -> bool {
    constant_time_eq(hash_secret(secret).as_bytes(), stored_hash.as_bytes())
}

/// Split `<id>.<secret>` tokens. The id is a lookup key, not a secret.
fn split_token(token: &str) -> Option<(&str, &str)> {
    let (id, secret) = token.split_once('.')?;
    if id.is_empty() || secret.is_empty() {
        return None;
    }
    Some((id, secret))
}

pub fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Write `contents` to `path` atomically with mode `0600` (unix),
/// via the kernel-fs private atomic write (temp created owner-only,
/// synced, renamed over the target).
fn write_file_0600_atomic(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    agents_fs::atomic_file::write_file_atomic_private(path, contents)
}

// ---------------------------------------------------------------------------
// Persistent store
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuthStore {
    #[serde(default = "default_store_version")]
    version: u32,
    #[serde(default)]
    principals: Vec<Principal>,
    #[serde(default)]
    credentials: Vec<Credential>,
    #[serde(default)]
    invitations: Vec<Invitation>,
    /// bcrypt hash; `None` when no password is persisted (env-managed
    /// passwords are never written here).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    password_hash: Option<String>,
    /// Tombstone: a legacy `daemon.auth.password` in
    /// config.json was migrated (or a password was set/cleared
    /// through the auth store), so a legacy hash that later
    /// reappears in config.json — restored backup, racing
    /// writer, hand edit — must never resurrect as a live
    /// password. Set a password via `daemon.auth.password.set`
    /// instead.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    legacy_password_retired: bool,
    /// Unknown fields/records sections preserved across save:
    /// a newer build's auth state must survive this build.
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

/// Downgrade guard: a store written by a newer build
/// (version > 1) must fail closed, never be parsed by this
/// build and saved back stripped of what it does not model.
fn check_store_version(store: &AuthStore, path: &Path) -> AuthResult<()> {
    if store.version > 1 {
        return Err(AuthError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "{} has auth store version {} newer than supported (1); refusing to read or overwrite it",
                path.display(),
                store.version
            ),
        )));
    }
    Ok(())
}

fn default_store_version() -> u32 {
    1
}

/// Duplicate principal/credential/invitation ids fail closed:
/// lookups find the first matching row, so a duplicated id
/// (hand-edited or torn store) could authenticate or revoke
/// the wrong principal. Refuse to read or overwrite such a
/// store instead of guessing which row is real.
fn check_store_unique_ids(store: &AuthStore, path: &Path) -> AuthResult<()> {
    fn check<'a>(kind: &str, ids: impl Iterator<Item = &'a str>, path: &Path) -> AuthResult<()> {
        let mut seen = HashSet::new();
        for id in ids {
            if !seen.insert(id) {
                return Err(AuthError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "{} contains duplicate {kind} id '{id}'; refusing to read or overwrite it",
                        path.display()
                    ),
                )));
            }
        }
        Ok(())
    }
    check(
        "principal",
        store.principals.iter().map(|p| p.id.as_str()),
        path,
    )?;
    check(
        "credential",
        store.credentials.iter().map(|c| c.id.as_str()),
        path,
    )?;
    check(
        "invitation",
        store.invitations.iter().map(|i| i.id.as_str()),
        path,
    )
}

/// Load-time caps: a store past the minting caps (hand-edited,
/// torn, or hostile) fails closed instead of making every auth
/// operation scan/echo unbounded rows. Counts and grant-list
/// lengths only — unknown permission names pass (see
/// [`MAX_PERMISSIONS_PER_GRANT`]).
/// Per-field caps for stored rows: ids/hashes/labels/subjects/
/// permission names are short minted values; a hand-edited or
/// hostile store with megabyte fields would otherwise be echoed
/// in principal views and scanned on every auth operation.
/// `extra` (forward-compat fields) is bounded by entry count
/// and estimated serialized size per row and at the top level;
/// the top-level `password_hash` is capped like other hashes
/// (it is echoed in the password epoch).
const MAX_STORE_ID_BYTES: usize = 256;
const MAX_STORE_HASH_BYTES: usize = 256;
const MAX_STORE_PERMISSION_BYTES: usize = 128;
const MAX_STORE_EXTRA_ENTRIES: usize = 32;
const MAX_STORE_EXTRA_BYTES: usize = 4096;
// External subjects load-cap at the extra bound, not the
// 256-byte issuance cap: redeem revalidation drops an
// oversized planted subject instead of failing the store.

fn extra_over_cap(extra: &serde_json::Map<String, serde_json::Value>) -> bool {
    fn estimate(value: &serde_json::Value, budget: &mut usize, depth: usize) -> bool {
        if depth > 8 {
            return true;
        }
        let cost = match value {
            serde_json::Value::Null | serde_json::Value::Bool(_) => 5,
            serde_json::Value::Number(_) => 24,
            serde_json::Value::String(s) => s.len() + 2,
            serde_json::Value::Array(items) => {
                // Brackets charge 2 even when empty:
                // empty containers
                // charged 0, so thousands of `[]`/`{}` passed
                // the extra cap while serializing far past it.
                *budget = budget.saturating_sub(2);
                return *budget == 0 || items.iter().any(|v| estimate(v, budget, depth + 1));
            }
            serde_json::Value::Object(map) => {
                *budget = budget.saturating_sub(2);
                return *budget == 0
                    || map.iter().any(|(k, v)| {
                        *budget = budget.saturating_sub(k.len() + 3);
                        *budget == 0 || estimate(v, budget, depth + 1)
                    });
            }
        };
        *budget = budget.saturating_sub(cost);
        *budget == 0
    }
    if extra.len() > MAX_STORE_EXTRA_ENTRIES {
        return true;
    }
    let mut budget = MAX_STORE_EXTRA_BYTES;
    extra.iter().any(|(k, v)| {
        budget = budget.saturating_sub(k.len() + 3);
        budget == 0 || estimate(v, &mut budget, 0)
    })
}

fn field_over(value: &str, cap: usize) -> bool {
    value.len() > cap
}

fn opt_field_over(value: &Option<String>, cap: usize) -> bool {
    value.as_deref().is_some_and(|v| v.len() > cap)
}

fn check_store_caps(store: &AuthStore, path: &Path) -> AuthResult<()> {
    let over = opt_field_over(&store.password_hash, MAX_STORE_HASH_BYTES)
        || extra_over_cap(&store.extra)
        || store.principals.len() > MAX_PRINCIPALS
        || store.credentials.len() > MAX_CREDENTIALS
        || store.invitations.len() > MAX_STORED_INVITATIONS
        || store.principals.iter().any(|p| {
            p.permissions.len() > MAX_PERMISSIONS_PER_GRANT
                || field_over(&p.id, MAX_STORE_ID_BYTES)
                || opt_field_over(&p.label, MAX_LABEL_BYTES)
                || opt_field_over(&p.external_subject, MAX_STORE_EXTRA_BYTES)
                || p.permissions
                    .iter()
                    .any(|perm| field_over(perm, MAX_STORE_PERMISSION_BYTES))
                || extra_over_cap(&p.extra)
        })
        || store.credentials.iter().any(|c| {
            field_over(&c.id, MAX_STORE_ID_BYTES)
                || field_over(&c.principal_id, MAX_STORE_ID_BYTES)
                || field_over(&c.token_hash, MAX_STORE_HASH_BYTES)
                || opt_field_over(&c.label, MAX_LABEL_BYTES)
                || extra_over_cap(&c.extra)
        })
        || store.invitations.iter().any(|i| {
            i.permissions.len() > MAX_PERMISSIONS_PER_GRANT
                || field_over(&i.id, MAX_STORE_ID_BYTES)
                || field_over(&i.code_hash, MAX_STORE_HASH_BYTES)
                || opt_field_over(&i.label, MAX_LABEL_BYTES)
                || opt_field_over(&i.external_subject, MAX_STORE_EXTRA_BYTES)
                || opt_field_over(&i.used_by_principal_id, MAX_STORE_ID_BYTES)
                || opt_field_over(&i.issuer_principal_id, MAX_STORE_ID_BYTES)
                || i.issuer_binding.as_ref().is_some_and(|b| {
                    field_over(&b.kind, 64)
                        || opt_field_over(&b.password_epoch_digest, MAX_STORE_HASH_BYTES)
                        || opt_field_over(&b.local_credential_hash, MAX_STORE_HASH_BYTES)
                        || opt_field_over(&b.issuer_credential_id, MAX_STORE_ID_BYTES)
                        || extra_over_cap(&b.extra)
                })
                || i.permissions
                    .iter()
                    .any(|perm| field_over(perm, MAX_STORE_PERMISSION_BYTES))
                || extra_over_cap(&i.extra)
        });
    if over {
        return Err(AuthError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "{} exceeds auth store caps (principals {}, credentials {}, \
                 invitations {}); refusing to read or overwrite it",
                path.display(),
                store.principals.len(),
                store.credentials.len(),
                store.invitations.len()
            ),
        )));
    }
    Ok(())
}

/// Whether a principal is a person's device or a service acting for
/// external subjects (docs/permissions.md: a credential proves a
/// device *or service* represents the principal; the Hub is the
/// service case). Stores written before kinds existed load as
/// `device`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PrincipalKind {
    #[default]
    Device,
    Service,
}

impl PrincipalKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            PrincipalKind::Device => "device",
            PrincipalKind::Service => "service",
        }
    }

    pub fn parse(value: &str) -> Option<PrincipalKind> {
        match value {
            "device" => Some(PrincipalKind::Device),
            "service" => Some(PrincipalKind::Service),
            _ => None,
        }
    }
}

/// External subjects are opaque identifiers owned by the issuing
/// service (a Hub user/role id). The daemon never interprets,
/// deduplicates, or looks principals up by subject; it only bounds
/// what gets persisted and echoed in principal views.
pub const MAX_EXTERNAL_SUBJECT_BYTES: usize = 256;

pub fn validate_external_subject(subject: &str) -> AuthResult<String> {
    if subject.is_empty()
        || subject.len() > MAX_EXTERNAL_SUBJECT_BYTES
        || subject.chars().any(|c| c.is_control())
    {
        return Err(AuthError::InvalidExternalSubject);
    }
    Ok(subject.to_string())
}

/// Bound a label before it is persisted: at most
/// [`MAX_LABEL_BYTES`], no control characters; blank means none.
pub fn validate_label(label: Option<String>) -> AuthResult<Option<String>> {
    match label {
        None => Ok(None),
        Some(label) if label.trim().is_empty() => Ok(None),
        Some(label) if label.len() > MAX_LABEL_BYTES || label.chars().any(|c| c.is_control()) => {
            Err(AuthError::InvalidLabel)
        }
        Some(label) => Ok(Some(label)),
    }
}

/// Drop invitations whose used/expired moment is past the
/// retention window. Live invitations are never pruned.
fn prune_invitations(store: &mut AuthStore, now: i64) {
    store.invitations.retain(|invitation| {
        let dead_since = match invitation.used_at {
            Some(used_at) => Some(used_at),
            None if now >= invitation.expires_at => Some(invitation.expires_at),
            None => None,
        };
        dead_since.is_none_or(|since| now - since < INVITATION_RETENTION_SECS)
    });
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Principal {
    id: String,
    #[serde(default)]
    kind: PrincipalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external_subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    permissions: Vec<String>,
    created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revoked_at: Option<i64>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Credential {
    id: String,
    principal_id: String,
    /// SHA-256 (base64url) of the secret half of the token. Never the token.
    token_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revoked_at: Option<i64>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

/// Authority an RPC-minted invitation is bound to, captured
/// from the issuing session at mint and rechecked at redeem.
/// Owner sessions have no principal row, so `issuer_principal_id`
/// alone left their invitations unbound: a password rotation, a
/// daemon restart (fresh local credential), or enabling auth
/// after an unsafe no-auth run did not stop a code minted under
/// the old authority from redeeming into a fresh principal.
/// Exactly one shape per kind, enforced at mint and redeem
/// (a malformed or unknown-kind row fails redeem closed, it
/// does not brick the store):
///
/// - `password`: `password_epoch_digest` of the epoch the
///   issuing session proved; rotation/clear moves the epoch.
/// - `localCredential`: SHA-256 of the local-credential token
///   the issuing session proved; a restart writes a fresh one.
/// - `none`: marker for the unsafe auth-disabled mode; redeem
///   refuses once the daemon requires auth.
/// - `credential`: `issuer_credential_id` of the issuing
///   credential (with `issuer_principal_id`); revoking that
///   credential expires the invitation and redeem rechecks it.
///
/// `None` on the invitation itself is the local CLI
/// (filesystem trust) or a legacy row written before binding
/// existed; both are grandfathered to the ≤1h expiry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuerBinding {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_epoch_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_credential_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer_credential_id: Option<String>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

impl IssuerBinding {
    pub fn password(password_epoch_digest: Option<String>) -> Self {
        Self {
            kind: "password".to_string(),
            password_epoch_digest,
            local_credential_hash: None,
            issuer_credential_id: None,
            extra: Default::default(),
        }
    }

    pub fn local_credential(local_credential_hash: String) -> Self {
        Self {
            kind: "localCredential".to_string(),
            password_epoch_digest: None,
            local_credential_hash: Some(local_credential_hash),
            issuer_credential_id: None,
            extra: Default::default(),
        }
    }

    pub fn none() -> Self {
        Self {
            kind: "none".to_string(),
            password_epoch_digest: None,
            local_credential_hash: None,
            issuer_credential_id: None,
            extra: Default::default(),
        }
    }

    pub fn credential(issuer_credential_id: String) -> Self {
        Self {
            kind: "credential".to_string(),
            password_epoch_digest: None,
            local_credential_hash: None,
            issuer_credential_id: Some(issuer_credential_id),
            extra: Default::default(),
        }
    }

    /// The one-shape-per-kind invariant. A password binding
    /// without a digest must never match a cleared password's
    /// `None` epoch, and likewise for the other kinds.
    fn is_well_formed(&self) -> bool {
        match self.kind.as_str() {
            "password" => {
                self.password_epoch_digest.is_some()
                    && self.local_credential_hash.is_none()
                    && self.issuer_credential_id.is_none()
            }
            "localCredential" => {
                self.password_epoch_digest.is_none()
                    && self.local_credential_hash.is_some()
                    && self.issuer_credential_id.is_none()
            }
            "none" => {
                self.password_epoch_digest.is_none()
                    && self.local_credential_hash.is_none()
                    && self.issuer_credential_id.is_none()
            }
            "credential" => {
                self.password_epoch_digest.is_none()
                    && self.local_credential_hash.is_none()
                    && self.issuer_credential_id.is_some()
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Invitation {
    id: String,
    #[serde(default)]
    kind: PrincipalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external_subject: Option<String>,
    /// SHA-256 (base64url) of the secret half of the pairing code.
    code_hash: String,
    permissions: Vec<String>,
    /// Principal that minted this invitation over RPC, if
    /// any. Redeem rechecks it: a revoked issuer, or one
    /// whose grants no longer cover the invitation, cannot
    /// delegate authority it no longer holds. `None` on an
    /// owner-minted RPC row (see `issuer_binding`), the
    /// local CLI, or a legacy store row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    issuer_principal_id: Option<String>,
    /// Issuing-session authority binding (RPC rows only;
    /// see [`IssuerBinding`]). `None` = local CLI
    /// (filesystem trust) or a legacy store row written
    /// before issuer binding (grandfathered to its ≤1h
    /// expiry).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    issuer_binding: Option<IssuerBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    created_at: i64,
    expires_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    used_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    used_by_principal_id: Option<String>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

/// Public view of a principal + its credentials. No hashes, ever.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PrincipalView {
    pub id: String,
    pub kind: PrincipalKind,
    pub external_subject: Option<String>,
    pub label: Option<String>,
    pub permissions: Vec<String>,
    pub created_at: i64,
    pub revoked_at: Option<i64>,
    pub credentials: Vec<CredentialView>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialView {
    pub id: String,
    pub label: Option<String>,
    pub created_at: i64,
    pub revoked_at: Option<i64>,
}

/// A successfully authenticated identity, before session attenuation.
#[derive(Debug, Clone)]
pub struct Authenticated {
    pub principal_id: Option<String>,
    pub credential_id: Option<String>,
    pub permissions: Vec<String>,
    /// `password` | `localCredential` | `credential`
    pub kind: &'static str,
    /// Principal kind for credential admission; `None` for owner
    /// paths (password / local credential), which are not principals.
    pub principal_kind: Option<PrincipalKind>,
    pub external_subject: Option<String>,
    /// Digest of the password epoch the proof was checked
    /// against (`password` admission only; `None` otherwise).
    /// The raw epoch embeds the bcrypt hash, so only its
    /// SHA-256 digest is carried onto the session, where the
    /// revalidation tick compares it against the current
    /// epoch's digest to evict after an external rotation.
    pub password_epoch_digest: Option<String>,
    /// SHA-256 of the local-credential token proved at
    /// admission (`localCredential` only; `None` otherwise),
    /// carried onto the session so an invitation it mints
    /// binds to this run's token, not whatever token is
    /// current when the mint commits.
    pub local_credential_hash: Option<String>,
}

#[derive(Clone)]
pub struct CreatedInvitation {
    /// Shown once to the issuer; only its hash is stored.
    pub code: String,
    pub invitation_id: String,
    pub permissions: Vec<String>,
    pub expires_at: i64,
}

#[derive(Clone)]
pub struct RedeemedInvitation {
    /// Shown once to the redeeming client; only its hash is stored.
    pub token: String,
    pub principal_id: String,
    pub credential_id: String,
    pub permissions: Vec<String>,
}

impl std::fmt::Debug for CreatedInvitation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreatedInvitation")
            .field("code", &"[redacted]")
            .field("invitation_id", &self.invitation_id)
            .field("permissions", &self.permissions)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl std::fmt::Debug for RedeemedInvitation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedeemedInvitation")
            .field("token", &"[redacted]")
            .field("principal_id", &self.principal_id)
            .field("credential_id", &self.credential_id)
            .field("permissions", &self.permissions)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Attempt limiter (port of the TS verify limiter semantics)
// ---------------------------------------------------------------------------

/// Limits expensive verifications (password bcrypt, pairing redeem):
/// at most 2 concurrent, queue of 16 (beyond that the caller throttles —
/// hello closes 1013 with no `hello.rejected`), 3 free failures, then
/// backoff 500ms doubling to 5s, resetting after 60s without a failure.
pub struct AttemptLimiter {
    semaphore: Arc<Semaphore>,
    waiting: AtomicUsize,
    state: Mutex<LimiterState>,
    /// Per-source-IP failure history, in addition to (never
    /// instead of) the global state: the global concurrency,
    /// queue, and backoff caps are unchanged, and a source
    /// with its own failure streak waits out its own backoff
    /// even if another source's success reset the global one.
    /// Bounded map; stale entries prune, and past the cap new
    /// sources simply ride the global limiter alone.
    per_ip: Mutex<std::collections::HashMap<std::net::IpAddr, LimiterState>>,
    /// Test-only count of backoff sleeps entered, so a
    /// test can land a failure deterministically while a
    /// waiter is already sleeping out the old deadline
    /// (the waiting counter alone only proves the waiter
    /// queued, not that it computed its sleep).
    #[cfg(test)]
    backoff_sleeps: AtomicUsize,
}

pub const MAX_LIMITER_SOURCE_IPS: usize = 1024;

#[derive(Default)]
struct LimiterState {
    consecutive_failures: u32,
    last_failure: Option<Instant>,
}

pub const MAX_CONCURRENT_VERIFIES: usize = 2;
pub const MAX_CONCURRENT_CREDENTIAL_AUTHS: usize = 8;
/// Concurrent bcrypt password hashes (password-set) daemon-wide.
/// Verify/pairing bcrypt already runs under the attempt
/// limiters (2 concurrent each); hashing was unbounded, so a
/// flood of password-set RPCs could saturate the blocking
/// pool/CPU. Try-acquire only: past the cap the caller retries.
pub const MAX_CONCURRENT_PASSWORD_HASHES: usize = 2;
pub const MAX_QUEUED_VERIFIES: usize = 16;
pub const FREE_FAILURES: u32 = 3;

/// Backoff delay before the next attempt given the failure history.
fn backoff_delay(failures: u32, since_last_failure: Option<Duration>) -> Duration {
    if failures < FREE_FAILURES {
        return Duration::ZERO;
    }
    if let Some(elapsed) = since_last_failure {
        if elapsed >= Duration::from_secs(60) {
            return Duration::ZERO;
        }
    }
    let shift = (failures - FREE_FAILURES).min(4);
    Duration::from_millis(500u64 << shift).min(Duration::from_secs(5))
}

impl AttemptLimiter {
    pub fn new() -> Self {
        AttemptLimiter {
            semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_VERIFIES)),
            waiting: AtomicUsize::new(0),
            state: Mutex::new(LimiterState::default()),
            per_ip: Mutex::new(std::collections::HashMap::new()),
            #[cfg(test)]
            backoff_sleeps: AtomicUsize::new(0),
        }
    }

    /// Time left until the failure backoff expires, if any:
    /// the deadline is `last_failure + backoff_delay`, so an
    /// attempt arriving partway through the window waits only
    /// the remainder. Resets the failure history once 60s have
    /// passed without a failure.
    fn state_backoff_remaining(state: &mut LimiterState) -> Option<Duration> {
        let last_failure = state.last_failure?;
        let since = last_failure.elapsed();
        if since >= Duration::from_secs(60) {
            state.consecutive_failures = 0;
            state.last_failure = None;
            return None;
        }
        let delay = backoff_delay(state.consecutive_failures, Some(since));
        (last_failure + delay).checked_duration_since(Instant::now())
    }

    fn backoff_remaining_from(&self, peer_ip: Option<std::net::IpAddr>) -> Option<Duration> {
        let global = {
            let mut state = self.state.lock().expect("limiter lock");
            Self::state_backoff_remaining(&mut state)
        };
        let per_ip = peer_ip.and_then(|ip| {
            let mut map = self.per_ip.lock().expect("limiter lock");
            let remaining = map.get_mut(&ip).and_then(Self::state_backoff_remaining);
            if map.get(&ip).is_some_and(|s| s.last_failure.is_none()) {
                map.remove(&ip);
            }
            remaining
        });
        match (global, per_ip) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    /// Acquire a verify slot, sleeping out any failure backoff
    /// first. `Err(())` means throttled (queue full, or the
    /// caller's wait deadline expired).
    ///
    /// The backoff sleep happens *before* the semaphore permit
    /// is taken, so a permit is held only during the verify
    /// itself: sleeping attackers no longer occupy both verify
    /// slots and stall unrelated attempts behind them. The
    /// waiting count still bounds sleepers plus queued callers
    /// together, so the sleep cannot be used to queue without
    /// limit. After taking a permit the backoff deadline is
    /// rechecked: a failure recorded while this caller slept
    /// or queued pushes it out, and the caller drops the
    /// permit and sleeps again instead of verifying early —
    /// a batch that slept in parallel cannot burst past the
    /// backoff two verifies at a time.
    ///
    /// `deadline` bounds the whole wait (backoff sleeps and
    /// the semaphore queue together): pre-admission callers
    /// pass the remaining hello deadline, because the reader
    /// loop's hello timer only fires while it waits for the
    /// next frame — a hello already being handled could
    /// otherwise sleep/queue in here past the deadline,
    /// pinning the connection and its waiting slot. Expiry
    /// is the same `Err(())` throttle as a full queue, and
    /// the waiting slot releases on the way out. Authenticated
    /// callers pass `None` and wait as before.
    #[allow(clippy::result_unit_err)] // Err(()) is the documented throttled signal.
    pub async fn acquire(&self) -> Result<OwnedSemaphorePermit, ()> {
        self.acquire_from(None, None).await
    }

    #[allow(clippy::result_unit_err)] // Err(()) is the documented throttled signal.
    pub async fn acquire_from(
        &self,
        peer_ip: Option<std::net::IpAddr>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<OwnedSemaphorePermit, ()> {
        if self.waiting.fetch_add(1, Ordering::SeqCst) >= MAX_QUEUED_VERIFIES {
            self.waiting.fetch_sub(1, Ordering::SeqCst);
            return Err(());
        }
        // RAII: a caller cancelled (or deadline-expired) while
        // sleeping/queued must not leak its waiting slot (the
        // queue would throttle forever).
        struct WaitingGuard<'a>(&'a AtomicUsize);
        impl Drop for WaitingGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _waiting = WaitingGuard(&self.waiting);
        loop {
            if let Some(deadline) = deadline {
                if tokio::time::Instant::now() >= deadline {
                    return Err(());
                }
            }
            if let Some(remaining) = self.backoff_remaining_from(peer_ip) {
                // Sleep only until the wait deadline: waking
                // at expiry lets the loop head throttle
                // instead of sleeping out a backoff the hello
                // no longer has time for.
                let sleep = match deadline {
                    Some(deadline) => remaining
                        .min(deadline.saturating_duration_since(tokio::time::Instant::now())),
                    None => remaining,
                };
                #[cfg(test)]
                self.backoff_sleeps.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(sleep).await;
                continue;
            }
            // Owned permit: the caller may move it into the
            // blocking closure that runs the verify/redeem, so
            // aborting the handler cannot free the slot (or
            // lose the success/failure record) while the work
            // is still queued on the store flock.
            let permit = match deadline {
                Some(deadline) => {
                    tokio::time::timeout_at(deadline, self.semaphore.clone().acquire_owned())
                        .await
                        .map_err(|_| ())?
                        .map_err(|_| ())?
                }
                None => self
                    .semaphore
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| ())?,
            };
            if self.backoff_remaining_from(peer_ip).is_none() {
                return Ok(permit);
            }
            drop(permit);
        }
    }

    fn record_failure_state(state: &mut LimiterState) {
        if state
            .last_failure
            .map(|t| t.elapsed() >= Duration::from_secs(60))
            .unwrap_or(false)
        {
            state.consecutive_failures = 0;
        }
        state.consecutive_failures += 1;
        state.last_failure = Some(Instant::now());
    }

    pub fn record_failure(&self) {
        self.record_failure_from(None);
    }

    pub fn record_failure_from(&self, peer_ip: Option<std::net::IpAddr>) {
        {
            let mut state = self.state.lock().expect("limiter lock");
            Self::record_failure_state(&mut state);
        }
        if let Some(ip) = peer_ip {
            let mut map = self.per_ip.lock().expect("limiter lock");
            if !map.contains_key(&ip) && map.len() >= MAX_LIMITER_SOURCE_IPS {
                map.retain(|_, s| {
                    s.last_failure
                        .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
                });
            }
            if map.contains_key(&ip) || map.len() < MAX_LIMITER_SOURCE_IPS {
                Self::record_failure_state(map.entry(ip).or_default());
            }
        }
    }

    pub fn record_success(&self) {
        self.record_success_from(None);
    }

    pub fn record_success_from(&self, peer_ip: Option<std::net::IpAddr>) {
        {
            let mut state = self.state.lock().expect("limiter lock");
            state.consecutive_failures = 0;
            state.last_failure = None;
        }
        if let Some(ip) = peer_ip {
            self.per_ip.lock().expect("limiter lock").remove(&ip);
        }
    }

    /// Global consecutive-failure count, for tests proving a
    /// path recorded (or did not record) a password attempt.
    #[cfg(test)]
    pub(crate) fn consecutive_failures(&self) -> u32 {
        self.state
            .lock()
            .expect("limiter lock")
            .consecutive_failures
    }
}

impl Default for AttemptLimiter {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// AuthManager
// ---------------------------------------------------------------------------

/// Stat fingerprint of a state file, for the password-facts
/// cache: an atomic-rename writer changes the inode, an in-place
/// edit changes length/mtime/ctime, so a matching fingerprint
/// means the cached parse still describes the file. (A writer
/// that replaces the contents while preserving every field —
/// same inode, length, and nanosecond mtime+ctime — would be
/// missed; the store/config writers here rename, and ctime
/// cannot be reset from userspace.)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileFingerprint {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    ctime: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

fn file_fingerprint(path: &Path) -> Option<FileFingerprint> {
    let meta = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    let (dev, ino, ctime, ctime_nsec) = {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec())
    };
    Some(FileFingerprint {
        len: meta.len(),
        modified: meta.modified().ok(),
        #[cfg(unix)]
        dev,
        #[cfg(unix)]
        ino,
        #[cfg(unix)]
        ctime,
        #[cfg(unix)]
        ctime_nsec,
    })
}

/// One published store snapshot: the validated file
/// fingerprint it describes (`None` = unvalidated, never
/// fast-paths) plus the parsed store.
type StoreSnapshot = (Option<Option<FileFingerprint>>, Arc<AuthStore>);

/// Cached password facts: the store component (`password_hash` +
/// legacy tombstone) and, only consulted when the store has no
/// hash and no tombstone, the legacy `config.json` hash. Each
/// component carries the fingerprint of the file it was parsed
/// from; `None` fingerprint means "not yet known" (never parsed,
/// or invalidated by an internal write), `Some(None)` means the
/// file was absent. An unreadable store fails closed: its
/// tombstone is unknown, so the legacy hash must not apply —
/// a corrupt store would otherwise resurrect a retired legacy
/// password. An absent store is not unreadable (`load_store`
/// returns the empty default), so the legacy fallback still
/// applies there.
#[derive(Debug, Default, Clone)]
struct PasswordFactsCache {
    store_fingerprint: Option<Option<FileFingerprint>>,
    store_hash: Option<String>,
    legacy_retired: bool,
    store_unreadable: bool,
    config_fingerprint: Option<Option<FileFingerprint>>,
    legacy_hash: Option<String>,
}

impl PasswordFactsCache {
    /// The store component alone decides the epoch (a stored
    /// hash wins over legacy; the tombstone retires it; an
    /// unreadable store retires it fail-closed), so the config
    /// file need not even be stat'ed.
    fn store_determines_epoch(&self) -> bool {
        self.store_unreadable || self.store_hash.is_some() || self.legacy_retired
    }

    fn epoch(&self) -> Option<String> {
        if self.store_unreadable {
            return None;
        }
        if let Some(hash) = &self.store_hash {
            return Some(format!("store:{hash}"));
        }
        if !self.legacy_retired {
            if let Some(hash) = &self.legacy_hash {
                return Some(format!("legacy:{hash}"));
            }
        }
        None
    }
}

/// Owns the auth store under the daemon home plus this run's local
/// credential. Cheap to share (`Arc`); the store is reloaded per operation.
pub struct AuthManager {
    home: PathBuf,
    /// Password supplied by environment / `--password-env`. When set, the
    /// password is managed by env: never persisted, and the password-set
    /// RPC refuses with `managed_by_env`.
    env_password: Option<String>,
    local_credential: Mutex<Option<String>>,
    /// Serializes load-modify-save within this process (and is the
    /// non-Unix fallback); cross-process exclusion is the
    /// `daemon-auth.json.lock` flock in `with_store`.
    store_lock: Mutex<()>,
    /// Password-configured/epoch cache (see module docs).
    /// Lock order: `store_lock` → `password_facts_refresh` →
    /// `password_facts`. The facts path itself never takes
    /// `store_lock` or the file flock: a refresh parses the
    /// changed file directly (atomic rename means a complete
    /// old or new file), so it cannot queue behind a mutation
    /// waiting out the flock, and a mutation waiting for the
    /// refresh lock waits only for one bounded parse of a
    /// capped state file.
    password_facts: RwLock<PasswordFactsCache>,
    /// Fingerprint-validated store snapshot for reads
    /// (loop 59 M7): `read_store` serves the snapshot
    /// when the file fingerprint still matches instead of
    /// taking `store_lock` and re-parsing, so eviction
    /// reads never queue behind a mutation parked on the
    /// flock. Outer `None` fingerprint = unknown (never
    /// matches); refreshed single-flight under
    /// `password_facts_refresh`.
    store_snapshot: RwLock<Option<StoreSnapshot>>,
    /// Single-flights cache refreshes and internal cache
    /// updates, so a fingerprint change costs one parse, not
    /// one per concurrent caller.
    password_facts_refresh: Mutex<()>,
    /// Refresh parses performed, for cache-behaviour tests.
    #[cfg(test)]
    password_facts_parses: AtomicU64,
    /// `with_store_gated` entries, for abort-timing tests:
    /// lets a test wait until a detached commit unit is
    /// inside the gated call (queued on the flock) instead
    /// of sleeping a fixed guess.
    #[cfg(test)]
    gated_store_entries: AtomicU64,
    /// `CommitGate::claim` attempts inside the gated
    /// closure, for abort-timing tests: lets a test wait
    /// until the unit has actually tried to claim before
    /// asserting nothing committed.
    #[cfg(test)]
    gate_claim_attempts: AtomicU64,
    /// `verify_password_with_epoch` entries, for
    /// abort-timing tests: lets a test abort a verify only
    /// once its blocking closure is actually verifying.
    #[cfg(test)]
    verify_entries: AtomicU64,
    /// Password verification limiter. Separate from pairing:
    /// pairing-code guessing must not lock out password login
    /// (or vice versa), and a success on one surface must not
    /// reset the other's failure backoff.
    pub password_limiter: AttemptLimiter,
    pub pairing_limiter: AttemptLimiter,
    /// Bounds concurrent bcrypt password hashes (see
    /// `MAX_CONCURRENT_PASSWORD_HASHES`); the permit rides
    /// into the blocking hash closure.
    pub password_hash_slots: Arc<Semaphore>,
    /// Bounds concurrent credential authentications (hello):
    /// each reloads the auth store from disk, so unbounded
    /// parallel hellos would pin async workers on file IO.
    /// No failure backoff — credential lookup is not a
    /// guessable-secret verify like bcrypt/password.
    pub credential_slots: Arc<Semaphore>,
}

impl AuthManager {
    pub fn new(home: PathBuf, env_password: Option<String>) -> Self {
        let manager = AuthManager {
            home,
            env_password: env_password.filter(|p| !p.is_empty()),
            local_credential: Mutex::new(None),
            store_lock: Mutex::new(()),
            password_facts: RwLock::new(PasswordFactsCache::default()),
            store_snapshot: RwLock::new(None),
            password_facts_refresh: Mutex::new(()),
            #[cfg(test)]
            password_facts_parses: AtomicU64::new(0),
            #[cfg(test)]
            gated_store_entries: AtomicU64::new(0),
            #[cfg(test)]
            gate_claim_attempts: AtomicU64::new(0),
            #[cfg(test)]
            verify_entries: AtomicU64::new(0),
            password_limiter: AttemptLimiter::new(),
            pairing_limiter: AttemptLimiter::new(),
            password_hash_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_PASSWORD_HASHES)),
            credential_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_CREDENTIAL_AUTHS)),
        };
        manager.migrate_legacy_config_password();
        manager
    }

    /// Legacy TS homes store the daemon password bcrypt hash at
    /// `daemon.auth.password` in config.json; this build keeps it
    /// in daemon-auth.json. Without migration the legacy hash was
    /// silently ignored: password login stopped working and the
    /// non-loopback bind policy saw no password configured.
    /// Migrate a bcrypt-format legacy hash into the auth store
    /// (only when the store has none) and remove it from
    /// config.json so a later password clear cannot resurrect
    /// it. A non-bcrypt legacy value — or one whose cost is
    /// over [`MAX_BCRYPT_VERIFY_COST`] — is not guessed at (it
    /// may be a redaction placeholder, or a planted CPU DoS);
    /// it is reported and ignored, never migrated.
    /// Best-effort: if the migration write fails while the
    /// store stays readable and untombstoned, the legacy hash
    /// remains readable as a verify/configured fallback below.
    /// An unreadable store fails closed instead: the tombstone
    /// is unknown, so the legacy hash is neither migrated nor
    /// honoured (and left in place for when the store is
    /// repaired — scrubbing it would destroy the only copy on
    /// a transient read failure).
    fn migrate_legacy_config_password(&self) {
        match self.legacy_password_retired() {
            Ok(true) => {
                // Tombstoned: still scrub a reappeared legacy
                // hash from config.json, but never migrate it
                // back in.
                let _ = self.remove_legacy_config_password();
                return;
            }
            Ok(false) => {}
            Err(e) => {
                eprintln!("daemon auth: auth store unreadable, legacy password not honoured: {e}");
                return;
            }
        }
        let Some(legacy) = self.legacy_config_password() else {
            return;
        };
        if !is_bcrypt_hash(&legacy) {
            eprintln!(
                "daemon auth: config.json daemon.auth.password is not a supported \
                 bcrypt hash; ignoring it (set a password with daemon.auth.password.set)"
            );
            return;
        }
        let migrated = self.with_store(|store| {
            if store.password_hash.is_none() && !store.legacy_password_retired {
                store.password_hash = Some(legacy.clone());
            }
            // Tombstone in the same write as the migration:
            // even if the config cleanup below fails or races,
            // the legacy hash can never resurrect.
            let dirty = !store.legacy_password_retired;
            store.legacy_password_retired = true;
            Ok((true, dirty))
        });
        match migrated {
            Ok(_) => {
                if let Err(e) = self.remove_legacy_config_password() {
                    eprintln!(
                        "daemon auth: legacy password migrated but config cleanup failed: {e}"
                    );
                }
            }
            Err(e) => eprintln!("daemon auth: legacy password migration failed: {e}"),
        }
    }

    fn legacy_password_retired(&self) -> AuthResult<bool> {
        self.read_store(|s| s.legacy_password_retired)
    }

    fn legacy_config_password(&self) -> Option<String> {
        let text = agents_core::read_to_string_capped(
            &self.home.join("config.json"),
            agents_core::MAX_STATE_FILE_BYTES,
        )
        .ok()?;
        let value: serde_json::Value = serde_json::from_str(&text).ok()?;
        value
            .get("daemon")?
            .get("auth")?
            .get("password")?
            .as_str()
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    }

    fn remove_legacy_config_password(&self) -> AuthResult<()> {
        // Under the same cross-process config flock a config
        // patch takes (reload -> mutate -> atomic rename): an
        // unflocked read-modify-write raced patches — the
        // patch's rename could resurrect the removed password
        // or this removal could clobber the patch's fields.
        let path = self.home.join("config.json");
        agents_fs::file_lock::update_json_atomic(
            &path,
            agents_core::MAX_STATE_FILE_BYTES,
            std::time::Duration::from_secs(10),
            serde_json::Value::Object(serde_json::Map::new()),
            |value: &mut serde_json::Value| {
                let removed = value
                    .get_mut("daemon")
                    .and_then(|d| d.get_mut("auth"))
                    .and_then(|a| a.as_object_mut())
                    .map(|auth| auth.remove("password").is_some())
                    .unwrap_or(false);
                Ok::<_, AuthError>(((), removed))
            },
        )?;
        // The legacy hash is gone from config.json; drop it
        // from the facts cache. The fingerprint is invalidated
        // rather than re-stat'ed (an external rename between
        // the flock release and a stat could pin this value to
        // a file it does not describe): the config component
        // is only re-parsed if the legacy fallback is ever
        // consulted again, which the tombstone set by every
        // caller of this removal normally prevents.
        let _refresh = self
            .password_facts_refresh
            .lock()
            .expect("password facts refresh lock");
        let mut cache = self.password_facts.write().expect("password facts lock");
        cache.legacy_hash = None;
        cache.config_fingerprint = None;
        Ok(())
    }

    /// Best-effort legacy cleanup after a password rotation
    /// has committed to the store. The tombstone landed in
    /// the same store write, so a cleanup failure (corrupt,
    /// oversize, or locked config.json) cannot resurrect the
    /// legacy hash: epoch and verify honour the stored hash /
    /// tombstone first. Reporting the rotation as failed
    /// instead would strand callers on a rotation that did
    /// land — the password-set handler would return without
    /// evicting other sessions or refreshing its own epoch.
    /// Same treatment as the migration path above.
    fn remove_legacy_config_password_best_effort(&self) {
        if let Err(e) = self.remove_legacy_config_password() {
            eprintln!("daemon auth: password updated but legacy config cleanup failed: {e}");
        }
    }

    /// Env password resolution: `AGENTS_CORE_PASSWORD` wins,
    /// then legacy `PASEO_PASSWORD`, then
    /// `AGENTS_DAEMON_PASSWORD`. All spellings scrubbed after
    /// read, including on error. A present-but-non-UTF-8
    /// password variable is an error, never "no password":
    /// reading it as unset silently dropped password login and
    /// the password half of the non-loopback bind policy.
    pub fn from_env(home: PathBuf) -> Result<Self, String> {
        let resolved = (|| {
            let password =
                agents_config::env_alias::var_strict("PASSWORD")?.filter(|p| !p.is_empty());
            match password {
                Some(password) => Ok(Some(password)),
                None => match std::env::var("AGENTS_DAEMON_PASSWORD") {
                    Ok(value) => Ok(Some(value).filter(|p| !p.is_empty())),
                    Err(std::env::VarError::NotUnicode(_)) => {
                        Err("AGENTS_DAEMON_PASSWORD is set but is not valid UTF-8".to_string())
                    }
                    Err(std::env::VarError::NotPresent) => Ok(None),
                },
            }
        })();
        agents_config::env_alias::remove("PASSWORD");
        std::env::remove_var("AGENTS_DAEMON_PASSWORD");
        Ok(Self::new(home, resolved?))
    }

    pub fn home(&self) -> &Path {
        &self.home
    }

    /// Test-only counters for abort-timing tests (see the
    /// field docs): gated-call entries and gate claim
    /// attempts so far.
    #[cfg(test)]
    pub(crate) fn gated_store_entries(&self) -> u64 {
        self.gated_store_entries.load(Ordering::SeqCst)
    }

    /// Whether a mutation currently holds `store_lock`
    /// (i.e. is queued on / inside the store flock): the
    /// try_lock half of the flock-test condition wait.
    #[cfg(test)]
    pub(crate) fn store_lock_held(&self) -> bool {
        self.store_lock.try_lock().is_err()
    }

    #[cfg(test)]
    pub(crate) fn gate_claim_attempts(&self) -> u64 {
        self.gate_claim_attempts.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn verify_entries(&self) -> u64 {
        self.verify_entries.load(Ordering::SeqCst)
    }

    pub fn store_path(&self) -> PathBuf {
        self.home.join("daemon-auth.json")
    }

    pub fn local_credential_path(&self) -> PathBuf {
        self.home.join("local-credential")
    }

    fn load_store(&self) -> AuthResult<AuthStore> {
        match agents_core::read_to_string_capped(
            &self.store_path(),
            agents_core::MAX_STATE_FILE_BYTES,
        ) {
            Ok(text) => {
                let store: AuthStore = serde_json::from_str(&text).map_err(|e| {
                    AuthError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("{} is corrupt: {e}", self.store_path().display()),
                    ))
                })?;
                check_store_version(&store, &self.store_path())?;
                check_store_unique_ids(&store, &self.store_path())?;
                check_store_caps(&store, &self.store_path())?;
                Ok(store)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(AuthStore {
                version: 1,
                ..Default::default()
            }),
            Err(e) => Err(e.into()),
        }
    }

    /// Load-modify-save under the store flock; reloads from disk
    /// inside the lock so CLI changes made while the daemon runs
    /// are honored and concurrent writers lose no entries. The
    /// closure reports whether it changed anything; clean results
    /// and errors write nothing. It must stay short (it runs
    /// under the lock): password hashing happens before the call.
    fn with_store<T>(
        &self,
        f: impl FnOnce(&mut AuthStore) -> AuthResult<(T, bool)>,
    ) -> AuthResult<T> {
        self.with_store_guarded(None, f)
    }

    /// `with_store` with a commit-time authority recheck:
    /// the guard runs after the flock is held and the store
    /// reloaded, immediately before the mutation, so a
    /// revocation that landed while this call waited on the
    /// flock refuses the commit instead of being overrun by
    /// it. `None` is the unguarded local/CLI path
    /// (filesystem trust, no issuing session).
    fn with_store_guarded<T>(
        &self,
        authority: Option<&CommitAuthority>,
        f: impl FnOnce(&mut AuthStore) -> AuthResult<(T, bool)>,
    ) -> AuthResult<T> {
        self.with_store_gated(authority, None, f)
    }

    /// `with_store_guarded` plus a [`CommitGate`] claimed
    /// inside the closure, after the flock is held and
    /// immediately before the mutation: a handler aborted
    /// while this call queued on the flock (its drop
    /// cancelled the gate) commits nothing — no invitation
    /// minted, no code consumed, no password rotated
    /// without its eviction. The gate claims first and the
    /// authority (epoch + store rows) rechecks after it,
    /// matching `CommitGuard::claim`: an eviction landing
    /// between the authority check and the claim would
    /// otherwise commit under revoked authority, while an
    /// eviction after the recheck linearizes after this
    /// commit. Once claimed, the caller's detached unit
    /// owns the post-commit steps.
    fn with_store_gated<T>(
        &self,
        authority: Option<&CommitAuthority>,
        gate: Option<&Arc<CommitGate>>,
        f: impl FnOnce(&mut AuthStore) -> AuthResult<(T, bool)>,
    ) -> AuthResult<T> {
        #[cfg(test)]
        self.gated_store_entries.fetch_add(1, Ordering::SeqCst);
        let _guard = self.store_lock.lock().expect("store lock");
        let result = agents_fs::file_lock::update_json_atomic(
            &self.store_path(),
            agents_core::MAX_STATE_FILE_BYTES,
            Duration::from_secs(10),
            AuthStore {
                version: 1,
                ..Default::default()
            },
            |store| {
                check_store_version(store, &self.store_path())?;
                check_store_unique_ids(store, &self.store_path())?;
                check_store_caps(store, &self.store_path())?;
                if let Some(gate) = gate {
                    #[cfg(test)]
                    self.gate_claim_attempts.fetch_add(1, Ordering::SeqCst);
                    if !gate.claim() {
                        return Err(AuthError::AuthorityChanged);
                    }
                }
                if let Some(authority) = authority {
                    authority.check(store)?;
                }
                let result = f(store)?;
                // A mutation must not persist a duplicate id
                // either: check again before the rename.
                check_store_unique_ids(store, &self.store_path())?;
                Ok(result)
            },
        );
        if result.is_ok() {
            self.note_mutated_store_facts();
        }
        // On error nothing is noted: if the rename landed
        // before the failure, the fingerprint mismatch makes
        // the next facts call re-parse; if it did not, the
        // cache still describes the file.
        result
    }

    /// Pin the facts cache to the store a mutation just wrote
    /// (or reloaded, when it wrote nothing), so the next
    /// `password_configured`/`password_epoch` is a stat, not a
    /// parse. The flock is already released here, so an
    /// external writer could rename between our write and a
    /// stat; pinning our snapshot to that file's fingerprint
    /// would serve stale facts until the next change. Instead
    /// re-read under the refresh lock and pin only when the
    /// fingerprint is stable across the read — the parsed
    /// contents then provably match the fingerprint. This
    /// extra parse runs on the mutation's thread (a blocking
    /// auth task or the CLI), never on an async worker, and
    /// mutations already pay a parse + serialize + fsync.
    fn note_mutated_store_facts(&self) {
        let _refresh = self
            .password_facts_refresh
            .lock()
            .expect("password facts refresh lock");
        let before = file_fingerprint(&self.store_path());
        match self.load_store() {
            Ok(store) => {
                #[cfg(test)]
                self.password_facts_parses.fetch_add(1, Ordering::SeqCst);
                let after = file_fingerprint(&self.store_path());
                self.publish_store_snapshot(&store, (before == after).then_some(before));
            }
            Err(_) => {
                // Leave the value; the unknown fingerprint
                // forces the next facts call to re-parse and
                // reproduce the load error's semantics there.
                self.password_facts
                    .write()
                    .expect("password facts lock")
                    .store_fingerprint = None;
                if let Some((fingerprint, _)) =
                    &mut *self.store_snapshot.write().expect("store snapshot lock")
                {
                    *fingerprint = None;
                }
            }
        }
    }

    /// Publish a freshly loaded store to the read snapshot
    /// and the password-facts cache. `fingerprint` is the
    /// validated file fingerprint the parse describes, or
    /// `None` when it could not be validated (the snapshot
    /// then never fast-paths). Caller holds
    /// `password_facts_refresh`.
    fn publish_store_snapshot(
        &self,
        store: &AuthStore,
        fingerprint: Option<Option<FileFingerprint>>,
    ) {
        *self.store_snapshot.write().expect("store snapshot lock") =
            Some((fingerprint, Arc::new(store.clone())));
        let mut cache = self.password_facts.write().expect("password facts lock");
        cache.store_hash = store.password_hash.clone();
        cache.legacy_retired = store.legacy_password_retired;
        cache.store_unreadable = false;
        cache.store_fingerprint = fingerprint;
    }

    fn read_store<T>(&self, f: impl FnOnce(&AuthStore) -> T) -> AuthResult<T> {
        // Loop 59 M7: fingerprint-validated snapshot reads.
        // The store file is rename-atomic, so a load always
        // parses a complete old or new file; the snapshot
        // is pinned only when the fingerprint is stable
        // across the load, exactly like the password-facts
        // cache. Reads never take `store_lock`: a mutation
        // parked on the external flock cannot delay
        // eviction reads, and an external write changes
        // the fingerprint and is picked up on the next
        // call.
        let fingerprint = file_fingerprint(&self.store_path());
        if let Some((cached, store)) = &*self.store_snapshot.read().expect("store snapshot lock") {
            if *cached == Some(fingerprint) {
                return Ok(f(store));
            }
        }
        let _refresh = self
            .password_facts_refresh
            .lock()
            .expect("password facts refresh lock");
        // Another reader may have refreshed while we waited.
        let fingerprint = file_fingerprint(&self.store_path());
        if let Some((cached, store)) = &*self.store_snapshot.read().expect("store snapshot lock") {
            if *cached == Some(fingerprint) {
                return Ok(f(store));
            }
        }
        let store = self.load_store()?;
        let after = file_fingerprint(&self.store_path());
        let validated = (fingerprint == after).then_some(fingerprint);
        self.publish_store_snapshot(&store, validated);
        Ok(f(&store))
    }

    // -- local credential ---------------------------------------------------

    /// Generate this run's local credential and write it (mode `0600`).
    /// Called on bind/serve; a fresh token every run, as in the TS daemon.
    pub fn write_local_credential(&self) -> AuthResult<String> {
        let token = generate_token()?;
        write_file_0600_atomic(
            &self.local_credential_path(),
            format!("{token}\n").as_bytes(),
        )?;
        *self.local_credential.lock().expect("local credential lock") = Some(token.clone());
        Ok(token)
    }

    /// Remove the local-credential file on shutdown — only if it still
    /// holds this run's token (another daemon may have replaced it).
    pub fn remove_local_credential(&self) {
        let ours = self
            .local_credential
            .lock()
            .expect("local credential lock")
            .take();
        if let Some(token) = ours {
            let path = self.local_credential_path();
            if let Ok(contents) = agents_core::read_to_string_capped(&path, 4096) {
                if constant_time_eq(contents.trim().as_bytes(), token.as_bytes()) {
                    let _ = agents_fs::atomic_file::remove_file_durable(&path);
                }
            }
        }
    }

    /// This run's local credential, for embedders/tests. Never log it.
    pub fn local_credential(&self) -> Option<String> {
        self.local_credential
            .lock()
            .expect("local credential lock")
            .clone()
    }

    pub fn authenticate_local(&self, token: &str) -> bool {
        match self.local_credential() {
            Some(expected) => constant_time_eq(token.as_bytes(), expected.as_bytes()),
            None => false,
        }
    }

    /// SHA-256 (base64url) of a local-credential token, the
    /// form an invitation binding stores. Never the token.
    pub fn local_credential_hash(token: &str) -> String {
        hash_secret(token)
    }

    /// Hash of this run's local credential, for the redeem
    /// recheck. `None` when this manager wrote none (or it
    /// was removed on shutdown): a bound invitation then
    /// fails closed instead of matching an absent token.
    fn current_local_credential_hash(&self) -> Option<String> {
        self.local_credential()
            .map(|token| Self::local_credential_hash(&token))
    }

    // -- password -------------------------------------------------------------

    pub fn password_managed_by_env(&self) -> bool {
        self.env_password.is_some()
    }

    /// Whether a candidate of `len` bytes could possibly
    /// match, decided borrowed before any clone: an env
    /// password compares directly, so only its exact length
    /// can match (it may exceed the bcrypt limit); a stored
    /// or legacy bcrypt password is at most
    /// [`MAX_PASSWORD_BYTES`]. A length that cannot match
    /// is a known-incorrect candidate — callers still run
    /// it through the attempt limiter and record the
    /// failure, they just never clone or bcrypt it.
    pub fn password_candidate_len_could_match(&self, len: usize) -> bool {
        match &self.env_password {
            Some(env) => len == env.len(),
            None => len <= MAX_PASSWORD_BYTES,
        }
    }

    /// Whether a password is configured (env / stored / legacy).
    /// Served from the facts cache: one stat of the store (plus
    /// one of `config.json` only while the legacy fallback is
    /// live), re-parsing only a file whose fingerprint changed.
    /// Safe inline on async workers and under session locks: it
    /// never takes the store lock or the file flock, so it
    /// cannot queue behind a mutation waiting out an external
    /// flock holder; the worst case is one bounded parse of a
    /// capped state file (single-flighted across callers) after
    /// an external change. An external set/clear is reflected
    /// on the first call after its rename.
    pub fn password_configured(&self) -> bool {
        self.password_epoch().is_some()
    }

    /// Opaque epoch of the currently configured password
    /// (env / stored hash / legacy hash / none). Compare
    /// before/after a slow bcrypt verify or hash so a rotation
    /// landing mid-flight cannot admit a session on the old
    /// password or be overwritten by a stale proof. The value
    /// is internal only — never log or return it.
    ///
    /// Cached like `password_configured` (same bound): an
    /// internal rotation updates the cache before the mutation
    /// returns, and an external rotation changes the store
    /// fingerprint, so the first epoch read after it re-parses
    /// and reports the new epoch — the compare-and-swap in
    /// `set_password_hash_cas_guarded` additionally rechecks
    /// the stored hash under the flock.
    pub fn password_epoch(&self) -> Option<String> {
        if let Some(env) = &self.env_password {
            // Hash, never the password itself: rotating the
            // env password across a restart must move the
            // epoch, or invitations bound to the old epoch
            // digest would survive the rotation.
            return Some(format!("env:{}", hash_secret(env)));
        }
        let store_fingerprint = file_fingerprint(&self.store_path());
        {
            let cache = self.password_facts.read().expect("password facts lock");
            if cache.store_fingerprint == Some(store_fingerprint) && cache.store_determines_epoch()
            {
                return cache.epoch();
            }
        }
        let config_fingerprint = file_fingerprint(&self.home.join("config.json"));
        {
            let cache = self.password_facts.read().expect("password facts lock");
            if cache.store_fingerprint == Some(store_fingerprint)
                && cache.config_fingerprint == Some(config_fingerprint)
            {
                return cache.epoch();
            }
        }
        self.refresh_password_facts()
    }

    /// Digest of the current password epoch (see
    /// `Authenticated::password_epoch_digest`). The env epoch
    /// hashes the env password, so env-managed sessions never
    /// mismatch across store rewrites, while an env rotation
    /// across a restart moves the digest.
    pub fn password_epoch_digest(&self) -> Option<String> {
        Self::digest_password_epoch(&self.password_epoch())
    }

    /// SHA-256 digest of an epoch value, in the same
    /// base64url form as stored secret hashes. `None` (no
    /// password configured) digests to `None`, so a session
    /// admitted under a since-removed password mismatches.
    pub fn digest_password_epoch(epoch: &Option<String>) -> Option<String> {
        epoch.as_ref().map(|epoch| hash_secret(epoch))
    }

    /// Re-parse whichever facts component's fingerprint moved
    /// and return the epoch. Runs under the refresh lock
    /// (single-flight: waiters recheck the fingerprints after
    /// acquiring it and usually parse nothing), without the
    /// store lock or flock — `load_store` reads the atomically
    /// renamed file directly. Must never call `read_store` or
    /// `password_epoch`: a mutation holds the store lock while
    /// waiting for the refresh lock, so taking the store lock
    /// here would deadlock against it.
    fn refresh_password_facts(&self) -> Option<String> {
        let _refresh = self
            .password_facts_refresh
            .lock()
            .expect("password facts refresh lock");
        // Stat before parsing each file: a rename landing
        // mid-parse leaves newer contents under the older
        // fingerprint, so the next call re-parses instead of
        // serving stale facts pinned to the current file.
        let store_fingerprint = file_fingerprint(&self.store_path());
        let config_fingerprint = file_fingerprint(&self.home.join("config.json"));
        let mut cache = self
            .password_facts
            .read()
            .expect("password facts lock")
            .clone();
        if cache.store_fingerprint != Some(store_fingerprint) {
            #[cfg(test)]
            self.password_facts_parses.fetch_add(1, Ordering::SeqCst);
            match self.load_store() {
                Ok(store) => {
                    cache.store_hash = store.password_hash;
                    cache.legacy_retired = store.legacy_password_retired;
                    cache.store_unreadable = false;
                }
                Err(_) => {
                    // Fail closed: the tombstone is unknown, so
                    // the legacy fallback must not apply (it
                    // could resurrect a retired password). An
                    // absent store loads as the empty default
                    // above, so legacy still applies there.
                    cache.store_hash = None;
                    cache.legacy_retired = false;
                    cache.store_unreadable = true;
                }
            }
            cache.store_fingerprint = Some(store_fingerprint);
        }
        if !cache.store_determines_epoch() && cache.config_fingerprint != Some(config_fingerprint) {
            #[cfg(test)]
            self.password_facts_parses.fetch_add(1, Ordering::SeqCst);
            cache.legacy_hash = self.legacy_config_password().filter(|v| is_bcrypt_hash(v));
            cache.config_fingerprint = Some(config_fingerprint);
        }
        let epoch = cache.epoch();
        *self.password_facts.write().expect("password facts lock") = cache;
        epoch
    }

    /// Verify a password candidate. bcrypt is deliberately slow — call
    /// from `spawn_blocking` in async contexts, under the attempt limiter.
    pub fn verify_password(&self, candidate: &str) -> bool {
        self.verify_password_with_epoch(candidate).0
    }

    /// Verify and report the epoch the proof was checked
    /// against, captured before the slow bcrypt comparison.
    pub fn verify_password_with_epoch(&self, candidate: &str) -> (bool, Option<String>) {
        #[cfg(test)]
        self.verify_entries.fetch_add(1, Ordering::SeqCst);
        let epoch = self.password_epoch();
        // The env password is compared directly, not through
        // bcrypt, so the 72-byte bcrypt limit does not apply to
        // it: a longer env password must still log in.
        if let Some(env) = &self.env_password {
            return (
                constant_time_eq(candidate.as_bytes(), env.as_bytes()),
                epoch,
            );
        }
        if candidate.len() > MAX_PASSWORD_BYTES {
            return (false, epoch);
        }
        // One read for both facts: separate reads could pair
        // a hash from before a rotation with a tombstone from
        // after it. A read error fails closed with no legacy
        // fallback — the tombstone is unknown, so honouring
        // the legacy hash could resurrect a retired password.
        // An absent store reads as the empty default, so the
        // legacy fallback still applies there.
        let stored = match self.read_store(|s| (s.password_hash.clone(), s.legacy_password_retired))
        {
            Ok(stored) => stored,
            Err(_) => return (false, epoch),
        };
        let ok = match stored {
            // A stored hash is verified only if it is a
            // well-formed bcrypt hash within the verify cost
            // cap; anything else (planted `$2b$31$…`, garbage)
            // fails closed promptly and does not fall through
            // to the legacy fallback — the store having a hash
            // retires the legacy one.
            (Some(hash), _) => {
                is_bcrypt_hash(&hash) && bcrypt::verify(candidate, &hash).unwrap_or(false)
            }
            (None, true) => false,
            (None, false) => match self.legacy_config_password().filter(|v| is_bcrypt_hash(v)) {
                Some(hash) => bcrypt::verify(candidate, &hash).unwrap_or(false),
                None => false,
            },
        };
        (ok, epoch)
    }

    /// Hash a new password for persistence (bcrypt cost 12).
    pub fn hash_password(password: &str) -> AuthResult<String> {
        if password.is_empty() || password.len() > MAX_PASSWORD_BYTES {
            return Err(AuthError::InvalidPassword);
        }
        bcrypt::hash(password, BCRYPT_COST)
            .map_err(|e| AuthError::Io(std::io::Error::other(e.to_string())))
    }

    /// Persist (or clear, with `None`) the password hash. Refuses when
    /// the password is managed by env.
    /// Compare-and-swap variant: refuse when the configured
    /// password epoch moved since `expected` was captured
    /// (another rotation landed while this caller proved /
    /// hashed), instead of silently overwriting it.
    pub fn set_password_hash_cas(
        &self,
        expected: &Option<String>,
        hash: Option<String>,
    ) -> AuthResult<()> {
        self.set_password_hash_cas_guarded(expected, hash, None)
    }

    /// `set_password_hash_cas` with the issuing session's
    /// authority rechecked at commit (see
    /// [`CommitAuthority`]).
    pub fn set_password_hash_cas_guarded(
        &self,
        expected: &Option<String>,
        hash: Option<String>,
        authority: Option<&CommitAuthority>,
    ) -> AuthResult<()> {
        self.set_password_hash_cas_gated(expected, hash, authority, None)
    }

    /// `set_password_hash_cas_guarded` with the commit gate
    /// claimed inside the store closure (see
    /// `with_store_gated`): the RPC layer runs this plus the
    /// session refresh/eviction as one detached unit, so an
    /// abort queued on the flock rotates nothing and an
    /// abort after the claim still evicts.
    pub(crate) fn set_password_hash_cas_gated(
        &self,
        expected: &Option<String>,
        hash: Option<String>,
        authority: Option<&CommitAuthority>,
        gate: Option<&Arc<CommitGate>>,
    ) -> AuthResult<()> {
        if self.password_managed_by_env() {
            return Err(AuthError::ManagedByEnv);
        }
        // Atomic under the store flock for the stored-hash
        // epoch; legacy/none epochs additionally pre-check the
        // full epoch (config file is outside the flock).
        if !matches!(expected.as_deref(), Some(e) if e.starts_with("store:"))
            && &self.password_epoch() != expected
        {
            return Err(AuthError::PasswordChanged);
        }
        let expected_store = expected
            .as_deref()
            .and_then(|e| e.strip_prefix("store:"))
            .map(str::to_string);
        let expect_no_store = expected_store.is_none();
        self.with_store_gated(authority, gate, |store| {
            let current_ok = if expect_no_store {
                store.password_hash.is_none()
            } else {
                store.password_hash == expected_store
            };
            if !current_ok {
                return Err(AuthError::PasswordChanged);
            }
            store.password_hash = hash;
            store.legacy_password_retired = true;
            Ok(((), true))
        })?;
        // Committed: legacy cleanup is best-effort (see
        // `remove_legacy_config_password_best_effort`).
        self.remove_legacy_config_password_best_effort();
        Ok(())
    }

    pub fn set_password_hash(&self, hash: Option<String>) -> AuthResult<()> {
        if self.password_managed_by_env() {
            return Err(AuthError::ManagedByEnv);
        }
        self.with_store(|store| {
            store.password_hash = hash;
            store.legacy_password_retired = true;
            Ok(((), true))
        })?;
        // A legacy config hash must not resurrect after a
        // password change/clear: the tombstone above already
        // guarantees that, so scrubbing config.json is
        // best-effort once the store write has committed.
        self.remove_legacy_config_password_best_effort();
        Ok(())
    }

    // -- credentials ----------------------------------------------------------

    /// Authenticate a `cred_<id>.<secret>` token: lookup by id, SHA-256
    /// the secret, constant-time compare. Revoked credential/principal
    /// denies.
    pub fn authenticate_credential(&self, token: &str) -> AuthResult<Authenticated> {
        let (id, secret) = split_token(token).ok_or(AuthError::InvalidCredential)?;
        self.read_store(|store| {
            let cred = store
                .credentials
                .iter()
                .find(|c| c.id == id && c.revoked_at.is_none())
                .ok_or(AuthError::InvalidCredential)?;
            if !secret_matches(secret, &cred.token_hash) {
                return Err(AuthError::InvalidCredential);
            }
            let principal = store
                .principals
                .iter()
                .find(|p| p.id == cred.principal_id && p.revoked_at.is_none())
                .ok_or(AuthError::InvalidCredential)?;
            Ok(Authenticated {
                principal_id: Some(principal.id.clone()),
                credential_id: Some(cred.id.clone()),
                permissions: principal.permissions.clone(),
                kind: "credential",
                principal_kind: Some(principal.kind),
                external_subject: principal.external_subject.clone(),
                password_epoch_digest: None,
                local_credential_hash: None,
            })
        })?
    }

    /// Revalidate a credential identity at admission time,
    /// against a freshly reloaded store. Authentication runs
    /// on a blocking thread and admission happens after it
    /// returns; a revocation (or grant change) landing in
    /// that window targets a session that is not admitted
    /// yet, so neither the synchronous RPC revoke eviction
    /// nor the periodic revalidation tick can see it — the
    /// stale proof would admit and live until the next tick.
    /// Owner identities (no principal/credential row) pass
    /// through unchanged; their rotation races are covered
    /// by the password epoch / local credential checks.
    /// Permissions must still match exactly (as a set): a
    /// grant change mid-hello rejects the admission and the
    /// client re-hellos under current authority, rather
    /// than admitting on stale grants.
    pub fn revalidate_authenticated(&self, who: &Authenticated) -> AuthResult<Authenticated> {
        let (Some(principal_id), Some(credential_id)) = (&who.principal_id, &who.credential_id)
        else {
            // A half-populated identity is not an owner
            // identity; fail closed instead of admitting a
            // credential session with no row to revalidate.
            if who.principal_id.is_some() || who.credential_id.is_some() {
                return Err(AuthError::InvalidCredential);
            }
            return Ok(who.clone());
        };
        self.read_store(|store| {
            let cred = store
                .credentials
                .iter()
                .find(|c| &c.id == credential_id && c.revoked_at.is_none())
                .ok_or(AuthError::InvalidCredential)?;
            if &cred.principal_id != principal_id {
                return Err(AuthError::InvalidCredential);
            }
            let principal = store
                .principals
                .iter()
                .find(|p| &p.id == principal_id && p.revoked_at.is_none())
                .ok_or(AuthError::InvalidCredential)?;
            let live: HashSet<&str> = principal.permissions.iter().map(String::as_str).collect();
            let proved: HashSet<&str> = who.permissions.iter().map(String::as_str).collect();
            if live != proved
                || principal.permissions.len() != who.permissions.len()
                || who.principal_kind != Some(principal.kind)
                || who.external_subject != principal.external_subject
            {
                return Err(AuthError::InvalidCredential);
            }
            Ok(Authenticated {
                principal_id: Some(principal.id.clone()),
                credential_id: Some(cred.id.clone()),
                permissions: principal.permissions.clone(),
                kind: who.kind,
                principal_kind: Some(principal.kind),
                external_subject: principal.external_subject.clone(),
                password_epoch_digest: None,
                local_credential_hash: None,
            })
        })?
    }

    /// Any live (unrevoked) credential on an unrevoked principal?
    /// Used by the non-loopback bind policy.
    pub fn has_live_credential(&self) -> bool {
        self.read_store(|store| {
            store.credentials.iter().any(|c| {
                c.revoked_at.is_none()
                    && store
                        .principals
                        .iter()
                        .any(|p| p.id == c.principal_id && p.revoked_at.is_none())
            })
        })
        .unwrap_or(false)
    }

    /// Snapshot of live principal/credential ids for session
    /// revalidation: external writers (CLI revoke) mutate the store
    /// directly, so the daemon polls this to evict live sessions
    /// whose credential/principal is no longer live.
    pub fn live_ids(&self) -> AuthResult<(HashSet<String>, HashSet<String>)> {
        self.read_store(|store| {
            let principals: HashSet<String> = store
                .principals
                .iter()
                .filter(|p| p.revoked_at.is_none())
                .map(|p| p.id.clone())
                .collect();
            let credentials: HashSet<String> = store
                .credentials
                .iter()
                .filter(|c| c.revoked_at.is_none() && principals.contains(&c.principal_id))
                .map(|c| c.id.clone())
                .collect();
            (principals, credentials)
        })
    }

    /// Kind of a stored principal, for the service-principal
    /// revoke guard. `Ok(None)` is a genuinely absent row; a
    /// store load error stays an `Err` so the guard fails
    /// closed instead of reading "not a service principal"
    /// off a corrupt/unreadable store and letting the revoke
    /// through.
    pub fn principal_kind_of(&self, id: &str) -> AuthResult<Option<PrincipalKind>> {
        self.read_store(|s| s.principals.iter().find(|p| p.id == id).map(|p| p.kind))
    }

    /// Owning principal + kind of a stored credential, for
    /// the service-principal revoke guard. Same fail-closed
    /// contract as [`Self::principal_kind_of`].
    pub fn credential_owner(&self, id: &str) -> AuthResult<Option<(String, PrincipalKind)>> {
        self.read_store(|s| {
            let cred = s.credentials.iter().find(|c| c.id == id)?;
            let principal = s.principals.iter().find(|p| p.id == cred.principal_id)?;
            Some((principal.id.clone(), principal.kind))
        })
    }

    // -- pairing --------------------------------------------------------------

    /// Create a pairing invitation. `requested` must be a subset of the
    /// issuer's permissions (a delegating principal grants only authority
    /// it holds); `None` selects the viewer preset (the RPC default —
    /// the local CLI passes the owner preset explicitly). An explicitly
    /// empty `Some(vec![])` is rejected: it is almost certainly a client
    /// bug (e.g. a filtered list), and minting a live credential for a
    /// principal that can do nothing helps no one; omission is how a
    /// caller asks for the default. TTL is clamped to
    /// [`MAX_INVITATION_TTL_SECS`]; a non-positive TTL creates an
    /// already-expired invitation (callers validate user input).
    pub fn create_invitation(
        &self,
        issuer_permissions: &[String],
        requested: Option<Vec<String>>,
        ttl_secs: i64,
        label: Option<String>,
    ) -> AuthResult<CreatedInvitation> {
        self.create_invitation_typed(
            issuer_permissions,
            requested,
            ttl_secs,
            label,
            PrincipalKind::Device,
            None,
        )
    }

    /// Create a pairing invitation for a typed principal. The kind and
    /// external subject are fixed at issuance and carried onto the
    /// principal at redeem; a service principal is how a Hub-like
    /// service holds `hub.execute` without any Hub relationship
    /// existing (docs/hub.md). No uniqueness is enforced on the
    /// subject: lookup-by-subject semantics are not settled.
    pub fn create_invitation_typed(
        &self,
        issuer_permissions: &[String],
        requested: Option<Vec<String>>,
        ttl_secs: i64,
        label: Option<String>,
        kind: PrincipalKind,
        external_subject: Option<String>,
    ) -> AuthResult<CreatedInvitation> {
        self.create_invitation_from_issuer(
            None,
            issuer_permissions,
            requested,
            ttl_secs,
            label,
            kind,
            external_subject,
        )
    }

    /// Like [`Self::create_invitation_typed`], binding the
    /// invitation to the issuing principal so redeem can
    /// recheck the issuer still exists, is not revoked, and
    /// still holds every granted permission. No session
    /// binding: the RPC path uses the guarded variant with an
    /// [`IssuerBinding`]; this shape is the grandfathered
    /// one (principal recheck only).
    #[allow(clippy::too_many_arguments)]
    pub fn create_invitation_from_issuer(
        &self,
        issuer_principal_id: Option<String>,
        issuer_permissions: &[String],
        requested: Option<Vec<String>>,
        ttl_secs: i64,
        label: Option<String>,
        kind: PrincipalKind,
        external_subject: Option<String>,
    ) -> AuthResult<CreatedInvitation> {
        self.create_invitation_from_issuer_guarded(
            issuer_principal_id,
            issuer_permissions,
            requested,
            ttl_secs,
            label,
            kind,
            external_subject,
            None,
            None,
        )
    }

    /// `create_invitation_from_issuer` with the issuing
    /// session's authority rechecked at commit (see
    /// [`CommitAuthority`]): an issuer revoked while the
    /// mint waited on the store flock mints nothing.
    /// `issuer_binding` is the issuing session's authority
    /// snapshot (RPC rows always carry one, owner sessions
    /// included); `None` is the CLI/grandfathered shape.
    #[allow(clippy::too_many_arguments)]
    pub fn create_invitation_from_issuer_guarded(
        &self,
        issuer_principal_id: Option<String>,
        issuer_permissions: &[String],
        requested: Option<Vec<String>>,
        ttl_secs: i64,
        label: Option<String>,
        kind: PrincipalKind,
        external_subject: Option<String>,
        issuer_binding: Option<IssuerBinding>,
        authority: Option<&CommitAuthority>,
    ) -> AuthResult<CreatedInvitation> {
        self.create_invitation_from_issuer_gated(
            issuer_principal_id,
            issuer_permissions,
            requested,
            ttl_secs,
            label,
            kind,
            external_subject,
            issuer_binding,
            authority,
            None,
        )
    }

    /// `create_invitation_from_issuer_guarded` with the
    /// commit gate claimed inside the store closure: a
    /// handler aborted while the mint queued on the flock
    /// mints nothing, instead of orphaning a live invitation
    /// whose code was never delivered.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_invitation_from_issuer_gated(
        &self,
        issuer_principal_id: Option<String>,
        issuer_permissions: &[String],
        requested: Option<Vec<String>>,
        ttl_secs: i64,
        label: Option<String>,
        kind: PrincipalKind,
        external_subject: Option<String>,
        issuer_binding: Option<IssuerBinding>,
        authority: Option<&CommitAuthority>,
        gate: Option<&Arc<CommitGate>>,
    ) -> AuthResult<CreatedInvitation> {
        if issuer_binding
            .as_ref()
            .is_some_and(|binding| !binding.is_well_formed())
        {
            // A session whose authority cannot be bound must
            // not mint an unbound (grandfathered-looking) row.
            return Err(AuthError::AuthorityChanged);
        }
        let external_subject = external_subject
            .as_deref()
            .map(validate_external_subject)
            .transpose()?;
        let label = validate_label(label)?;
        if matches!(&requested, Some(perms) if perms.is_empty()) {
            return Err(AuthError::EmptyPermissions);
        }
        let permissions =
            validate_permissions(&requested.unwrap_or_else(default_pairing_permissions))?;
        let issuer: HashSet<&str> = issuer_permissions.iter().map(|s| s.as_str()).collect();
        let missing: Vec<String> = permissions
            .iter()
            .filter(|p| !issuer.contains(p.as_str()))
            .cloned()
            .collect();
        if !missing.is_empty() {
            return Err(AuthError::PermissionDenied(missing));
        }
        let ttl = ttl_secs.min(MAX_INVITATION_TTL_SECS);
        let secret = generate_token()?;
        // The id is minted inside the store lock against the
        // current rows, regenerating on collision. `now` is
        // read inside the closure too: the TTL runs from the
        // commit, not from before a flock wait that could
        // eat most of it (or leave a born-expired code).
        let (id, expires_at) = self.with_store_gated(authority, gate, |store| {
            let now = now_secs();
            let expires_at = now + ttl;
            prune_invitations(store, now);
            let live = store
                .invitations
                .iter()
                .filter(|i| i.used_at.is_none() && now < i.expires_at)
                .count();
            if live >= MAX_LIVE_INVITATIONS {
                return Err(AuthError::TooManyInvitations);
            }
            let id = generate_unique_id("pair", |candidate| {
                store.invitations.iter().any(|i| i.id == candidate)
            })?;
            store.invitations.push(Invitation {
                id: id.clone(),
                kind,
                external_subject,
                code_hash: hash_secret(&secret),
                permissions: permissions.clone(),
                issuer_principal_id,
                issuer_binding,
                label,
                created_at: now,
                expires_at,
                used_at: None,
                used_by_principal_id: None,
                extra: Default::default(),
            });
            Ok(((id, expires_at), true))
        })?;
        Ok(CreatedInvitation {
            code: format!("{id}.{secret}"),
            invitation_id: id,
            permissions,
            expires_at,
        })
    }

    /// Redeem a pairing code: single-use, expiring. Creates the principal
    /// and its first credential; the token is returned exactly once.
    /// Assumes the daemon requires auth, so an invitation bound
    /// to the unsafe auth-disabled mode (`none`) refuses; the
    /// RPC path passes its actual mode via
    /// [`Self::redeem_invitation_with_auth_required`].
    pub fn redeem_invitation(&self, code: &str) -> AuthResult<RedeemedInvitation> {
        self.redeem_invitation_with_auth_required(code, true)
    }

    /// `redeem_invitation` with the daemon's admission mode:
    /// a `none`-bound invitation (minted while auth was
    /// disabled) redeems only while auth is still disabled —
    /// enabling auth must not leave a pre-auth owner code live.
    pub fn redeem_invitation_with_auth_required(
        &self,
        code: &str,
        auth_required: bool,
    ) -> AuthResult<RedeemedInvitation> {
        self.redeem_invitation_gated(code, auth_required, None, None)
    }

    /// `redeem_invitation_with_auth_required` with the
    /// session-epoch authority and commit gate checked
    /// inside the store closure: a redeem queued on the
    /// flock whose handler was aborted (gate cancelled) or
    /// whose session was evicted/disconnected (epoch moved —
    /// redeem is pre-admission, so eviction cannot abort the
    /// handler itself) consumes nothing and mints no
    /// credential whose token would never be delivered.
    /// Expiry `now` is read inside the closure, so a code
    /// that expires during the flock wait refuses instead of
    /// redeeming on a stale pre-wait timestamp.
    pub(crate) fn redeem_invitation_gated(
        &self,
        code: &str,
        auth_required: bool,
        authority: Option<&CommitAuthority>,
        gate: Option<&Arc<CommitGate>>,
    ) -> AuthResult<RedeemedInvitation> {
        let (id, secret) = split_token(code).ok_or(AuthError::InvalidCredential)?;
        self.with_store_gated(authority, gate, |store| {
            let now = now_secs();
            let idx = store
                .invitations
                .iter()
                .position(|i| i.id == id)
                .ok_or(AuthError::InvalidCredential)?;
            let invitation = &store.invitations[idx];
            if !secret_matches(secret, &invitation.code_hash) {
                return Err(AuthError::InvalidCredential);
            }
            if invitation.used_at.is_some() {
                return Err(AuthError::InvitationUsed);
            }
            if now >= invitation.expires_at {
                return Err(AuthError::InvitationExpired);
            }
            if let Some(binding) = &invitation.issuer_binding {
                // The issuing authority must still be the
                // current one, rechecked under the store
                // flock so a rotation/revoke that committed
                // before this redeem cannot be overrun by it.
                // CLI/legacy rows carry no binding and are
                // grandfathered to expiry.
                if !binding.is_well_formed() {
                    return Err(AuthError::InvalidCredential);
                }
                let live = match binding.kind.as_str() {
                    // Epoch digest captured from the session's
                    // proof, compared to the epoch current at
                    // redeem: rotation/clear (store, legacy,
                    // or env across a restart) moves it.
                    "password" => {
                        binding.password_epoch_digest.is_some()
                            && binding.password_epoch_digest == self.password_epoch_digest()
                    }
                    // This run's token: a restart writes a
                    // fresh local credential, so a code minted
                    // under the previous run dies with it.
                    "localCredential" => {
                        binding.local_credential_hash.is_some()
                            && binding.local_credential_hash == self.current_local_credential_hash()
                    }
                    "none" => !auth_required,
                    "credential" => {
                        let credential_id = binding
                            .issuer_credential_id
                            .as_deref()
                            .ok_or(AuthError::InvalidCredential)?;
                        // The exact issuing credential, still
                        // live and still on the issuing
                        // principal: revoking it (another
                        // credential of the same principal
                        // surviving) cuts off its invitations.
                        invitation
                            .issuer_principal_id
                            .as_deref()
                            .is_some_and(|issuer_id| {
                                store.credentials.iter().any(|c| {
                                    c.id == credential_id
                                        && c.principal_id == issuer_id
                                        && c.revoked_at.is_none()
                                })
                            })
                    }
                    _ => false,
                };
                if !live {
                    return Err(AuthError::InvalidCredential);
                }
            }
            if let Some(issuer_id) = &invitation.issuer_principal_id {
                // Delegated authority is rechecked at redeem,
                // not just mint: the issuer must still exist,
                // not be revoked, and still hold every grant
                // the invitation carries.
                let issuer = store
                    .principals
                    .iter()
                    .find(|p| &p.id == issuer_id && p.revoked_at.is_none())
                    .ok_or(AuthError::InvalidCredential)?;
                let missing: Vec<String> = invitation
                    .permissions
                    .iter()
                    .filter(|perm| !issuer.permissions.contains(perm))
                    .cloned()
                    .collect();
                if !missing.is_empty() {
                    return Err(AuthError::PermissionDenied(missing));
                }
            }
            if store.principals.len() >= MAX_PRINCIPALS
                || store.credentials.len() >= MAX_CREDENTIALS
            {
                // Fail before consuming the invitation: the code
                // stays redeemable if the operator cleans up.
                return Err(AuthError::TooManyPrincipals);
            }
            let permissions = invitation.permissions.clone();
            // A legacy store may hold an oversized label from
            // before the cap; never propagate it to the principal.
            let label = validate_label(invitation.label.clone()).unwrap_or(None);
            let kind = invitation.kind;
            // Re-validate like the label: a legacy/hand-edited
            // store may hold an oversized/control-char subject
            // from before the cap; never propagate it to the
            // principal (drop to None, redeem still succeeds).
            let external_subject = invitation
                .external_subject
                .clone()
                .and_then(|subject| validate_external_subject(&subject).ok());
            let principal_id = generate_unique_id("prin", |candidate| {
                store.principals.iter().any(|p| p.id == candidate)
            })?;
            let credential_id = generate_unique_id("cred", |candidate| {
                store.credentials.iter().any(|c| c.id == candidate)
            })?;
            let token_secret = generate_token()?;
            store.principals.push(Principal {
                id: principal_id.clone(),
                kind,
                external_subject,
                label: label.clone(),
                permissions: permissions.clone(),
                created_at: now,
                revoked_at: None,
                extra: Default::default(),
            });
            store.credentials.push(Credential {
                id: credential_id.clone(),
                principal_id: principal_id.clone(),
                token_hash: hash_secret(&token_secret),
                label,
                created_at: now,
                revoked_at: None,
                extra: Default::default(),
            });
            let invitation = &mut store.invitations[idx];
            invitation.used_at = Some(now);
            invitation.used_by_principal_id = Some(principal_id.clone());
            Ok((
                RedeemedInvitation {
                    token: format!("{credential_id}.{token_secret}"),
                    principal_id,
                    credential_id,
                    permissions,
                },
                true,
            ))
        })
    }

    // -- revocation / listing ---------------------------------------------------

    /// Revoke one credential. Returns false when unknown/already revoked.
    pub fn revoke_credential(&self, credential_id: &str) -> AuthResult<bool> {
        self.revoke_credential_guarded(credential_id, None)
    }

    /// `revoke_credential` with the issuing session's
    /// authority rechecked at commit (see
    /// [`CommitAuthority`]).
    pub fn revoke_credential_guarded(
        &self,
        credential_id: &str,
        authority: Option<&CommitAuthority>,
    ) -> AuthResult<bool> {
        self.revoke_credential_gated(credential_id, authority, None)
    }

    /// `revoke_credential_guarded` plus a commit gate
    /// claimed inside the store flock (see
    /// `with_store_gated`): the daemon runs revoke +
    /// response + session eviction as one detached unit,
    /// so aborting the handler while queued on the flock
    /// revokes nothing, and aborting after the claim still
    /// evicts instead of leaving the revoked credential's
    /// sessions live until the revalidation tick. The gate
    /// claims even for an unknown/already-revoked id, as
    /// the eviction decision rides on this result.
    pub(crate) fn revoke_credential_gated(
        &self,
        credential_id: &str,
        authority: Option<&CommitAuthority>,
        gate: Option<&Arc<CommitGate>>,
    ) -> AuthResult<bool> {
        let now = now_secs();
        self.with_store_gated(authority, gate, |store| {
            let found = match store
                .credentials
                .iter_mut()
                .find(|c| c.id == credential_id && c.revoked_at.is_none())
            {
                Some(cred) => {
                    cred.revoked_at = Some(now);
                    true
                }
                None => false,
            };
            if found {
                // Live invitations this credential minted die
                // with it, the same as principal revocation:
                // redeem's binding recheck is the backstop for
                // a revoke landing outside this store write,
                // expiring here makes the cutoff durable and
                // answers `invitation_expired`. Legacy rows
                // with no binding cannot name their credential
                // and stay grandfathered to expiry.
                for invitation in store.invitations.iter_mut().filter(|i| {
                    i.used_at.is_none()
                        && i.issuer_binding
                            .as_ref()
                            .and_then(|b| b.issuer_credential_id.as_deref())
                            == Some(credential_id)
                }) {
                    invitation.expires_at = invitation.expires_at.min(now);
                }
            }
            Ok((found, found))
        })
    }

    /// Revoke a principal and all its credentials.
    pub fn revoke_principal(&self, principal_id: &str) -> AuthResult<bool> {
        self.revoke_principal_guarded(principal_id, None)
    }

    /// `revoke_principal` with the issuing session's
    /// authority rechecked at commit (see
    /// [`CommitAuthority`]).
    pub fn revoke_principal_guarded(
        &self,
        principal_id: &str,
        authority: Option<&CommitAuthority>,
    ) -> AuthResult<bool> {
        self.revoke_principal_gated(principal_id, authority, None)
    }

    /// `revoke_principal_guarded` plus a commit gate, as in
    /// [`Self::revoke_credential_gated`].
    pub(crate) fn revoke_principal_gated(
        &self,
        principal_id: &str,
        authority: Option<&CommitAuthority>,
        gate: Option<&Arc<CommitGate>>,
    ) -> AuthResult<bool> {
        let now = now_secs();
        self.with_store_gated(authority, gate, |store| {
            let found = match store
                .principals
                .iter_mut()
                .find(|p| p.id == principal_id && p.revoked_at.is_none())
            {
                Some(principal) => {
                    principal.revoked_at = Some(now);
                    true
                }
                None => false,
            };
            if found {
                for cred in store
                    .credentials
                    .iter_mut()
                    .filter(|c| c.principal_id == principal_id && c.revoked_at.is_none())
                {
                    cred.revoked_at = Some(now);
                }
                // Live invitations this principal minted die
                // with it: revocation cuts off delegated
                // access, not just existing credentials.
                for invitation in store.invitations.iter_mut().filter(|i| {
                    i.used_at.is_none() && i.issuer_principal_id.as_deref() == Some(principal_id)
                }) {
                    invitation.expires_at = invitation.expires_at.min(now);
                }
            }
            Ok((found, found))
        })
    }

    pub fn list_principals(&self) -> AuthResult<Vec<PrincipalView>> {
        let mut views = Vec::new();
        self.visit_principal_views(|view| {
            views.push(view);
            true
        })?;
        Ok(views)
    }

    /// Visit principal views one at a time, stopping when
    /// `visit` returns false. The credential index borrows
    /// the store, so an early stop (a bounded list response
    /// that cannot queue) never clones views for principals
    /// past the stop point.
    pub fn visit_principal_views(
        &self,
        mut visit: impl FnMut(PrincipalView) -> bool,
    ) -> AuthResult<()> {
        self.read_store(|store| {
            let mut by_principal: std::collections::HashMap<&str, Vec<&Credential>> =
                std::collections::HashMap::new();
            for c in &store.credentials {
                by_principal
                    .entry(c.principal_id.as_str())
                    .or_default()
                    .push(c);
            }
            for p in &store.principals {
                let view = PrincipalView {
                    id: p.id.clone(),
                    kind: p.kind,
                    external_subject: p.external_subject.clone(),
                    label: p.label.clone(),
                    permissions: p.permissions.clone(),
                    created_at: p.created_at,
                    revoked_at: p.revoked_at,
                    credentials: by_principal
                        .get(p.id.as_str())
                        .map(|creds| {
                            creds
                                .iter()
                                .map(|c| CredentialView {
                                    id: c.id.clone(),
                                    label: c.label.clone(),
                                    created_at: c.created_at,
                                    revoked_at: c.revoked_at,
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                };
                if !visit(view) {
                    break;
                }
            }
        })
    }
}

/// Is this bind host loopback-only? `localhost`, `*.localhost`, or a
/// loopback IP literal. `0.0.0.0` / `::` / any other hostname is not.
pub fn is_loopback_host(host: &str) -> bool {
    let host = host.trim().trim_start_matches('[').trim_end_matches(']');
    if host.eq_ignore_ascii_case("localhost") || host.to_ascii_lowercase().ends_with(".localhost") {
        return true;
    }
    match host.parse::<std::net::IpAddr>() {
        // Same resolved-address classification as the bound-address
        // gate, so `::ffff:127.0.0.1` agrees in both places.
        Ok(ip) => agents_host::loopback::is_loopback_ip(ip),
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manager() -> (AuthManager, tempfile::TempDir) {
        let home = tempfile::tempdir().unwrap();
        (AuthManager::new(home.path().to_path_buf(), None), home)
    }

    /// Condition-wait until a spawned mutation is queued
    /// on the store flock: its gated-store entry landed
    /// (past `baseline`, captured before the spawn) and it
    /// holds `store_lock` (failed try_lock). Replaces the
    /// fixed sleeps that guessed the mutation had reached
    /// the flock wait — under load the guess either fired
    /// before the thread was scheduled (revocation landed
    /// before the queue, testing nothing) or wasted the
    /// window. Poll to a generous deadline instead.
    fn wait_store_queued(auth: &AuthManager, baseline: u64, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if auth.gated_store_entries() > baseline && auth.store_lock_held() {
                return;
            }
            assert!(Instant::now() < deadline, "{what}: mutation never queued");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Condition-wait for a limiter's waiting counter: a
    /// fixed sleep before asserting it flakes under load
    /// when the spawned waiter has not been scheduled yet
    /// (or the process was starved past the sleep). Poll
    /// to a generous deadline instead; the counter value
    /// asserted is unchanged.
    async fn wait_for_waiting(limiter: &AttemptLimiter, expected: usize, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let waiting = limiter.waiting.load(Ordering::SeqCst);
            if waiting == expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{what}: waiting={waiting}, expected {expected}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Condition-wait for a limiter to enter a backoff
    /// sleep (see `wait_for_waiting` for why not a fixed
    /// sleep).
    async fn wait_for_backoff_sleeps(limiter: &AttemptLimiter, expected: usize, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let sleeps = limiter.backoff_sleeps.load(Ordering::SeqCst);
            if sleeps >= expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{what}: backoff_sleeps={sleeps}, expected {expected}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[test]
    fn unknown_auth_fields_preserved_and_newer_version_refused() {
        let (auth, home) = manager();
        let path = home.path().join("daemon-auth.json");
        std::fs::write(
            &path,
            r#"{"version":1,"futureSection":{"x":1},"principals":[{"id":"p1","permissions":[],"createdAt":0,"futureFlag":true}],"credentials":[],"invitations":[]}"#,
        )
        .unwrap();
        // A save through with_store preserves unknown fields.
        auth.with_store(|_store| Ok(((), true))).unwrap();
        let saved: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(saved["futureSection"], serde_json::json!({"x": 1}));
        assert_eq!(saved["principals"][0]["futureFlag"], true);
        // Newer version: load and save both refuse, file intact.
        std::fs::write(&path, r#"{"version":2,"principals":[]}"#).unwrap();
        assert!(auth.load_store().is_err());
        assert!(auth.with_store(|_store| Ok(((), true))).is_err());
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            r#"{"version":2,"principals":[]}"#
        );
    }

    #[test]
    fn duplicate_auth_ids_fail_closed_and_generation_regenerates() {
        let (auth, home) = manager();
        let path = home.path().join("daemon-auth.json");
        // Each duplicated id kind refuses load and with_store,
        // leaving the file intact.
        for store in [
            r#"{"version":1,"principals":[{"id":"p1","permissions":[],"createdAt":0},{"id":"p1","permissions":[],"createdAt":0}]}"#,
            r#"{"version":1,"credentials":[{"id":"c1","principalId":"p1","tokenHash":"h","createdAt":0},{"id":"c1","principalId":"p2","tokenHash":"h","createdAt":0}]}"#,
            r#"{"version":1,"invitations":[{"id":"i1","codeHash":"h","permissions":[],"createdAt":0,"expiresAt":1},{"id":"i1","codeHash":"h","permissions":[],"createdAt":0,"expiresAt":1}]}"#,
        ] {
            std::fs::write(&path, store).unwrap();
            assert!(auth.load_store().is_err(), "{store}");
            assert!(auth.with_store(|_store| Ok(((), true))).is_err(), "{store}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), store);
        }
        // Generation regenerates past collisions, bounded.
        let mut candidates = ["pair_dup", "pair_dup", "pair_fresh"].into_iter();
        let id = generate_unique_id_with(
            || Ok(candidates.next().unwrap().to_string()),
            |candidate| candidate == "pair_dup",
        )
        .unwrap();
        assert_eq!(id, "pair_fresh");
        assert!(generate_unique_id_with(
            || Ok("pair_dup".to_string()),
            |candidate| candidate == "pair_dup",
        )
        .is_err());
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_leak_waiting_slot() {
        let limiter = Arc::new(AttemptLimiter::new());
        let _p1 = limiter.acquire().await.unwrap();
        let _p2 = limiter.acquire().await.unwrap();
        let queued = {
            let limiter = limiter.clone();
            tokio::spawn(async move { limiter.acquire().await.map(|_| ()) })
        };
        // Let the third caller queue, then cancel it. The
        // queued state is stable (both permits held), so
        // condition-wait for it instead of sleeping a fixed
        // 50ms that load can outrun.
        wait_for_waiting(&limiter, 1, "third caller never queued").await;
        assert_eq!(limiter.waiting.load(Ordering::SeqCst), 1);
        queued.abort();
        assert!(queued.await.unwrap_err().is_cancelled());
        wait_for_waiting(&limiter, 0, "cancelled waiter leaked its slot").await;
        assert_eq!(limiter.waiting.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn backoff_sleep_holds_no_permit_password_and_pairing() {
        // The permit is held only during the verify: while an
        // attempt sleeps out its failure backoff, both verify
        // slots stay free (a success clearing the backoff, or
        // an unrelated attempt, is not stalled behind sleeping
        // attackers). Applies to both limiters — password and
        // pairing share AttemptLimiter.
        let (auth, _home) = manager();
        let auth = Arc::new(auth);
        // FREE_FAILURES + 1 failures => 1s backoff: a wider
        // window for the sleepers to be observed mid-sleep
        // under load than the 500ms minimum. Anchor the
        // elapsed proof before recording the failures, not
        // at task start: a late-scheduled sleeper only
        // sleeps the remainder, so its own elapsed shrinks
        // below any fixed bound even though the backoff
        // deadline was honoured.
        let started = Instant::now();
        for limiter in [&auth.password_limiter, &auth.pairing_limiter] {
            for _ in 0..=FREE_FAILURES {
                limiter.record_failure();
            }
        }
        // Spawn one acquire per limiter; both sleep ~1s.
        let mut sleeping = Vec::new();
        for pairing in [false, true] {
            let auth = auth.clone();
            sleeping.push(tokio::spawn(async move {
                let limiter = if pairing {
                    &auth.pairing_limiter
                } else {
                    &auth.password_limiter
                };
                let permit = limiter.acquire().await.expect("not throttled");
                drop(permit);
            }));
        }
        for limiter in [&auth.password_limiter, &auth.pairing_limiter] {
            wait_for_waiting(limiter, 1, "backoff sleeper never queued").await;
        }
        for limiter in [&auth.password_limiter, &auth.pairing_limiter] {
            assert_eq!(
                limiter.semaphore.available_permits(),
                MAX_CONCURRENT_VERIFIES,
                "backoff sleep must not hold a verify permit"
            );
            assert_eq!(limiter.waiting.load(Ordering::SeqCst), 1);
        }
        // Backoff still enforced: the sleepers waited it out.
        for task in sleeping {
            tokio::time::timeout(Duration::from_secs(30), task)
                .await
                .expect("sleeper settles")
                .unwrap();
        }
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "backoff delay applied: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn failure_during_backoff_pushes_deadline_without_holding_permit() {
        // A failure recorded while a caller sleeps/queues
        // pushes the deadline out: the caller re-sleeps
        // (permit dropped) instead of verifying at the old
        // deadline, so parallel sleepers cannot burst past
        // the backoff.
        let limiter = Arc::new(AttemptLimiter::new());
        // FREE_FAILURES + 1 failures => 1s backoff. Anchor
        // the elapsed proof before recording them, not at
        // task start: a late-scheduled waiter only sleeps
        // the remainder, so its own elapsed shrinks below
        // any fixed bound even though both deadlines were
        // honoured.
        let started = Instant::now();
        for _ in 0..=FREE_FAILURES {
            limiter.record_failure();
        }
        let old_deadline = Instant::now() + Duration::from_secs(1);
        let waiter = {
            let limiter = limiter.clone();
            tokio::spawn(async move {
                let permit = limiter.acquire().await.expect("not throttled");
                drop(permit);
            })
        };
        // Once the waiter is sleeping out the old deadline
        // (condition-wait on the sleep counter, not a fixed
        // sleep that load can outrun past that deadline, and
        // not just the waiting counter, which would let the
        // push land before the waiter computed its sleep)
        // another failure lands well before the deadline:
        // one more failure => 2s from it.
        wait_for_waiting(&limiter, 1, "waiter never queued").await;
        wait_for_backoff_sleeps(&limiter, 1, "waiter never entered backoff sleep").await;
        assert_eq!(
            limiter.semaphore.available_permits(),
            MAX_CONCURRENT_VERIFIES,
            "backoff sleep must not hold a verify permit"
        );
        limiter.record_failure();
        // Observe past the old deadline: the waiter must
        // still be re-sleeping, holding no permit. Sleeping
        // until the anchored deadline (not a fixed duration
        // from now) keeps this observation valid however
        // long the condition-wait above took.
        tokio::time::sleep(
            (old_deadline + Duration::from_millis(100)).saturating_duration_since(Instant::now()),
        )
        .await;
        assert!(!waiter.is_finished(), "old deadline must not release it");
        assert_eq!(limiter.waiting.load(Ordering::SeqCst), 1);
        assert_eq!(
            limiter.semaphore.available_permits(),
            MAX_CONCURRENT_VERIFIES,
            "re-sleep must not hold a verify permit"
        );
        tokio::time::timeout(Duration::from_secs(30), waiter)
            .await
            .expect("waiter settles")
            .unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(1_900),
            "pushed deadline applied: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn backoff_sleepers_count_against_queue_bound() {
        // Sleeping before the permit must not become an
        // unbounded queue: sleepers count against
        // MAX_QUEUED_VERIFIES and the next caller throttles.
        let limiter = Arc::new(AttemptLimiter::new());
        // Longest backoff (capped 5s): the sleepers are
        // aborted below, so the wide window costs no wall
        // time and gives all MAX_QUEUED_VERIFIES spawns
        // room to queue under load before it expires.
        for _ in 0..FREE_FAILURES + 4 {
            limiter.record_failure();
        }
        let mut sleepers = Vec::new();
        for _ in 0..MAX_QUEUED_VERIFIES {
            let limiter = limiter.clone();
            sleepers.push(tokio::spawn(
                async move { limiter.acquire().await.map(|_| ()) },
            ));
        }
        wait_for_waiting(
            &limiter,
            MAX_QUEUED_VERIFIES,
            "sleepers never filled the queue",
        )
        .await;
        assert_eq!(limiter.waiting.load(Ordering::SeqCst), MAX_QUEUED_VERIFIES);
        assert_eq!(
            limiter.semaphore.available_permits(),
            MAX_CONCURRENT_VERIFIES
        );
        assert!(limiter.acquire().await.is_err(), "queue full throttles");
        for task in sleepers {
            task.abort();
            let _ = task.await;
        }
        wait_for_waiting(&limiter, 0, "aborted sleepers leaked their slots").await;
        assert_eq!(limiter.waiting.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn wait_deadline_expires_backoff_sleep_as_throttled_and_releases_slot() {
        // Pre-admission wait bound: a hello whose remaining
        // deadline is shorter than the failure backoff
        // throttles at the deadline (the queue-full signal,
        // close 1013) instead of sleeping the backoff out
        // past the hello timer, and its waiting slot releases.
        let limiter = AttemptLimiter::new();
        for _ in 0..FREE_FAILURES {
            limiter.record_failure();
        }
        // No elapsed upper bound: Err itself proves the
        // deadline fired, since an ignored deadline would
        // sleep out the 500ms backoff and then acquire Ok.
        // An upper bound only flakes when load starves the
        // process between the deadline and the wake. The
        // timeout merely bounds a hang if that regresses.
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            limiter.acquire_from(
                None,
                Some(tokio::time::Instant::now() + Duration::from_millis(50)),
            ),
        )
        .await
        .expect("deadline wait settles");
        assert!(result.is_err(), "deadline expiry throttles");
        assert_eq!(limiter.waiting.load(Ordering::SeqCst), 0);
        assert_eq!(
            limiter.semaphore.available_permits(),
            MAX_CONCURRENT_VERIFIES
        );
        // The slot really released: once the backoff clears a
        // fresh attempt acquires at once.
        limiter.record_success();
        let _permit = limiter.acquire().await.expect("not wedged");
    }

    #[tokio::test]
    async fn wait_deadline_expires_semaphore_queue_and_releases_slot() {
        // Same bound on the permit queue itself: both verify
        // slots held, a deadline-bound waiter throttles at its
        // deadline instead of queueing until a slot frees.
        let limiter = AttemptLimiter::new();
        let _p1 = limiter.acquire().await.unwrap();
        let _p2 = limiter.acquire().await.unwrap();
        // No elapsed upper bound: Err itself proves the
        // deadline fired, since an ignored deadline would
        // queue until a permit frees and none does. An
        // upper bound only flakes when load starves the
        // process between the deadline and the wake. The
        // timeout merely bounds that hang if it regresses.
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            limiter.acquire_from(
                None,
                Some(tokio::time::Instant::now() + Duration::from_millis(50)),
            ),
        )
        .await
        .expect("deadline wait settles");
        assert!(result.is_err(), "deadline expiry throttles");
        assert_eq!(limiter.waiting.load(Ordering::SeqCst), 0);
        drop(_p1);
        drop(_p2);
        let _permit = limiter.acquire().await.expect("not wedged");
    }

    #[test]
    fn constant_time_eq_cases() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(!constant_time_eq(b"", b"a"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn env_password_over_bcrypt_limit_still_verifies() {
        let dir = tempfile::tempdir().unwrap();
        let long = "x".repeat(MAX_PASSWORD_BYTES + 28);
        let auth = AuthManager::new(dir.path().to_path_buf(), Some(long.clone()));
        assert!(auth.password_configured());
        assert!(auth.verify_password(&long));
        assert!(!auth.verify_password(&"x".repeat(MAX_PASSWORD_BYTES + 27)));
        // Borrowed length pre-cap: only the env password's
        // exact length can match; without env, the bcrypt
        // bound decides.
        assert!(auth.password_candidate_len_could_match(long.len()));
        assert!(!auth.password_candidate_len_could_match(long.len() - 1));
        assert!(!auth.password_candidate_len_could_match(MAX_PASSWORD_BYTES));
        let stored = AuthManager::new(dir.path().to_path_buf(), None);
        assert!(stored.password_candidate_len_could_match(MAX_PASSWORD_BYTES));
        assert!(!stored.password_candidate_len_could_match(MAX_PASSWORD_BYTES + 1));
    }

    #[test]
    fn token_is_32_byte_base64url() {
        let token = generate_token().unwrap();
        assert_eq!(token.len(), 43); // 32 bytes, unpadded base64url
        assert!(token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'));
        assert_ne!(token, generate_token().unwrap());
    }

    #[test]
    fn base64url_fixed_vectors() {
        assert_eq!(base64url_encode(b""), "");
        assert_eq!(base64url_encode(b"f"), "Zg");
        assert_eq!(base64url_encode(b"fo"), "Zm8");
        assert_eq!(base64url_encode(b"foo"), "Zm9v");
        assert_eq!(base64url_encode(&[0xfb, 0xff, 0xfe]), "-__-");
    }

    #[test]
    fn loopback_host_classification() {
        for host in [
            "127.0.0.1",
            "127.0.1.5",
            "::1",
            "[::1]",
            "localhost",
            "foo.localhost",
        ] {
            assert!(is_loopback_host(host), "{host}");
        }
        for host in [
            "0.0.0.0",
            "::",
            "192.168.1.5",
            "example.com",
            "localhost.evil.com",
        ] {
            assert!(!is_loopback_host(host), "{host}");
        }
    }

    #[test]
    fn backoff_semantics() {
        assert_eq!(backoff_delay(2, None), Duration::ZERO);
        // 3 free failures, then 500ms doubling to the 5s cap.
        assert_eq!(
            backoff_delay(3, Some(Duration::ZERO)),
            Duration::from_millis(500)
        );
        assert_eq!(
            backoff_delay(4, Some(Duration::ZERO)),
            Duration::from_secs(1)
        );
        assert_eq!(
            backoff_delay(20, Some(Duration::ZERO)),
            Duration::from_secs(5)
        );
        // 60s without a failure resets.
        assert_eq!(
            backoff_delay(20, Some(Duration::from_secs(61))),
            Duration::ZERO
        );
    }

    #[test]
    fn pairing_single_use_subset_and_store_has_no_secrets() {
        let (auth, home) = manager();
        let owner = owner_permissions();
        // Issuer cannot grant what it does not hold, and the error
        // names exactly the missing permissions (not the held ones).
        let viewer = expand_preset("viewer").unwrap();
        let err = auth
            .create_invitation(&viewer, Some(owner.clone()), 600, None)
            .unwrap_err();
        assert!(matches!(err, AuthError::PermissionDenied(_)));
        let message = err.to_string();
        assert!(message.contains("access.manage"), "{message}");
        assert!(message.contains("subset"), "{message}");
        assert!(!message.contains("daemon.read"), "{message}");
        // Explicitly empty grant rejects (decision: omission is the
        // way to ask for the default; empty is a client bug, not a
        // request for a do-nothing principal).
        assert!(matches!(
            auth.create_invitation(&owner, Some(vec![]), 600, None),
            Err(AuthError::EmptyPermissions)
        ));
        // Omission still selects the viewer default.
        let defaulted = auth.create_invitation(&owner, None, 600, None).unwrap();
        assert_eq!(defaulted.permissions, viewer);
        // Invalid permission strings reject.
        assert!(matches!(
            auth.create_invitation(&owner, Some(vec!["bogus.perm".into()]), 600, None),
            Err(AuthError::InvalidPermission)
        ));

        let created = auth
            .create_invitation(&owner, Some(viewer.clone()), 600, Some("phone".into()))
            .unwrap();
        let redeemed = auth.redeem_invitation(&created.code).unwrap();
        assert_eq!(redeemed.permissions, viewer);
        // Single use.
        assert!(matches!(
            auth.redeem_invitation(&created.code),
            Err(AuthError::InvitationUsed)
        ));
        // Credential authenticates; wrong secret does not.
        let who = auth.authenticate_credential(&redeemed.token).unwrap();
        assert_eq!(
            who.principal_id.as_deref(),
            Some(redeemed.principal_id.as_str())
        );
        let forged = format!("{}.{}", redeemed.credential_id, generate_token().unwrap());
        assert!(auth.authenticate_credential(&forged).is_err());

        // Store holds hashes only: neither code secret nor token secret.
        let text = std::fs::read_to_string(home.path().join("daemon-auth.json")).unwrap();
        let code_secret = created.code.split_once('.').unwrap().1;
        let token_secret = redeemed.token.split_once('.').unwrap().1;
        assert!(!text.contains(code_secret));
        assert!(!text.contains(token_secret));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(home.path().join("daemon-auth.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn redeem_refuses_past_principal_cap_without_consuming_invitation() {
        let (auth, home) = manager();
        let owner = owner_permissions();
        let created = auth.create_invitation(&owner, None, 600, None).unwrap();
        // Seed a full store beside the live invitation.
        let mut store: AuthStore = serde_json::from_str(
            &std::fs::read_to_string(home.path().join("daemon-auth.json")).unwrap(),
        )
        .unwrap();
        store.principals = (0..MAX_PRINCIPALS)
            .map(|i| Principal {
                id: format!("prin_{i}"),
                kind: PrincipalKind::Device,
                external_subject: None,
                label: None,
                permissions: vec![],
                created_at: 0,
                revoked_at: Some(1),
                extra: Default::default(),
            })
            .collect();
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            auth.redeem_invitation(&created.code),
            Err(AuthError::TooManyPrincipals)
        ));
        // Not consumed: a retry hits the cap again, not `used`.
        assert!(matches!(
            auth.redeem_invitation(&created.code),
            Err(AuthError::TooManyPrincipals)
        ));
        assert_eq!(auth.list_principals().unwrap().len(), MAX_PRINCIPALS);
    }

    #[test]
    fn pairing_expiry_and_revocation() {
        let (auth, _home) = manager();
        let owner = owner_permissions();
        let expired = auth.create_invitation(&owner, None, -1, None).unwrap();
        assert!(matches!(
            auth.redeem_invitation(&expired.code),
            Err(AuthError::InvitationExpired)
        ));

        let created = auth.create_invitation(&owner, None, 600, None).unwrap();
        let redeemed = auth.redeem_invitation(&created.code).unwrap();
        assert!(auth.has_live_credential());
        assert!(auth.revoke_credential(&redeemed.credential_id).unwrap());
        assert!(auth.authenticate_credential(&redeemed.token).is_err());
        assert!(!auth.has_live_credential());

        let created = auth.create_invitation(&owner, None, 600, None).unwrap();
        let redeemed = auth.redeem_invitation(&created.code).unwrap();
        assert!(auth.revoke_principal(&redeemed.principal_id).unwrap());
        assert!(auth.authenticate_credential(&redeemed.token).is_err());
        let listed = auth.list_principals().unwrap();
        assert_eq!(listed.len(), 2);
        assert!(listed.iter().all(|p| p.credentials.len() == 1));
    }

    #[test]
    fn visit_principal_views_stops_early_and_matches_list() {
        let (auth, _home) = manager();
        let owner = owner_permissions();
        for _ in 0..3 {
            let created = auth.create_invitation(&owner, None, 600, None).unwrap();
            auth.redeem_invitation(&created.code).unwrap();
        }
        let mut visited = Vec::new();
        auth.visit_principal_views(|view| {
            visited.push(view.id);
            visited.len() < 2
        })
        .unwrap();
        assert_eq!(visited.len(), 2);
        let listed = auth.list_principals().unwrap();
        assert_eq!(listed.len(), 3);
        assert_eq!(visited[0], listed[0].id);
        assert_eq!(visited[1], listed[1].id);
    }

    #[test]
    fn pairing_invitation_dies_with_its_issuer() {
        let (auth, _home) = manager();
        let owner = owner_permissions();
        // Issuer principal A (owner grant) mints for a viewer.
        let issuer_invite = auth
            .create_invitation(&owner, Some(owner.clone()), 600, None)
            .unwrap();
        let issuer = auth.redeem_invitation(&issuer_invite.code).unwrap();
        let viewer = expand_preset("viewer").unwrap();
        let delegated = auth
            .create_invitation_from_issuer(
                Some(issuer.principal_id.clone()),
                &owner,
                Some(viewer.clone()),
                600,
                None,
                PrincipalKind::Device,
                None,
            )
            .unwrap();
        // Revoking the issuer expires its live invitations:
        // the code no longer redeems into a fresh principal.
        assert!(auth.revoke_principal(&issuer.principal_id).unwrap());
        assert!(auth.redeem_invitation(&delegated.code).is_err());
        // A CLI-issued (no issuer) invitation still redeems.
        let cli = auth
            .create_invitation(&owner, Some(viewer), 600, None)
            .unwrap();
        assert!(auth.redeem_invitation(&cli.code).is_ok());
        // Unknown issuer principal cannot delegate either.
        let orphan = auth
            .create_invitation_from_issuer(
                Some("prin_missing".into()),
                &owner,
                None,
                600,
                None,
                PrincipalKind::Device,
                None,
            )
            .unwrap();
        assert!(matches!(
            auth.redeem_invitation(&orphan.code),
            Err(AuthError::InvalidCredential)
        ));
    }

    fn mint_bound(
        auth: &AuthManager,
        issuer_principal_id: Option<String>,
        binding: IssuerBinding,
    ) -> CreatedInvitation {
        auth.create_invitation_from_issuer_guarded(
            issuer_principal_id,
            &owner_permissions(),
            None,
            600,
            None,
            PrincipalKind::Device,
            None,
            Some(binding),
            None,
        )
        .unwrap()
    }

    #[test]
    fn password_bound_invitation_dies_on_rotation_and_clear_cli_survives() {
        let (auth, home) = manager();
        let owner = owner_permissions();
        auth.set_password_hash(Some("hash-one".into())).unwrap();
        let rotated = mint_bound(
            &auth,
            None,
            IssuerBinding::password(auth.password_epoch_digest()),
        );
        let cli = auth.create_invitation(&owner, None, 600, None).unwrap();
        // Rotation moves the epoch: the owner-minted code no
        // longer redeems, the CLI code (filesystem trust, no
        // binding) still does.
        auth.set_password_hash(Some("hash-two".into())).unwrap();
        assert!(matches!(
            auth.redeem_invitation(&rotated.code),
            Err(AuthError::InvalidCredential)
        ));
        assert!(auth.redeem_invitation(&cli.code).is_ok());
        // A code bound to the current epoch redeems; clearing
        // the password kills the next one.
        let current = mint_bound(
            &auth,
            None,
            IssuerBinding::password(auth.password_epoch_digest()),
        );
        assert!(auth.redeem_invitation(&current.code).is_ok());
        let cleared = mint_bound(
            &auth,
            None,
            IssuerBinding::password(auth.password_epoch_digest()),
        );
        auth.set_password_hash(None).unwrap();
        assert!(auth.redeem_invitation(&cleared.code).is_err());
        // Env-managed rotation across a restart moves the
        // epoch too (the epoch hashes the env password).
        let env_one = AuthManager::new(home.path().to_path_buf(), Some("env-one".into()));
        let env_code = mint_bound(
            &env_one,
            None,
            IssuerBinding::password(env_one.password_epoch_digest()),
        );
        let env_control = mint_bound(
            &env_one,
            None,
            IssuerBinding::password(env_one.password_epoch_digest()),
        );
        assert!(env_one.redeem_invitation(&env_control.code).is_ok());
        let env_two = AuthManager::new(home.path().to_path_buf(), Some("env-two".into()));
        assert!(env_two.redeem_invitation(&env_code.code).is_err());
        // A malformed binding mints nothing instead of an
        // unbound grandfathered-looking row.
        let before = auth.read_store(|s| s.invitations.len()).unwrap();
        assert!(matches!(
            auth.create_invitation_from_issuer_guarded(
                None,
                &owner,
                None,
                600,
                None,
                PrincipalKind::Device,
                None,
                Some(IssuerBinding::password(None)),
                None,
            ),
            Err(AuthError::AuthorityChanged)
        ));
        assert_eq!(auth.read_store(|s| s.invitations.len()).unwrap(), before);
    }

    #[test]
    fn local_and_none_bound_invitations_die_on_restart_and_auth_enable() {
        let (auth, home) = manager();
        // Local-credential binding: this run's token redeems,
        // a restart's fresh token does not.
        let token = auth.write_local_credential().unwrap();
        let binding =
            || IssuerBinding::local_credential(AuthManager::local_credential_hash(&token));
        let control = mint_bound(&auth, None, binding());
        assert!(auth.redeem_invitation(&control.code).is_ok());
        let stale = mint_bound(&auth, None, binding());
        let restarted = AuthManager::new(home.path().to_path_buf(), None);
        restarted.write_local_credential().unwrap();
        assert!(matches!(
            restarted.redeem_invitation(&stale.code),
            Err(AuthError::InvalidCredential)
        ));
        // None binding (unsafe auth-disabled mint): redeems
        // only while auth is still disabled.
        let none_control = mint_bound(&restarted, None, IssuerBinding::none());
        assert!(restarted
            .redeem_invitation_with_auth_required(&none_control.code, false)
            .is_ok());
        let none_stale = mint_bound(&restarted, None, IssuerBinding::none());
        assert!(restarted
            .redeem_invitation_with_auth_required(&none_stale.code, true)
            .is_err());
        // The default redeem assumes auth is required.
        let none_default = mint_bound(&restarted, None, IssuerBinding::none());
        assert!(restarted.redeem_invitation(&none_default.code).is_err());
    }

    #[test]
    fn revoke_credential_expires_only_its_bound_invitations() {
        let (auth, _home) = manager();
        let owner = owner_permissions();
        let issuer = auth
            .redeem_invitation(
                &auth
                    .create_invitation(&owner, Some(owner.clone()), 600, None)
                    .unwrap()
                    .code,
            )
            .unwrap();
        let other = auth
            .redeem_invitation(
                &auth
                    .create_invitation(&owner, Some(owner.clone()), 600, None)
                    .unwrap()
                    .code,
            )
            .unwrap();
        let delegated = mint_bound(
            &auth,
            Some(issuer.principal_id.clone()),
            IssuerBinding::credential(issuer.credential_id.clone()),
        );
        let delegated_other = mint_bound(
            &auth,
            Some(other.principal_id.clone()),
            IssuerBinding::credential(other.credential_id.clone()),
        );
        // Legacy shape: issuer principal, no binding. It
        // cannot name its credential, so it is grandfathered.
        let legacy = auth
            .create_invitation_from_issuer(
                Some(issuer.principal_id.clone()),
                &owner,
                None,
                600,
                None,
                PrincipalKind::Device,
                None,
            )
            .unwrap();
        assert!(auth.revoke_credential(&issuer.credential_id).unwrap());
        // The principal itself is not revoked; only the
        // credential's invitations die (expired in the store).
        assert!(auth
            .list_principals()
            .unwrap()
            .iter()
            .find(|p| p.id == issuer.principal_id)
            .is_some_and(|p| p.revoked_at.is_none()));
        assert!(matches!(
            auth.redeem_invitation(&delegated.code),
            Err(AuthError::InvitationExpired)
        ));
        assert!(auth.redeem_invitation(&legacy.code).is_ok());
        assert!(auth.redeem_invitation(&delegated_other.code).is_ok());
    }

    #[test]
    fn legacy_invitation_row_without_binding_is_grandfathered() {
        let (auth, home) = manager();
        // A store row written before issuer binding existed:
        // no issuerPrincipalId, no issuerBinding.
        let store = serde_json::json!({
            "version": 1,
            "principals": [],
            "credentials": [],
            "invitations": [{
                "id": "pair_legacy",
                "codeHash": hash_secret("legacy-secret"),
                "permissions": ["daemon.read"],
                "createdAt": now_secs(),
                "expiresAt": now_secs() + 600,
            }],
        });
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(auth.redeem_invitation("pair_legacy.legacy-secret").is_ok());
    }

    #[test]
    fn guarded_mutation_refused_when_revoked_during_flock_wait() {
        // The gate-to-commit window includes waiting on the
        // store flock behind an external writer. A revocation
        // landing in that wait (store rows revoked + session
        // epoch bumped by eviction) must refuse the commit
        // under the flock, not be overrun by it.
        let (auth, home) = manager();
        let auth = Arc::new(auth);
        let owner = owner_permissions();
        let issuer_invite = auth
            .create_invitation(&owner, Some(owner.clone()), 600, None)
            .unwrap();
        let issuer = auth.redeem_invitation(&issuer_invite.code).unwrap();
        let epoch = Arc::new(AtomicU64::new(0));
        let authority = CommitAuthority::new(
            Some(issuer.principal_id.clone()),
            Some(issuer.credential_id.clone()),
            vec![PERM_ACCESS_MANAGE.to_string()],
            AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        // Positive control: live authority commits.
        auth.create_invitation_from_issuer_guarded(
            Some(issuer.principal_id.clone()),
            &owner,
            None,
            600,
            None,
            PrincipalKind::Device,
            None,
            Some(IssuerBinding::credential(issuer.credential_id.clone())),
            Some(&authority),
        )
        .unwrap();
        let invitations_before = auth.read_store(|s| s.invitations.len()).unwrap();

        // Hold the store flock as the external writer; the
        // guarded mint queues behind it.
        let lock =
            agents_fs::file_lock::FileLock::try_acquire(&home.path().join("daemon-auth.json.lock"))
                .unwrap()
                .expect("flock free");
        let baseline = auth.gated_store_entries();
        let mint = {
            let auth = auth.clone();
            let owner = owner.clone();
            let principal_id = issuer.principal_id.clone();
            let credential_id = issuer.credential_id.clone();
            std::thread::spawn(move || {
                auth.create_invitation_from_issuer_guarded(
                    Some(principal_id),
                    &owner,
                    None,
                    600,
                    None,
                    PrincipalKind::Device,
                    None,
                    Some(IssuerBinding::credential(credential_id)),
                    Some(&authority),
                )
            })
        };
        wait_store_queued(&auth, baseline, "guarded mint");
        // The revoker wins the flock first: principal and
        // credential rows revoked in the store, session
        // evicted (epoch bump).
        let mut store: AuthStore = serde_json::from_str(
            &std::fs::read_to_string(home.path().join("daemon-auth.json")).unwrap(),
        )
        .unwrap();
        for principal in &mut store.principals {
            principal.revoked_at = Some(now_secs());
        }
        for credential in &mut store.credentials {
            credential.revoked_at = Some(now_secs());
        }
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        epoch.fetch_add(1, Ordering::SeqCst);
        drop(lock);

        assert!(matches!(
            mint.join().unwrap(),
            Err(AuthError::AuthorityChanged)
        ));
        assert_eq!(
            auth.read_store(|s| s.invitations.len()).unwrap(),
            invitations_before,
            "refused mint must not persist an invitation"
        );

        // Epoch alone refuses an owner-shaped commit (no
        // principal/credential row to revalidate): eviction
        // during the flock wait stops a password set.
        let owner_epoch = Arc::new(AtomicU64::new(0));
        let owner_authority = CommitAuthority::new(
            None,
            None,
            vec![
                PERM_DAEMON_MANAGE.to_string(),
                PERM_ACCESS_MANAGE.to_string(),
            ],
            AuthorityEpochSnapshot::capture(owner_epoch.clone()),
        );
        let baseline = auth.gated_store_entries();
        let lock =
            agents_fs::file_lock::FileLock::try_acquire(&home.path().join("daemon-auth.json.lock"))
                .unwrap()
                .expect("flock free");
        let set_password = {
            let auth = auth.clone();
            std::thread::spawn(move || {
                auth.set_password_hash_cas_guarded(
                    &None,
                    Some("hash".to_string()),
                    Some(&owner_authority),
                )
            })
        };
        wait_store_queued(&auth, baseline, "guarded password set");
        owner_epoch.fetch_add(1, Ordering::SeqCst);
        drop(lock);
        assert!(matches!(
            set_password.join().unwrap(),
            Err(AuthError::AuthorityChanged)
        ));
        assert!(auth
            .read_store(|s| s.password_hash.clone())
            .unwrap()
            .is_none());
    }

    #[test]
    fn gated_store_claims_gate_before_authority_epoch_recheck() {
        // Ordering regression: the gate must claim before
        // the authority epoch recheck (as CommitGuard does).
        // Checking authority first left a window where an
        // eviction between the check and the claim still
        // committed. Observable here: with a stale epoch the
        // commit refuses, nothing persists, and the gate is
        // already claimed (a second claim fails) — under the
        // old order the refusal left the gate pending, so
        // the second claim would have succeeded.
        let (auth, _home) = manager();
        let epoch = Arc::new(AtomicU64::new(0));
        let authority = CommitAuthority::new(
            None,
            None,
            vec![PERM_ACCESS_MANAGE.to_string()],
            AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        epoch.fetch_add(1, Ordering::SeqCst);
        let gate = CommitGate::new();
        let result = auth.with_store_gated(Some(&authority), Some(&gate), |store| {
            store.password_hash = Some("must-not-persist".to_string());
            Ok(((), true))
        });
        assert!(matches!(result, Err(AuthError::AuthorityChanged)));
        assert!(
            !gate.claim(),
            "gate was not claimed before the epoch recheck refused"
        );
        assert!(auth
            .read_store(|s| s.password_hash.clone())
            .unwrap()
            .is_none());

        // Positive control: current epoch + pending gate commits.
        let authority = CommitAuthority::new(
            None,
            None,
            vec![PERM_ACCESS_MANAGE.to_string()],
            AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        let gate = CommitGate::new();
        auth.with_store_gated(Some(&authority), Some(&gate), |store| {
            store.password_hash = Some("hash".to_string());
            Ok(((), true))
        })
        .unwrap();
        assert_eq!(
            auth.read_store(|s| s.password_hash.clone()).unwrap(),
            Some("hash".to_string())
        );
    }

    #[test]
    fn pairing_label_capped_before_save_and_invitations_pruned() {
        let (auth, home) = manager();
        let owner = owner_permissions();
        // Oversized / control-char labels reject and never persist.
        for bad in ["x".repeat(MAX_LABEL_BYTES + 1), "has\ncontrol".into()] {
            assert!(matches!(
                auth.create_invitation(&owner, None, 600, Some(bad)),
                Err(AuthError::InvalidLabel)
            ));
        }
        assert!(!home.path().join("daemon-auth.json").exists());

        // Prune: used/expired past retention go, live and recent
        // dead (error-distinction window) stay.
        let now = 1_000_000;
        let invitation = |id: &str, expires_at: i64, used_at: Option<i64>| Invitation {
            id: id.into(),
            kind: PrincipalKind::Device,
            external_subject: None,
            code_hash: "hash".into(),
            permissions: vec![],
            issuer_principal_id: None,
            issuer_binding: None,
            label: None,
            created_at: now - 100_000,
            expires_at,
            used_at,
            used_by_principal_id: None,
            extra: Default::default(),
        };
        let mut store = AuthStore {
            invitations: vec![
                invitation("live", now + 600, None),
                invitation("recent-used", now + 600, Some(now - 60)),
                invitation("recent-expired", now - 60, None),
                invitation("old-used", now + 600, Some(now - INVITATION_RETENTION_SECS)),
                invitation("old-expired", now - INVITATION_RETENTION_SECS, None),
            ],
            ..Default::default()
        };
        prune_invitations(&mut store, now);
        let ids: Vec<&str> = store.invitations.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(ids, ["live", "recent-used", "recent-expired"]);

        // Creation prunes the persisted store too: seed an old
        // used invitation, then create a fresh one.
        let mut seeded = AuthStore {
            version: 1,
            invitations: vec![invitation(
                "seeded-old",
                now_secs() + 600,
                Some(now_secs() - INVITATION_RETENTION_SECS - 1),
            )],
            ..Default::default()
        };
        seeded.invitations[0].created_at = now_secs() - 200_000;
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&seeded).unwrap(),
        )
        .unwrap();
        auth.create_invitation(&owner, None, 600, Some("phone".into()))
            .unwrap();
        let text = std::fs::read_to_string(home.path().join("daemon-auth.json")).unwrap();
        assert!(!text.contains("seeded-old"), "pruned on create: {text}");
        assert!(text.contains("phone"));
    }

    #[test]
    fn store_load_caps_and_redeem_subject_revalidation() {
        let (auth, home) = manager();
        let owner = owner_permissions();
        // Over-cap store fails closed on load.
        let principals: Vec<Principal> = (0..=MAX_PRINCIPALS)
            .map(|i| Principal {
                id: format!("prin-{i}"),
                kind: PrincipalKind::Device,
                external_subject: None,
                label: None,
                permissions: vec!["future.unknown.permission".into()],
                created_at: 0,
                revoked_at: None,
                extra: Default::default(),
            })
            .collect();
        let store = AuthStore {
            version: 1,
            principals,
            ..Default::default()
        };
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(auth.load_store().is_err(), "over-cap store must refuse");
        std::fs::remove_file(home.path().join("daemon-auth.json")).unwrap();

        // Unknown permission names alone do not reject on load.
        let store = AuthStore {
            version: 1,
            principals: vec![Principal {
                id: "prin-1".into(),
                kind: PrincipalKind::Service,
                external_subject: None,
                label: None,
                permissions: vec!["future.unknown.permission".into()],
                created_at: 0,
                revoked_at: None,
                extra: Default::default(),
            }],
            ..Default::default()
        };
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(auth.load_store().is_ok());
        std::fs::remove_file(home.path().join("daemon-auth.json")).unwrap();

        // Redeem re-validates a planted oversized subject: it is
        // dropped, never propagated to the principal.
        let created = auth
            .create_invitation_typed(
                &owner,
                None,
                600,
                None,
                PrincipalKind::Service,
                Some("org_123".into()),
            )
            .unwrap();
        let path = home.path().join("daemon-auth.json");
        let text = std::fs::read_to_string(&path).unwrap();
        let planted = text.replace("org_123", &"x".repeat(MAX_EXTERNAL_SUBJECT_BYTES + 1));
        std::fs::write(&path, planted).unwrap();
        let redeemed = auth.redeem_invitation(&created.code).unwrap();
        let who = auth.authenticate_credential(&redeemed.token).unwrap();
        assert_eq!(who.external_subject, None);
    }

    #[test]
    fn service_principal_kind_and_subject_round_trip() {
        let (auth, home) = manager();
        let owner = owner_permissions();
        // Invalid subjects reject at issuance, never persist.
        for bad in ["", "has\ncontrol"] {
            assert!(matches!(
                auth.create_invitation_typed(
                    &owner,
                    None,
                    600,
                    None,
                    PrincipalKind::Service,
                    Some(bad.into()),
                ),
                Err(AuthError::InvalidExternalSubject)
            ));
        }
        assert!(matches!(
            auth.create_invitation_typed(
                &owner,
                None,
                600,
                None,
                PrincipalKind::Service,
                Some("x".repeat(MAX_EXTERNAL_SUBJECT_BYTES + 1)),
            ),
            Err(AuthError::InvalidExternalSubject)
        ));

        let created = auth
            .create_invitation_typed(
                &owner,
                Some(vec![PERM_HUB_EXECUTE.into(), PERM_ACCESS_MANAGE.into()]),
                600,
                Some("hub".into()),
                PrincipalKind::Service,
                Some("org_123".into()),
            )
            .unwrap();
        let redeemed = auth.redeem_invitation(&created.code).unwrap();
        let who = auth.authenticate_credential(&redeemed.token).unwrap();
        assert_eq!(who.principal_kind, Some(PrincipalKind::Service));
        assert_eq!(who.external_subject.as_deref(), Some("org_123"));
        let listed = auth.list_principals().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].kind, PrincipalKind::Service);
        assert_eq!(listed[0].external_subject.as_deref(), Some("org_123"));

        // A store written before kinds existed loads as device/no subject.
        let legacy = serde_json::json!({
            "version": 1,
            "principals": [{
                "id": "prin_legacy",
                "permissions": ["daemon.read"],
                "createdAt": 1
            }],
            "credentials": [],
            "invitations": []
        });
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&legacy).unwrap(),
        )
        .unwrap();
        let listed = auth.list_principals().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].kind, PrincipalKind::Device);
        assert_eq!(listed[0].external_subject, None);
    }

    #[test]
    fn local_credential_file_lifecycle() {
        let (auth, home) = manager();
        let token = auth.write_local_credential().unwrap();
        let path = home.path().join("local-credential");
        assert_eq!(std::fs::read_to_string(&path).unwrap().trim(), token);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        assert!(auth.authenticate_local(&token));
        assert!(!auth.authenticate_local("wrong"));
        auth.remove_local_credential();
        assert!(!path.exists());
        assert!(!auth.authenticate_local(&token));
    }

    #[test]
    fn password_bcrypt_roundtrip_and_env_managed() {
        let (auth, _home) = manager();
        assert!(!auth.password_configured());
        assert!(!auth.verify_password("anything"));
        // Persisted-hash compatibility across bcrypt crate
        // versions: a stored $2b$ hash (the format every
        // version writes) must keep verifying after a bump, or
        // every daemon password breaks on upgrade.
        auth.set_password_hash(Some(
            "$2b$04$/xaGpCpieVZdwjb7qIuWVObi/jDIqjBTF/lwMFvCvRCxGFJG2CHMW".to_string(),
        ))
        .unwrap();
        assert!(auth.verify_password("correct horse"));
        assert!(!auth.verify_password("wrong"));
        let hash = AuthManager::hash_password("correct horse").unwrap();
        assert!(hash.starts_with("$2"), "bcrypt hash: {hash}");
        auth.set_password_hash(Some(hash)).unwrap();
        assert!(auth.password_configured());
        assert!(auth.verify_password("correct horse"));
        assert!(!auth.verify_password("wrong"));
        // >72 bytes rejected on set, never verifies.
        assert!(matches!(
            AuthManager::hash_password(&"x".repeat(73)),
            Err(AuthError::InvalidPassword)
        ));
        assert!(!auth.verify_password(&"x".repeat(73)));
        auth.set_password_hash(None).unwrap();
        assert!(!auth.password_configured());

        let home = tempfile::tempdir().unwrap();
        let env_auth = AuthManager::new(home.path().to_path_buf(), Some("env-secret".to_string()));
        assert!(env_auth.password_configured());
        assert!(env_auth.password_managed_by_env());
        assert!(env_auth.verify_password("env-secret"));
        assert!(matches!(
            env_auth.set_password_hash(None),
            Err(AuthError::ManagedByEnv)
        ));
    }

    #[test]
    fn password_epoch_cas_rejects_stale_rotation() {
        let (auth, _home) = manager();
        let hash1 = AuthManager::hash_password("first password").unwrap();
        auth.set_password_hash_cas(&None, Some(hash1)).unwrap();
        let epoch = auth.password_epoch();
        assert!(epoch.is_some());
        // Another rotation lands; the stale epoch must not
        // overwrite it, and a proof against the old epoch is
        // detectably stale.
        let hash2 = AuthManager::hash_password("second password").unwrap();
        auth.set_password_hash(Some(hash2)).unwrap();
        assert_ne!(auth.password_epoch(), epoch);
        let hash3 = AuthManager::hash_password("third password").unwrap();
        assert!(matches!(
            auth.set_password_hash_cas(&epoch, Some(hash3)),
            Err(AuthError::PasswordChanged)
        ));
        assert!(auth.verify_password("second password"));
        assert!(!auth.verify_password("third password"));
        // Current epoch CAS succeeds.
        let current = auth.password_epoch();
        auth.set_password_hash_cas(&current, None).unwrap();
        assert!(!auth.password_configured());
    }

    #[test]
    fn password_facts_cache_updates_on_mutation_and_external_change() {
        let (auth, home) = manager();
        assert!(!auth.password_configured());
        assert_eq!(auth.password_epoch(), None);
        // Repeated reads are stat-only: no re-parse while the
        // fingerprints hold.
        let parses = auth.password_facts_parses.load(Ordering::SeqCst);
        assert!(!auth.password_configured());
        assert_eq!(auth.password_epoch(), None);
        assert_eq!(auth.password_facts_parses.load(Ordering::SeqCst), parses);

        // An internal set updates the cache before returning;
        // the next read parses nothing.
        let hash1 = format!("$2b$04${}", "a".repeat(53));
        auth.set_password_hash(Some(hash1)).unwrap();
        let parses = auth.password_facts_parses.load(Ordering::SeqCst);
        assert!(auth.password_configured());
        let epoch1 = auth.password_epoch();
        assert!(epoch1.is_some());
        assert_eq!(auth.password_facts_parses.load(Ordering::SeqCst), parses);

        // An external writer (a second manager on the same
        // home, as the CLI is) rotating the password is
        // reflected on the next read via the fingerprint, with
        // a new epoch; an external clear is reflected too.
        let cli = AuthManager::new(home.path().to_path_buf(), None);
        let hash2 = format!("$2b$04${}", "b".repeat(53));
        cli.set_password_hash(Some(hash2)).unwrap();
        assert!(auth.password_configured());
        let epoch2 = auth.password_epoch();
        assert!(epoch2.is_some());
        assert_ne!(epoch2, epoch1);
        cli.set_password_hash(None).unwrap();
        assert!(!auth.password_configured());
        assert_eq!(auth.password_epoch(), None);

        // Internal clear likewise.
        auth.set_password_hash(Some(format!("$2b$04${}", "c".repeat(53))))
            .unwrap();
        assert!(auth.password_configured());
        auth.set_password_hash(None).unwrap();
        assert!(!auth.password_configured());
        assert_eq!(auth.password_epoch(), None);
    }

    #[test]
    fn password_facts_cache_tracks_external_legacy_config_change() {
        // No stored hash and no tombstone: the legacy
        // config.json fallback is live, so its fingerprint
        // drives the cache.
        let (auth, home) = manager();
        assert!(!auth.password_configured());
        let hash = format!("$2b$04${}", "d".repeat(53));
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({"daemon": {"auth": {"password": hash}}}).to_string(),
        )
        .unwrap();
        assert!(auth.password_configured());
        assert!(
            auth.password_epoch()
                .is_some_and(|e| e.starts_with("legacy:")),
            "legacy epoch after external config write"
        );
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({"daemon": {"auth": {}}}).to_string(),
        )
        .unwrap();
        assert!(!auth.password_configured());
        assert_eq!(auth.password_epoch(), None);
    }

    #[cfg(unix)]
    #[test]
    fn password_facts_do_not_block_behind_external_flock() {
        // An external process holds the store flock while an
        // internal mutation queues on it holding `store_lock`
        // (the flock wait is up to 10s). The facts reads run
        // inline on async workers, so they must answer from
        // the cache instead of queueing behind that mutation.
        let (auth, _home) = manager();
        let auth = Arc::new(auth);
        auth.set_password_hash(Some(format!("$2b$04${}", "e".repeat(53))))
            .unwrap();
        assert!(auth.password_configured());
        let lock_path = agents_fs::file_lock::lock_path_for(&auth.store_path());
        let held = agents_fs::file_lock::FileLock::try_acquire(&lock_path)
            .unwrap()
            .expect("flock free");
        let baseline = auth.gated_store_entries();
        let mutating = {
            let auth = auth.clone();
            std::thread::spawn(move || auth.set_password_hash(None))
        };
        wait_store_queued(&auth, baseline, "password facts mutation");
        assert!(!mutating.is_finished(), "mutation queued on the flock");
        let started = Instant::now();
        assert!(auth.password_configured());
        assert!(auth.password_epoch().is_some());
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "facts reads blocked behind the flock: {:?}",
            started.elapsed()
        );
        drop(held);
        mutating.join().unwrap().unwrap();
        // The completed mutation updated the cache.
        assert!(!auth.password_configured());
        assert_eq!(auth.password_epoch(), None);
    }

    #[cfg(unix)]
    #[test]
    fn live_ids_do_not_block_behind_queued_mutation() {
        // Loop 59 M7: store reads (live_ids drives session
        // eviction) must not queue behind a mutation parked
        // on the external flock. Reads serve a
        // fingerprint-validated snapshot; the snapshot
        // still reflects external writes on the next call.
        let (auth, _home) = manager();
        let auth = Arc::new(auth);
        auth.set_password_hash(Some(format!("$2b$04${}", "e".repeat(53))))
            .unwrap();
        // Prime the snapshot.
        let (principals, credentials) = auth.live_ids().unwrap();
        assert!(principals.is_empty() && credentials.is_empty());
        let lock_path = agents_fs::file_lock::lock_path_for(&auth.store_path());
        let held = agents_fs::file_lock::FileLock::try_acquire(&lock_path)
            .unwrap()
            .expect("flock free");
        let baseline = auth.gated_store_entries();
        let mutating = {
            let auth = auth.clone();
            std::thread::spawn(move || auth.set_password_hash(None))
        };
        wait_store_queued(&auth, baseline, "live_ids mutation");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        {
            let auth = auth.clone();
            std::thread::spawn(move || {
                let _ = done_tx.send(auth.live_ids().map(|(p, c)| (p.len(), c.len())));
            });
        }
        let ids = done_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("live_ids blocked behind the queued mutation");
        assert_eq!(ids.unwrap(), (0, 0));
        drop(held);
        mutating.join().unwrap().unwrap();
    }

    #[test]
    fn live_ids_reflect_external_store_writes() {
        // Snapshot reads must not go stale: an external
        // writer's rename changes the fingerprint and the
        // next read reloads.
        let (auth, home) = manager();
        let (principals, _) = auth.live_ids().unwrap();
        assert!(principals.is_empty());
        let path = home.path().join("daemon-auth.json");
        std::fs::write(
            &path,
            r#"{"version":1,"principals":[{"id":"p1","permissions":[],"createdAt":0}],"credentials":[],"invitations":[]}"#,
        )
        .unwrap();
        let (principals, _) = auth.live_ids().unwrap();
        assert!(principals.contains("p1"), "{principals:?}");
        // Revocation by the external writer is seen too.
        std::fs::write(
            &path,
            r#"{"version":1,"principals":[{"id":"p1","permissions":[],"createdAt":0,"revokedAt":1}],"credentials":[],"invitations":[]}"#,
        )
        .unwrap();
        let (principals, _) = auth.live_ids().unwrap();
        assert!(principals.is_empty(), "{principals:?}");
    }

    #[test]
    fn concurrent_managers_lose_no_invitations() {
        // Separate managers on one home (daemon + CLI pair): only
        // the daemon-auth.json.lock flock serializes their
        // reload-mutate-rename cycles, so no invitation is lost.
        let home = tempfile::tempdir().unwrap();
        let owner = owner_permissions();
        let codes: Vec<String> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..16)
                .map(|i| {
                    let home = home.path().to_path_buf();
                    let owner = &owner;
                    scope.spawn(move || {
                        let auth = AuthManager::new(home, None);
                        auth.create_invitation(owner, None, 600, Some(format!("device-{i}")))
                            .unwrap()
                            .code
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        // Every invitation survived and redeems exactly once.
        let auth = AuthManager::new(home.path().to_path_buf(), None);
        for code in &codes {
            auth.redeem_invitation(code).unwrap();
        }
        assert_eq!(auth.list_principals().unwrap().len(), 16);
    }

    #[test]
    fn legacy_config_password_migrates_and_clears() {
        let home = tempfile::tempdir().unwrap();
        let hash = AuthManager::hash_password("correct horse").unwrap();
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({"daemon": {"auth": {"password": hash}, "listen": "127.0.0.1:1"}})
                .to_string(),
        )
        .unwrap();
        let auth = AuthManager::new(home.path().to_path_buf(), None);
        assert!(auth.password_configured());
        assert!(auth.verify_password("correct horse"));
        // Migrated out of config.json; other fields preserved.
        let config: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(home.path().join("config.json")).unwrap(),
        )
        .unwrap();
        assert!(config["daemon"]["auth"].get("password").is_none());
        assert_eq!(config["daemon"]["listen"], "127.0.0.1:1");
        // Clearing does not resurrect the legacy hash.
        auth.set_password_hash(None).unwrap();
        assert!(!auth.password_configured());
        assert!(!auth.verify_password("correct horse"));
        // Tombstone: even if the legacy hash reappears in
        // config.json (restored backup / racing writer), a new
        // manager must not migrate or honour it — and scrubs it.
        let hash2 = AuthManager::hash_password("correct horse").unwrap();
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({"daemon": {"auth": {"password": hash2}}}).to_string(),
        )
        .unwrap();
        let auth2 = AuthManager::new(home.path().to_path_buf(), None);
        assert!(!auth2.password_configured());
        assert!(!auth2.verify_password("correct horse"));
        let config: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(home.path().join("config.json")).unwrap(),
        )
        .unwrap();
        assert!(config["daemon"]["auth"].get("password").is_none());
    }

    #[test]
    fn corrupt_store_does_not_resurrect_retired_legacy_password() {
        // Retire the legacy password (tombstone in the store),
        // then a legacy hash reappears in config.json and the
        // store becomes unreadable. The tombstone is now
        // unknown: verify/epoch must fail closed instead of
        // falling back to the legacy hash.
        let (auth, home) = manager();
        auth.set_password_hash(None).unwrap();
        let hash = bcrypt::hash("correct horse", 4).unwrap();
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({"daemon": {"auth": {"password": hash}}}).to_string(),
        )
        .unwrap();
        assert!(!auth.verify_password("correct horse"), "tombstone readable");
        std::fs::write(home.path().join("daemon-auth.json"), "{not json").unwrap();
        assert!(
            !auth.verify_password("correct horse"),
            "corrupt store must not resurrect the retired legacy password"
        );
        assert!(!auth.password_configured());
        assert_eq!(auth.password_epoch(), None);
        // A fresh manager (migration path) likewise neither
        // migrates nor honours it, and leaves it in place for
        // when the store is repaired.
        let auth2 = AuthManager::new(home.path().to_path_buf(), None);
        assert!(!auth2.verify_password("correct horse"));
        assert!(!auth2.password_configured());
        assert_eq!(auth2.password_epoch(), None);
        let config: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(home.path().join("config.json")).unwrap(),
        )
        .unwrap();
        assert!(
            config["daemon"]["auth"].get("password").is_some(),
            "unreadable store must not scrub the legacy hash"
        );
    }

    #[test]
    fn absent_store_still_honours_legacy_password() {
        // No daemon-auth.json at all is not corruption: the
        // store reads as the empty default (no hash, no
        // tombstone), so the legacy fallback still applies.
        let (auth, home) = manager();
        assert!(!auth.store_path().exists());
        let hash = bcrypt::hash("correct horse", 4).unwrap();
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({"daemon": {"auth": {"password": hash}}}).to_string(),
        )
        .unwrap();
        assert!(auth.password_configured());
        assert!(
            auth.password_epoch()
                .is_some_and(|e| e.starts_with("legacy:")),
            "legacy epoch with absent store"
        );
        assert!(auth.verify_password("correct horse"));
        assert!(!auth.verify_password("wrong"));
        assert!(!auth.store_path().exists(), "reads create no store");
    }

    #[test]
    fn bcrypt_cost_cap_rejects_planted_cost31_promptly() {
        // Assembled fakes only: a real cost-31 verify would
        // run for years, which is exactly the DoS being
        // refused. Shape parsing reads the cost and charset
        // before bcrypt ever sees the hash.
        let fake = |cost: u32| format!("$2b${cost:02}${}", "a".repeat(53));
        assert_eq!(parse_bcrypt_cost(&fake(31)), Some(31));
        assert!(!is_bcrypt_hash(&fake(31)), "cost 31 over verify cap");
        assert!(!is_bcrypt_hash(&fake(MAX_BCRYPT_VERIFY_COST + 1)));
        assert!(is_bcrypt_hash(&fake(MAX_BCRYPT_VERIFY_COST)));
        assert!(is_bcrypt_hash(&fake(4)));
        assert!(!is_bcrypt_hash(&fake(3)), "below bcrypt minimum cost");
        assert!(!is_bcrypt_hash(&format!("$2x$12${}", "a".repeat(53))));
        assert!(!is_bcrypt_hash(&format!("$2b$1a${}", "a".repeat(53))));
        assert!(!is_bcrypt_hash(&format!("$2b$12${}!", "a".repeat(52))));
        assert!(!is_bcrypt_hash(&format!("$2b$12${}", "a".repeat(52))));

        // Legacy: a planted cost-31 hash in config.json is
        // neither migrated nor honoured as a fallback.
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({"daemon": {"auth": {"password": fake(31)}}}).to_string(),
        )
        .unwrap();
        let auth = AuthManager::new(home.path().to_path_buf(), None);
        assert!(!auth.password_configured());
        assert_eq!(
            auth.read_store(|s| s.password_hash.clone()).unwrap(),
            None,
            "cost-31 legacy hash must not migrate into the store"
        );
        let config: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(home.path().join("config.json")).unwrap(),
        )
        .unwrap();
        assert!(
            config["daemon"]["auth"].get("password").is_some(),
            "rejected legacy value is left in place, not migrated/scrubbed"
        );
        let started = Instant::now();
        assert!(!auth.verify_password("anything"));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "legacy cost-31 verify must reject promptly: {:?}",
            started.elapsed()
        );

        // Stored: a planted cost-31 hash in daemon-auth.json
        // fails closed promptly instead of reaching bcrypt.
        let (auth, home) = manager();
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::json!({"version": 1, "passwordHash": fake(31)}).to_string(),
        )
        .unwrap();
        let started = Instant::now();
        assert!(!auth.verify_password("anything"));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "stored cost-31 verify must reject promptly: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn bcrypt_minted_cost12_hash_roundtrips() {
        let (auth, _home) = manager();
        let hash = AuthManager::hash_password("correct horse").unwrap();
        assert_eq!(parse_bcrypt_cost(&hash), Some(BCRYPT_COST));
        assert!(is_bcrypt_hash(&hash));
        auth.set_password_hash(Some(hash)).unwrap();
        assert!(auth.verify_password("correct horse"));
        assert!(!auth.verify_password("wrong"));
    }

    #[test]
    fn password_set_and_clear_succeed_with_corrupt_config() {
        // The store write commits (hash + legacy tombstone)
        // before config.json is scrubbed, so a corrupt config
        // must not turn a landed rotation into an error: the
        // password-set handler keys session eviction and its
        // own epoch refresh off this result. Cleanup failure
        // is logged and swallowed, as on the migration path.
        let home = tempfile::tempdir().unwrap();
        let auth = AuthManager::new(home.path().to_path_buf(), None);
        std::fs::write(home.path().join("config.json"), "{not json").unwrap();

        let hash1 = format!("$2b$04${}", "a".repeat(53));
        auth.set_password_hash(Some(hash1.clone())).unwrap();
        assert_eq!(auth.password_epoch(), Some(format!("store:{hash1}")));

        // CAS rotation (the RPC path) likewise.
        let epoch = auth.password_epoch();
        let hash2 = format!("$2b$04${}", "b".repeat(53));
        auth.set_password_hash_cas(&epoch, Some(hash2.clone()))
            .unwrap();
        assert_eq!(auth.password_epoch(), Some(format!("store:{hash2}")));

        // Clear likewise, and the tombstone keeps a legacy
        // hash that later reappears in a repaired config.json
        // from resurrecting.
        auth.set_password_hash(None).unwrap();
        assert_eq!(auth.password_epoch(), None);
        let legacy = format!("$2b$04${}", "c".repeat(53));
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({"daemon": {"auth": {"password": legacy}}}).to_string(),
        )
        .unwrap();
        assert_eq!(auth.password_epoch(), None);
        assert!(!auth.password_configured());
    }

    #[tokio::test]
    async fn pairing_failures_do_not_backoff_password() {
        let (auth, _home) = manager();
        for _ in 0..6 {
            auth.pairing_limiter.record_failure();
        }
        // Password limiter untouched: acquire is immediate.
        let permit = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            auth.password_limiter.acquire(),
        )
        .await
        .expect("password acquire must not wait out pairing backoff")
        .expect("password limiter not throttled");
        drop(permit);
    }

    #[tokio::test]
    async fn per_ip_limiter_backoff_survives_other_source_success() {
        let limiter = AttemptLimiter::new();
        let attacker: std::net::IpAddr = "203.0.113.7".parse().unwrap();
        let owner: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        for _ in 0..FREE_FAILURES {
            limiter.record_failure_from(Some(attacker));
        }
        // Another source succeeds: global history resets, but
        // the attacker's own streak still backs off.
        limiter.record_success_from(Some(owner));
        let start = Instant::now();
        let _permit = limiter.acquire_from(Some(owner), None).await.unwrap();
        assert!(
            start.elapsed() < Duration::from_millis(200),
            "owner not delayed"
        );
        drop(_permit);
        let start = Instant::now();
        let _permit = limiter.acquire_from(Some(attacker), None).await.unwrap();
        assert!(
            start.elapsed() >= Duration::from_millis(400),
            "attacker waits out per-IP backoff: {:?}",
            start.elapsed()
        );
        // Bounded map: flooding distinct sources caps entries.
        for i in 0..(MAX_LIMITER_SOURCE_IPS + 100) {
            let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::from(i as u32));
            limiter.record_failure_from(Some(ip));
        }
        assert!(limiter.per_ip.lock().unwrap().len() <= MAX_LIMITER_SOURCE_IPS);
    }

    #[test]
    fn store_per_field_caps_fail_closed() {
        let (auth, home) = manager();
        let store = AuthStore {
            version: 1,
            principals: vec![Principal {
                id: "x".repeat(MAX_STORE_ID_BYTES + 1),
                kind: PrincipalKind::Device,
                external_subject: None,
                label: None,
                permissions: vec![],
                created_at: 0,
                revoked_at: None,
                extra: Default::default(),
            }],
            ..Default::default()
        };
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(auth.load_store().is_err(), "oversized id field refused");
        // Oversized extra payload also refused.
        let mut extra = serde_json::Map::new();
        extra.insert(
            "blob".into(),
            serde_json::Value::String("y".repeat(MAX_STORE_EXTRA_BYTES + 1)),
        );
        let store = AuthStore {
            version: 1,
            principals: vec![Principal {
                id: "prin-1".into(),
                kind: PrincipalKind::Device,
                external_subject: None,
                label: None,
                permissions: vec![],
                created_at: 0,
                revoked_at: None,
                extra,
            }],
            ..Default::default()
        };
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(auth.load_store().is_err(), "oversized extra refused");
        // Oversized top-level password_hash also refused (it
        // is echoed in the password epoch on every read).
        let store = AuthStore {
            version: 1,
            password_hash: Some("x".repeat(MAX_STORE_HASH_BYTES + 1)),
            ..Default::default()
        };
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(
            auth.load_store().is_err(),
            "oversized password_hash refused"
        );
        // Oversized top-level extra (unknown future sections)
        // refused by size and by entry count, like row extra.
        let mut extra = serde_json::Map::new();
        extra.insert(
            "blob".into(),
            serde_json::Value::String("y".repeat(MAX_STORE_EXTRA_BYTES + 1)),
        );
        let store = AuthStore {
            version: 1,
            extra,
            ..Default::default()
        };
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(auth.load_store().is_err(), "oversized top extra refused");
        let extra: serde_json::Map<String, serde_json::Value> = (0..=MAX_STORE_EXTRA_ENTRIES)
            .map(|i| (format!("k{i}"), serde_json::Value::Null))
            .collect();
        let store = AuthStore {
            version: 1,
            extra,
            ..Default::default()
        };
        std::fs::write(
            home.path().join("daemon-auth.json"),
            serde_json::to_string(&store).unwrap(),
        )
        .unwrap();
        assert!(auth.load_store().is_err(), "top extra entry flood refused");
    }

    #[test]
    fn extra_over_cap_charges_empty_containers() {
        // Regression: empty Array/Object charged 0, so
        // thousands of `[]`/`{}` passed the 4 KiB extra cap
        // while serializing far past it.
        for filler in [
            serde_json::Value::Array(vec![]),
            serde_json::Value::Object(Default::default()),
        ] {
            let mut extra = serde_json::Map::new();
            extra.insert("a".into(), serde_json::Value::Array(vec![filler; 3000]));
            assert!(extra_over_cap(&extra), "empty-container flood refused");
        }
        // A few empty containers still pass.
        let mut extra = serde_json::Map::new();
        extra.insert("a".into(), serde_json::json!([[], {}]));
        assert!(!extra_over_cap(&extra));
    }
}
