//! `forgeWeb` publication (docs/forge-providers.md): the browsable
//! forge host, plus the fork-parent `referenceRepository` once a
//! background lookup settles, derived from the workspace's `origin`
//! remote at read time. Nothing here is persisted: the workspace
//! descriptor and the git-status snapshot carry the derived value,
//! the registry record never does.
//!
//! Host derivation is synchronous and local: parse `origin`, resolve
//! an SSH alias through a bounded `ssh -G` (skipped, host-only,
//! when the ssh config contains a `Match exec` that `ssh -G`
//! would execute), map cloud SSH hosts
//! (`ssh.github.com` -> `github.com`), and pass self-hosted hosts
//! through unchanged. Non-git directories, a missing `origin`, and
//! remotes the kernel parser does not recognize (local paths,
//! `file://`, `git://`) publish no `forgeWeb` at all.
//!
//! The reference-repository lookup never blocks a snapshot: the
//! first publish is host-only, the lookup runs on a background
//! thread, and a successful settle notifies registered waiters so
//! the caller can republish the git-status event. Cache entries are
//! keyed by the pure helpers' `remoteKey` (`forge\0remoteUrl`,
//! credential-bearing remotes stripped+hashed so no secret is
//! retained in a key or entry, `agents_forge::forge_web`), so a
//! remote change misses the cache
//! and starts host-only again, a success is cached for as long as
//! the remote stays the same, and a failure is retried by the next
//! refresh once 60s have passed.
//!
//! Trust gate (docs/forge-providers.md): a lookup only talks to a
//! known cloud host or a host the forge CLI is already
//! authenticated to. Cloud hosts are recognized from the remote;
//! a self-hosted host is probed (`gh`/`glab` auth status for
//! exactly that host, a `tea` login whose URL host matches) and
//! the first authenticated CLI owns the lookup. Every lookup names
//! the `origin` repository explicitly and pins the host where the
//! CLI supports it, so it never depends on the CLI's
//! default-repository or default-instance choice.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

/// Retry delay after a failed reference-repository lookup
/// (TS `REFERENCE_REPOSITORY_RETRY_MS`).
pub const REFERENCE_REPOSITORY_RETRY_MS: i64 = 60_000;

/// Derived `forgeWeb` value on the workspace descriptor and the
/// git-status snapshot. `reference_repository` is absent until the
/// background lookup settles (and stays absent when no lookup is
/// possible for the remote).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForgeWeb {
    pub host: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_repository: Option<String>,
}

/// One resolved `origin` remote, ready for a reference lookup.
/// `forge` is `None` for a self-hosted host no cloud table claims;
/// the lookup then probes the forge CLIs' auth state to find the
/// owning forge (trust gate).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeResolution {
    pub forge: Option<String>,
    pub host: String,
    pub repo: String,
    pub remote_url: String,
    /// Explicit non-default port from the remote, if any. Forge
    /// CLIs pin by hostname only, so a lookup for
    /// `git.example.com:8443` could send the credential for the
    /// default-port instance to a different tenant; such
    /// remotes publish host-only and never look up.
    pub non_default_port: bool,
}

/// Injectable reference-repository lookup: `Ok(Some(repo))` settles
/// enriched, `Ok(None)` settles host-only, `Err` schedules the 60s
/// retry. Runs on a background thread; must not block forever (the
/// default lookup's CLI runners are bounded).
pub type ReferenceLookup =
    Arc<dyn Fn(&ForgeResolution) -> crate::Result<Option<String>> + Send + Sync>;

/// Injectable SSH alias resolver: the `hostname` an alias resolves
/// to, or `None` when it does not resolve.
pub type SshAliasResolver = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Notified once when a pending lookup settles successfully, so
/// the caller can republish the git-status event with the enriched
/// `forgeWeb`.
pub type ForgeWebWaiter = Arc<dyn Fn() + Send + Sync>;

type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

#[derive(Default)]
struct Cache {
    /// Pure-helper entries by `remoteKey`.
    entries: HashMap<String, Value>,
    in_flight: HashSet<String>,
    /// Waiters by `remoteKey`, then waiter id (a re-register with
    /// the same id replaces, so repeated list/status reads do not
    /// stack republishes).
    waiters: HashMap<String, HashMap<String, ForgeWebWaiter>>,
    /// SSH alias -> resolved hostname (`None` = did not resolve).
    /// Cached for the process: every status refresh would
    /// otherwise spawn `ssh -G`.
    aliases: HashMap<String, Option<String>>,
}

/// Cache + background lookup engine. The process-wide instance is
/// [`global`]; tests build their own with fake runners and a fake
/// clock.
pub struct ForgeWebResolver {
    cache: Arc<Mutex<Cache>>,
    lookup: ReferenceLookup,
    ssh_alias: SshAliasResolver,
    now_ms: Clock,
}

impl Default for ForgeWebResolver {
    fn default() -> Self {
        Self::new()
    }
}

impl ForgeWebResolver {
    pub fn new() -> Self {
        ForgeWebResolver {
            cache: Arc::new(Mutex::new(Cache::default())),
            lookup: Arc::new(|resolution| {
                reference_repository_lookup(resolution, &ForgeCliRunners::default())
            }),
            ssh_alias: Arc::new(ssh_g_hostname),
            now_ms: Arc::new(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0)
            }),
        }
    }

    pub fn with_parts(lookup: ReferenceLookup, ssh_alias: SshAliasResolver) -> Self {
        ForgeWebResolver {
            lookup,
            ssh_alias,
            ..Self::new()
        }
    }

    #[cfg(test)]
    fn with_clock(mut self, now_ms: Clock) -> Self {
        self.now_ms = now_ms;
        self
    }

    /// Derived `forgeWeb` for `cwd`, or `None` for a non-git
    /// directory, no `origin`, or an unrecognized remote. Spawns
    /// the background lookup when one is due; the returned value
    /// is host-only until it settles.
    pub fn forge_web_for_cwd(&self, cwd: &str) -> Option<ForgeWeb> {
        self.forge_web_for_cwd_waiter(cwd, None)
    }

    /// [`Self::forge_web_for_cwd`] plus a waiter notified when the
    /// pending lookup settles successfully. Registration is atomic
    /// with the derivation, so a lookup settling between the
    /// snapshot and the registration cannot be missed; a waiter
    /// for an already-settled entry is not retained (the returned
    /// value already carries the reference).
    pub fn forge_web_for_cwd_waiter(
        &self,
        cwd: &str,
        waiter: Option<(String, ForgeWebWaiter)>,
    ) -> Option<ForgeWeb> {
        let remote_url = crate::workspace_git::origin_remote_url(cwd)?;
        let resolution = self.resolve_remote(&remote_url)?;
        Some(self.forge_web_for_resolution(&resolution, cwd, waiter))
    }

    /// Drop every waiter registered under `waiter_id` (workspace
    /// observation teardown: no republish may land after
    /// unsubscribe).
    pub fn cancel_waiter(&self, waiter_id: &str) {
        let mut cache = self.cache.lock().expect("forge web cache");
        for waiters in cache.waiters.values_mut() {
            waiters.remove(waiter_id);
        }
        cache.waiters.retain(|_, waiters| !waiters.is_empty());
    }

    /// Parse `origin` and derive the browsable host + forge.
    /// `None` for a remote the kernel parser does not recognize.
    pub(crate) fn resolve_remote(&self, remote_url: &str) -> Option<ForgeResolution> {
        let location = agents_forge::git_remote::parse_git_remote_location(remote_url)?;
        let mut host = location.host.clone();
        // Only SSH transports carry aliases; an https host is the
        // real host. Cloud hosts need no resolution either
        // (`ssh.github.com` maps below).
        if matches!(location.transport.as_str(), "ssh" | "scp")
            && !host.starts_with('[')
            && forge_for_host(&host).is_none()
            && host != "ssh.github.com"
        {
            if let Some(resolved) = self.resolve_alias(&host) {
                host = resolved;
            }
        }
        let forge = forge_for_host(&host).map(str::to_string);
        // Cloud SSH alias -> web host; self-hosted passes through.
        let web_host =
            agents_forge::git_remote::forge_web_host(forge.as_deref().unwrap_or_default(), &host);
        let default_port = match location.transport.as_str() {
            "https" => Some("443"),
            "http" => Some("80"),
            // ssh.github.com:443 is GitHub's documented SSH-over-
            // 443 endpoint, same instance as github.com.
            _ if host == "ssh.github.com" => Some("443"),
            _ => Some("22"),
        };
        let non_default_port = location
            .port
            .as_deref()
            .is_some_and(|port| Some(port) != default_port);
        Some(ForgeResolution {
            forge,
            host: web_host,
            repo: location.path,
            remote_url: remote_url.to_string(),
            non_default_port,
        })
    }

    fn resolve_alias(&self, alias: &str) -> Option<String> {
        if let Some(cached) = self
            .cache
            .lock()
            .expect("forge web cache")
            .aliases
            .get(alias)
        {
            return cached.clone();
        }
        let resolved = (self.ssh_alias)(alias)
            .map(|host| agents_forge::git_remote::normalize_host(&host))
            .filter(|host| valid_web_host(host));
        let mut cache = self.cache.lock().expect("forge web cache");
        if cache.aliases.len() >= 512 {
            cache.aliases.clear();
        }
        cache.aliases.insert(alias.to_string(), resolved.clone());
        resolved
    }

    fn forge_web_for_resolution(
        &self,
        resolution: &ForgeResolution,
        cwd: &str,
        waiter: Option<(String, ForgeWebWaiter)>,
    ) -> ForgeWeb {
        let forge_key = resolution.forge.as_deref().unwrap_or_default();
        let remote_key =
            agents_forge::forge_web::forge_web_remote_key(forge_key, &resolution.remote_url);
        let has_lookup = lookup_possible(resolution);
        let now = (self.now_ms)();
        let (entry, spawn) = {
            let mut cache = self.cache.lock().expect("forge web cache");
            let previous = cache.entries.get(&remote_key).cloned();
            let entry = agents_forge::forge_web::forge_web_for_resolution(
                &resolution.remote_url,
                forge_key,
                &resolution.host,
                previous.as_ref(),
                now,
                has_lookup,
            );
            // Bound the cache: distinct remotes are operator-scale,
            // but a long-lived daemon must not grow without limit.
            // Settled entries are cheap to re-derive/re-lookup.
            if cache.entries.len() >= 512 && !cache.entries.contains_key(&remote_key) {
                let in_flight = cache.in_flight.clone();
                cache.entries.retain(|key, _| in_flight.contains(key));
            }
            cache.entries.insert(remote_key.clone(), entry.clone());
            let retry_at = entry.get("retryAtMs").and_then(Value::as_i64);
            let pending = retry_at.is_some();
            if pending {
                if let Some((waiter_id, callback)) = waiter {
                    // Bounded: waiter ids are workspace-scoped,
                    // but churn must not grow the map without
                    // limit.
                    if cache.waiters.len() < 512 || cache.waiters.contains_key(&remote_key) {
                        let waiters = cache.waiters.entry(remote_key.clone()).or_default();
                        if waiters.len() < 64 || waiters.contains_key(&waiter_id) {
                            waiters.insert(waiter_id, callback);
                        }
                    }
                }
            }
            // Bounded lookup concurrency: each lookup is a thread
            // plus up to minutes of forge CLI subprocesses, and
            // reads alone trigger it. Excess remotes stay
            // host-only until a later refresh finds a free slot.
            let due = has_lookup
                && retry_at.is_some_and(|at| at <= now)
                && cache.in_flight.len() < 4
                && !cache.in_flight.contains(&remote_key);
            if due {
                cache.in_flight.insert(remote_key.clone());
            }
            (entry, due)
        };
        if spawn {
            self.spawn_lookup(
                resolution.clone(),
                cwd.to_string(),
                remote_key,
                entry.clone(),
            );
        }
        forge_web_from_entry(&entry, &resolution.host)
    }

    fn spawn_lookup(
        &self,
        resolution: ForgeResolution,
        cwd: String,
        remote_key: String,
        entry: Value,
    ) {
        let cache = self.cache.clone();
        let lookup = self.lookup.clone();
        let now_ms = self.now_ms.clone();
        std::thread::spawn(move || {
            // A panicking lookup is a failed lookup (60s retry),
            // never a wedged in-flight entry.
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| lookup(&resolution)))
                    .unwrap_or_else(|_| {
                        Err(crate::AgentsError::Other(
                            "reference-repository lookup panicked".into(),
                        ))
                    });
            let (ok, reference) = match &outcome {
                Ok(reference) => (true, reference.clone()),
                Err(_) => (false, None),
            };
            let settled = agents_forge::forge_web::resolve_forge_web_reference(
                &entry,
                &cwd,
                true,
                ok,
                reference.as_deref(),
                now_ms(),
                REFERENCE_REPOSITORY_RETRY_MS,
            );
            let waiters: Vec<ForgeWebWaiter> = {
                let mut cache = cache.lock().expect("forge web cache");
                cache.in_flight.remove(&remote_key);
                // Only settle the entry this lookup started from; a
                // remote change in the meantime keyed a fresh entry
                // under a different remoteKey and stands.
                if cache.entries.get(&remote_key) == Some(&entry) {
                    cache.entries.insert(remote_key.clone(), settled);
                }
                if ok {
                    cache
                        .waiters
                        .remove(&remote_key)
                        .map(|waiters| waiters.into_values().collect())
                        .unwrap_or_default()
                } else {
                    // Failure keeps the waiters: the retry after
                    // 60s may still enrich and republish.
                    Vec::new()
                }
            };
            for waiter in waiters {
                waiter();
            }
        });
    }
}

/// The process-wide resolver shared by git status, the workspace
/// list descriptor, and the file observer.
pub fn global() -> &'static ForgeWebResolver {
    static GLOBAL: OnceLock<ForgeWebResolver> = OnceLock::new();
    GLOBAL.get_or_init(ForgeWebResolver::new)
}

/// Forge id for a known cloud host, else `None` (self-hosted:
/// host passes through, lookup probes CLI auth).
fn forge_for_host(host: &str) -> Option<&'static str> {
    match agents_forge::git_remote::normalize_host(host).as_str() {
        "github.com" | "ssh.github.com" => Some("github"),
        "gitlab.com" => Some("gitlab"),
        "codeberg.org" => Some("codeberg"),
        "gitea.com" => Some("gitea"),
        _ => None,
    }
}

/// A resolved alias hostname worth publishing: plain hostname/IP
/// characters, never a flag-shaped or path-shaped string from a
/// hostile `ssh -G` answer.
fn valid_web_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        && host
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric())
}

/// Whether a reference lookup can name this repository at all:
/// the repo path must validate for the forge (GitLab nests; the
/// others are exactly `owner/name`). A self-hosted remote validates
/// against the nested shape until a probe picks its forge.
fn lookup_possible(resolution: &ForgeResolution) -> bool {
    if resolution.non_default_port {
        return false;
    }
    match resolution.forge.as_deref() {
        Some(forge) => crate::forge::validate_forge_repo(forge, &resolution.repo).is_ok(),
        None => crate::forge::validate_forge_repo("gitlab", &resolution.repo).is_ok(),
    }
}

fn forge_web_from_entry(entry: &Value, fallback_host: &str) -> ForgeWeb {
    let web = entry.get("forgeWeb");
    ForgeWeb {
        host: web
            .and_then(|w| w.get("host"))
            .and_then(Value::as_str)
            .unwrap_or(fallback_host)
            .to_string(),
        reference_repository: web
            .and_then(|w| w.get("referenceRepository"))
            .and_then(Value::as_str)
            .map(str::to_string),
    }
}

/// Bounded `ssh -G <alias>` hostname resolution. Argv only, 2s
/// bound, small stdout cap, secrets stripped by the shared runner.
/// The alias comes from the parsed remote host (already validated
/// hostname-shaped, never flag-shaped). A repo cannot inject
/// config here because we invoke `ssh` directly, never through
/// git — but `ssh -G` still evaluates the operator's own ssh
/// config, and OpenSSH executes `Match exec` commands while
/// evaluating it. A read-only workspace status/list refresh
/// must not run commands from the operator's config (the alias
/// that triggers the block comes from the repo's `origin`), so
/// the config files `ssh` would read are scanned first,
/// `Include`s included: if a `Match exec` is present — or the
/// config cannot be scanned completely — `ssh` is not spawned
/// at all and the alias publishes host-only. Caching the alias
/// alone would not help: the first read would still execute.
fn ssh_g_hostname(alias: &str) -> Option<String> {
    // OpenSSH locates the user config from the passwd home,
    // not $HOME (a daemon under a service manager, sudo, or a
    // scratch $HOME would otherwise scan the wrong file and
    // spawn against the unscanned real one). When the home
    // cannot be determined, fail closed (host-only) rather
    // than spawn against an unscanned config.
    let home = ssh_home()?;
    // The files OpenSSH reads, each with the base its relative
    // `Include`s resolve against (ssh_config(5): `~/.ssh` for
    // the user file, `/etc/ssh` for the system file; included
    // files inherit the origin's base).
    #[cfg_attr(not(windows), allow(unused_mut))]
    let mut configs = vec![
        (home.join(".ssh").join("config"), home.join(".ssh")),
        (
            std::path::PathBuf::from("/etc/ssh/ssh_config"),
            std::path::PathBuf::from("/etc/ssh"),
        ),
    ];
    #[cfg(windows)]
    if let Some(program_data) = std::env::var_os("PROGRAMDATA") {
        let dir = std::path::PathBuf::from(program_data).join("ssh");
        configs.push((dir.join("ssh_config"), dir));
    }
    ssh_g_hostname_with(alias, "ssh", &configs, Some(&home))
}

/// The home OpenSSH resolves `~/.ssh/config`, `~` includes,
/// and `%d` against: the passwd entry for the effective uid
/// on Linux; `$HOME`/`%USERPROFILE%` elsewhere.
#[cfg(target_os = "linux")]
fn ssh_home() -> Option<std::path::PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    // getpwuid_r: the plain getpwuid static buffer is not
    // safe to read from concurrent alias resolutions.
    let mut passwd: libc::passwd = unsafe { std::mem::zeroed() };
    let mut buffer = vec![0u8; 16 * 1024];
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    let rc = unsafe {
        libc::getpwuid_r(
            libc::getuid(),
            &mut passwd,
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    if rc != 0 || result.is_null() || passwd.pw_dir.is_null() {
        return None;
    }
    let dir = unsafe { std::ffi::CStr::from_ptr(passwd.pw_dir) };
    let home = std::path::PathBuf::from(std::ffi::OsString::from_vec(dir.to_bytes().to_vec()));
    (!home.as_os_str().is_empty()).then_some(home)
}

#[cfg(not(target_os = "linux"))]
fn ssh_home() -> Option<std::path::PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(std::path::PathBuf::from)
        .filter(|home| !home.as_os_str().is_empty())
}

fn ssh_g_hostname_with(
    alias: &str,
    program: &str,
    configs: &[(std::path::PathBuf, std::path::PathBuf)],
    home: Option<&std::path::Path>,
) -> Option<String> {
    if ssh_config_has_match_exec(configs, home, alias) {
        return None;
    }
    let args = vec!["-G".to_string(), alias.to_string()];
    let mut cmd = crate::subprocess::BoundedCommand::new(program, &args);
    cmd.timeout = std::time::Duration::from_secs(2);
    cmd.stdout_cap = 64 * 1024;
    let output = crate::subprocess::run_bounded(cmd).ok()?;
    if !output.status.success() || output.stdout_truncated {
        return None;
    }
    parse_ssh_g_hostname(&String::from_utf8_lossy(&output.stdout))
}

/// Scan cap: config trees past this are not scanned partially
/// and then trusted — the scan reports unsafe and `ssh` is
/// not spawned.
const MAX_SSH_CONFIG_FILES: usize = 256;
const MAX_SSH_CONFIG_BYTES: u64 = 4 * 1024 * 1024;
const MAX_SSH_CONFIG_FILE_BYTES: u64 = 1024 * 1024;
const MAX_SSH_INCLUDE_DEPTH: usize = 16;
const MAX_SSH_INCLUDE_ARGS: usize = 4096;
const MAX_SSH_GLOB_SCANNED: usize = 65_536;
const MAX_SSH_GLOB_PATTERN_BYTES: usize = 4096;

/// Does any config `ssh -G` would evaluate contain a
/// `Match exec` criterion, following `Include`s (relative,
/// `~`, glob, and the expandable `%d`/`%h`/`%n` tokens)?
/// Conservative by design: anything the scan cannot fully
/// account for — unreadable or oversized files, unexpandable
/// include tokens, include trees past the caps — reports
/// `true` (do not spawn). A missing file is fine: OpenSSH
/// ignores absent configs/includes the same way. Conditional
/// includes (inside `Host`/`Match` blocks) are followed
/// unconditionally: whether the block matches this alias is
/// exactly what must not be decided by running `ssh`.
fn ssh_config_has_match_exec(
    configs: &[(std::path::PathBuf, std::path::PathBuf)],
    home: Option<&std::path::Path>,
    alias: &str,
) -> bool {
    use std::collections::{HashSet, VecDeque};
    let mut queue: VecDeque<(std::path::PathBuf, std::path::PathBuf, usize)> = configs
        .iter()
        .map(|(path, base)| (path.clone(), base.clone(), 0))
        .collect();
    let mut visited: HashSet<std::path::PathBuf> = HashSet::new();
    let mut files = 0usize;
    let mut bytes = 0u64;
    let mut include_args = 0usize;
    while let Some((path, base, depth)) = queue.pop_front() {
        // Include cycles revisit a file whose contents were
        // already scanned; skipping the repeat is sound and
        // keeps the scan terminating.
        let key = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
        if !visited.insert(key) {
            continue;
        }
        let text = match crate::read_to_string_capped(&path, MAX_SSH_CONFIG_FILE_BYTES) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            // A directory matched by an include glob holds no
            // config ssh could evaluate; anything else
            // unreadable (permissions, oversized, non-regular)
            // fails closed.
            Err(_) if path.is_dir() => continue,
            Err(_) => return true,
        };
        files += 1;
        bytes += text.len() as u64;
        if files > MAX_SSH_CONFIG_FILES || bytes > MAX_SSH_CONFIG_BYTES {
            return true;
        }
        for line in text.lines() {
            let line = line.trim().trim_start_matches('\u{feff}').trim_start();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            // Keyword, then whitespace and/or `=` separator.
            let split = line
                .find(|c: char| c.is_whitespace() || c == '=')
                .unwrap_or(line.len());
            let (keyword, rest) = line.split_at(split);
            let rest = rest.trim_start_matches(|c: char| c.is_whitespace() || c == '=');
            if keyword.eq_ignore_ascii_case("match") {
                // `Match exec …`, `Match host x exec …`,
                // `Match exec=…`: an `exec` criterion token
                // anywhere in the criteria runs a command
                // during `ssh -G` evaluation. A hostname that
                // merely contains `exec` is not a criterion.
                let has_exec = rest.split_whitespace().any(|token| {
                    let token = token.trim_matches('"').to_ascii_lowercase();
                    token == "exec" || token.starts_with("exec=") || token.starts_with("exec\"")
                });
                if has_exec {
                    return true;
                }
            } else if keyword.eq_ignore_ascii_case("include") {
                if depth >= MAX_SSH_INCLUDE_DEPTH {
                    return true;
                }
                for arg in split_ssh_include_args(rest) {
                    include_args += 1;
                    if include_args > MAX_SSH_INCLUDE_ARGS || queue.len() > MAX_SSH_INCLUDE_ARGS {
                        return true;
                    }
                    let Some(paths) = expand_ssh_include(&arg, &base, home, alias) else {
                        return true;
                    };
                    for included in paths {
                        queue.push_back((included, base.clone(), depth + 1));
                    }
                }
            }
        }
    }
    false
}

/// `Include` arguments: whitespace-separated, double quotes
/// group a path containing spaces.
fn split_ssh_include_args(rest: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for c in rest.chars() {
        match c {
            '"' => quoted = !quoted,
            c if c.is_whitespace() && !quoted => {
                if !current.is_empty() {
                    args.push(std::mem::take(&mut current));
                }
            }
            c => current.push(c),
        }
    }
    if !current.is_empty() {
        args.push(current);
    }
    args
}

/// Expand one `Include` argument to the paths it names.
/// `None` = cannot account for it exactly (unexpandable `%`
/// token, `~user`, unreadable glob directory, glob past the
/// cap): the caller fails closed.
fn expand_ssh_include(
    arg: &str,
    base: &std::path::Path,
    home: Option<&std::path::Path>,
    alias: &str,
) -> Option<Vec<std::path::PathBuf>> {
    let mut expanded = String::with_capacity(arg.len());
    let mut chars = arg.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            expanded.push(c);
            continue;
        }
        match chars.next()? {
            '%' => expanded.push('%'),
            'd' => expanded.push_str(&home?.to_string_lossy()),
            'h' | 'n' => expanded.push_str(alias),
            _ => return None,
        }
    }
    let path = if expanded == "~" || expanded.starts_with("~/") {
        home?.join(expanded.trim_start_matches('~').trim_start_matches('/'))
    } else if expanded.starts_with('~') {
        return None;
    } else {
        std::path::PathBuf::from(&expanded)
    };
    let path = if path.is_absolute() {
        path
    } else {
        base.join(path)
    };
    expand_ssh_glob(&path)
}

/// Glob expansion for an include path (`*`, `?`, `[...]`),
/// component by component. No glob characters: the path
/// itself (missing is handled by the caller, like OpenSSH).
fn expand_ssh_glob(path: &std::path::Path) -> Option<Vec<std::path::PathBuf>> {
    use std::path::Component;
    let mut current = vec![std::path::PathBuf::new()];
    for component in path.components() {
        let Component::Normal(part) = component else {
            for entry in &mut current {
                entry.push(component.as_os_str());
            }
            continue;
        };
        let part = part.to_string_lossy();
        if part.len() > MAX_SSH_GLOB_PATTERN_BYTES {
            return None;
        }
        if !part.contains(['*', '?', '[']) {
            for entry in &mut current {
                entry.push(part.as_ref());
            }
            continue;
        }
        let mut next = Vec::new();
        let mut scanned = 0usize;
        for dir in &current {
            let read = match std::fs::read_dir(dir) {
                Ok(read) => read,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return None,
            };
            for entry in read {
                scanned += 1;
                if scanned > MAX_SSH_GLOB_SCANNED {
                    return None;
                }
                let entry = entry.ok()?;
                if ssh_glob_match(&part, &entry.file_name().to_string_lossy()) {
                    next.push(entry.path());
                    if next.len() > MAX_SSH_CONFIG_FILES {
                        return None;
                    }
                }
            }
        }
        current = next;
    }
    Some(current)
}

/// fnmatch-style component match: `*` any run, `?` one char,
/// `[...]` class with ranges and `!`/`^` negation. Dotfiles
/// match like OpenSSH's glob (no period special case), so a
/// hidden included file is scanned too.
fn ssh_glob_match(pattern: &str, name: &str) -> bool {
    // Memoized on (pattern index, name index): the naive
    // `*` recursion is exponential on patterns like
    // `*a*a*a*...b` against a long non-matching name, and
    // the pattern comes from an operator config file.
    fn inner(
        pattern: &[char],
        name: &[char],
        memo: &mut std::collections::HashMap<(usize, usize), bool>,
    ) -> bool {
        let key = (pattern.len(), name.len());
        if let Some(&hit) = memo.get(&key) {
            return hit;
        }
        let result = compute(pattern, name, memo);
        memo.insert(key, result);
        result
    }
    fn compute(
        pattern: &[char],
        name: &[char],
        memo: &mut std::collections::HashMap<(usize, usize), bool>,
    ) -> bool {
        let Some((&head, rest)) = pattern.split_first() else {
            return name.is_empty();
        };
        match head {
            '*' => (0..=name.len()).any(|skip| inner(rest, &name[skip..], memo)),
            '?' => !name.is_empty() && inner(rest, &name[1..], memo),
            '[' => {
                let Some((&first, _)) = name.split_first() else {
                    return false;
                };
                let mut i = 1;
                let negated = matches!(pattern.get(i), Some('!' | '^'));
                if negated {
                    i += 1;
                }
                let mut matched = false;
                let mut closed = false;
                while i < pattern.len() {
                    if pattern[i] == ']' && i > 1 {
                        closed = true;
                        break;
                    }
                    if pattern.get(i + 1) == Some(&'-')
                        && pattern.get(i + 2).is_some_and(|c| *c != ']')
                    {
                        matched |= pattern[i] <= first && first <= pattern[i + 2];
                        i += 3;
                    } else {
                        matched |= pattern[i] == first;
                        i += 1;
                    }
                }
                if !closed {
                    return first == '[' && inner(rest, &name[1..], memo);
                }
                matched != negated && inner(&pattern[i + 1..], &name[1..], memo)
            }
            c => name.first() == Some(&c) && inner(rest, &name[1..], memo),
        }
    }
    inner(
        &pattern.chars().collect::<Vec<_>>(),
        &name.chars().collect::<Vec<_>>(),
        &mut std::collections::HashMap::new(),
    )
}

fn parse_ssh_g_hostname(text: &str) -> Option<String> {
    text.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        match (parts.next(), parts.next()) {
            (Some("hostname"), Some(host)) => Some(host.to_string()),
            _ => None,
        }
    })
}

/// Forge CLI runners for the default lookup (injectable in tests).
pub struct ForgeCliRunners {
    /// `gh` with the github.com token keys preserved; used
    /// only for a github.com target.
    pub gh: crate::forge::ForgeCliRunner,
    /// `gh` with every secret stripped; used for self-hosted/
    /// GHES probe and lookup, whose host is remote-derived —
    /// the cloud token must neither satisfy the auth probe
    /// nor be routed to that host. (The default runner also
    /// strips by argv pin; this selection makes the lookup
    /// path explicit rather than relying on argv shape.)
    pub gh_strip: crate::forge::ForgeCliRunner,
    pub glab: crate::forge::ForgeCliRunner,
    pub tea: crate::forge::ForgeCliRunner,
}

impl Default for ForgeCliRunners {
    fn default() -> Self {
        ForgeCliRunners {
            gh: crate::forge::default_cli_runner("gh", crate::forge::GH_CLOUD_TOKEN_KEYS),
            gh_strip: crate::forge::default_cli_runner("gh", &[]),
            glab: crate::forge::default_cli_runner("glab", &[]),
            tea: crate::forge::default_cli_runner("tea", &[]),
        }
    }
}

/// The `gh` runner for a lookup target host: token-preserving
/// only for github.com, secret-stripped for self-hosted/GHES.
fn gh_runner_for_host<'a>(
    runners: &'a ForgeCliRunners,
    host: &str,
) -> &'a crate::forge::ForgeCliRunner {
    if crate::forge::gh_token_keys_for_host(host).is_empty() {
        &runners.gh_strip
    } else {
        &runners.gh
    }
}

/// Default reference-repository lookup with the trust gate. Cloud
/// forge: name the origin repository on that forge's CLI, pinned
/// to the cloud host. Self-hosted: probe each CLI's auth for
/// exactly this host; the first authenticated CLI owns it, and no
/// authenticated CLI is a lookup failure (60s retry), never an
/// anonymous request to a remote-derived host.
pub fn reference_repository_lookup(
    resolution: &ForgeResolution,
    runners: &ForgeCliRunners,
) -> crate::Result<Option<String>> {
    let host = resolution.host.as_str();
    let repo = resolution.repo.as_str();
    let (forge, reference) = match resolution.forge.as_deref() {
        Some("github") => ("github", github_reference(runners, host, repo)?),
        Some("gitlab") => ("gitlab", gitlab_reference(runners, host, repo)?),
        Some(forge @ ("gitea" | "codeberg")) => (forge, gitea_reference(runners, host, repo)?),
        Some(_other) => {
            return Err(crate::AgentsError::Other(
                "no reference-repository lookup for this forge".to_string(),
            ))
        }
        None => {
            // Self-hosted: the authenticated CLI decides the forge.
            // The gh probe runs secret-stripped (see `gh_strip`):
            // a github.com env token must not make an
            // unauthenticated self-hosted host look trusted.
            if crate::forge_github::GitHubClient::with_runner(
                gh_runner_for_host(runners, host).clone(),
            )
            .probe_host(host)
            {
                ("github", github_reference(runners, host, repo)?)
            } else if crate::forge_gitlab::GitLabClient::with_runner(runners.glab.clone())
                .probe_host(host)
            {
                ("gitlab", gitlab_reference(runners, host, repo)?)
            } else if crate::forge_gitea::GiteaClient::with_runner(runners.tea.clone())
                .probe_host(host)
            {
                ("gitea", gitea_reference(runners, host, repo)?)
            } else {
                return Err(crate::AgentsError::Other(
                    "no forge CLI is authenticated to this host".to_string(),
                ));
            }
        }
    };
    // The answer comes from a server: only publish a repository
    // path that validates for the forge.
    crate::forge::validate_forge_repo(forge, &reference).map_err(crate::AgentsError::Other)?;
    Ok(Some(reference))
}

fn github_reference(runners: &ForgeCliRunners, host: &str, repo: &str) -> crate::Result<String> {
    // Existing repository view, pinned to the host so `gh` cannot
    // fall back to the operator's default login instance. A
    // self-hosted host reads through the secret-stripped runner.
    let client =
        crate::forge_github::GitHubClient::with_runner(gh_runner_for_host(runners, host).clone())
            .pinned(host);
    Ok(client.repository(repo)?.reference_repository().to_string())
}

fn gitlab_reference(runners: &ForgeCliRunners, host: &str, repo: &str) -> crate::Result<String> {
    crate::forge_gitlab::GitLabClient::with_runner(runners.glab.clone())
        .reference_repository(host, repo)
}

fn gitea_reference(runners: &ForgeCliRunners, host: &str, repo: &str) -> crate::Result<String> {
    crate::forge_gitea::GiteaClient::with_runner(runners.tea.clone())
        .reference_repository(host, repo)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    fn git(dir: &Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_COMMON_DIR")
            .env_remove("GIT_INDEX_FILE")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    fn repo_with_origin(origin: Option<&str>) -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        if let Some(origin) = origin {
            git(dir.path(), &["remote", "add", "origin", origin]);
        }
        let cwd = dir.path().to_string_lossy().into_owned();
        (dir, cwd)
    }

    fn no_alias() -> SshAliasResolver {
        Arc::new(|_| None)
    }

    /// Poll until the background lookup settles into `pred`.
    fn wait_for(
        resolver: &ForgeWebResolver,
        cwd: &str,
        pred: impl Fn(&ForgeWeb) -> bool,
    ) -> ForgeWeb {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let web = resolver.forge_web_for_cwd(cwd).expect("forgeWeb");
            if pred(&web) {
                return web;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "lookup never settled: {web:?}"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    #[test]
    fn host_derivation_cloud_alias_self_hosted_and_omit() {
        let lookup: ReferenceLookup = Arc::new(|_| Ok(None));
        let alias: SshAliasResolver = Arc::new(|host| match host {
            "github.com-work" => Some("ssh.github.com".to_string()),
            "git-alias" => Some("git.corp.example.com".to_string()),
            _ => None,
        });
        let resolver = ForgeWebResolver::with_parts(lookup, alias);

        // ssh.github.com -> github.com without an alias lookup.
        let (_d, cwd) = repo_with_origin(Some("git@ssh.github.com:me/fork.git"));
        assert_eq!(resolver.forge_web_for_cwd(&cwd).unwrap().host, "github.com");
        // ssh -G alias resolves, then the cloud mapping applies.
        let (_d, cwd) = repo_with_origin(Some("git@github.com-work:me/fork.git"));
        assert_eq!(resolver.forge_web_for_cwd(&cwd).unwrap().host, "github.com");
        // Self-hosted alias target and direct self-hosted pass through.
        let (_d, cwd) = repo_with_origin(Some("git@git-alias:team/app.git"));
        assert_eq!(
            resolver.forge_web_for_cwd(&cwd).unwrap().host,
            "git.corp.example.com"
        );
        let (_d, cwd) = repo_with_origin(Some("https://git.corp.example.com/team/app.git"));
        assert_eq!(
            resolver.forge_web_for_cwd(&cwd).unwrap().host,
            "git.corp.example.com"
        );
        // Omit: no origin, unrecognized remote, non-git directory.
        let (_d, cwd) = repo_with_origin(None);
        assert_eq!(resolver.forge_web_for_cwd(&cwd), None);
        let (_d, cwd) = repo_with_origin(Some("/srv/repos/app.git"));
        assert_eq!(resolver.forge_web_for_cwd(&cwd), None);
        let (_d, cwd) = repo_with_origin(Some("file:///srv/repos/app.git"));
        assert_eq!(resolver.forge_web_for_cwd(&cwd), None);
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            resolver.forge_web_for_cwd(&dir.path().to_string_lossy()),
            None
        );
    }

    #[test]
    fn fork_reference_settles_in_background_and_caches() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        // Block the lookup until released: the first publish must
        // be host-only and must not wait for it.
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let lookup: ReferenceLookup = Arc::new(move |resolution| {
            counted.fetch_add(1, Ordering::SeqCst);
            assert_eq!(resolution.forge.as_deref(), Some("github"));
            assert_eq!(resolution.host, "github.com");
            assert_eq!(resolution.repo, "me/fork");
            let _ = release_rx
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(5));
            Ok(Some("up/repo".to_string()))
        });
        let resolver = ForgeWebResolver::with_parts(lookup, no_alias());
        let (_d, cwd) = repo_with_origin(Some("git@github.com:me/fork.git"));

        // First publish is host-only; the reference follows.
        let first = resolver.forge_web_for_cwd(&cwd).unwrap();
        assert_eq!(first.host, "github.com");
        assert_eq!(first.reference_repository, None);
        release_tx.send(()).unwrap();
        let settled = wait_for(&resolver, &cwd, |web| {
            web.reference_repository.as_deref() == Some("up/repo")
        });
        assert_eq!(settled.host, "github.com");
        // Cached for as long as the remote stays the same.
        assert_eq!(resolver.forge_web_for_cwd(&cwd).unwrap(), settled);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn waiter_notified_on_settle_and_remote_change_resets() {
        let lookup: ReferenceLookup = Arc::new(|resolution| {
            Ok(Some(match resolution.repo.as_str() {
                "me/fork" => "up/repo".to_string(),
                other => format!("up/{other}"),
            }))
        });
        let resolver = Arc::new(ForgeWebResolver::with_parts(lookup, no_alias()));
        let (dir, cwd) = repo_with_origin(Some("git@github.com:me/fork.git"));
        let notified = Arc::new(AtomicUsize::new(0));
        let counter = notified.clone();
        let waiter: ForgeWebWaiter = Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
        resolver
            .forge_web_for_cwd_waiter(&cwd, Some(("ws-1".into(), waiter)))
            .unwrap();
        wait_for(&resolver, &cwd, |web| web.reference_repository.is_some());
        // Waiter fires after the cache settles; poll briefly.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while notified.load(Ordering::SeqCst) == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "waiter never notified"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(notified.load(Ordering::SeqCst), 1);

        // Remote change: new remoteKey, host-only again, fresh lookup.
        git(
            dir.path(),
            &["remote", "set-url", "origin", "git@github.com:me/other.git"],
        );
        let settled = wait_for(&resolver, &cwd, |web| {
            web.reference_repository.as_deref() == Some("up/me/other")
        });
        assert_eq!(settled.host, "github.com");
    }

    #[test]
    fn failure_retries_only_after_sixty_seconds() {
        let now = Arc::new(AtomicI64::new(1_000_000));
        let clock = now.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let lookup: ReferenceLookup = Arc::new(move |_| {
            let n = counted.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                Err(crate::AgentsError::Other("signed out".into()))
            } else {
                Ok(Some("up/repo".to_string()))
            }
        });
        let resolver = ForgeWebResolver::with_parts(lookup, no_alias())
            .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
        let (_d, cwd) = repo_with_origin(Some("git@github.com:me/fork.git"));

        let first = resolver.forge_web_for_cwd(&cwd).unwrap();
        assert_eq!(first.reference_repository, None);
        // Let the failed lookup settle, then refresh inside the
        // retry window: still host-only, no second lookup.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while calls.load(Ordering::SeqCst) == 0 {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
        now.store(
            1_000_000 + REFERENCE_REPOSITORY_RETRY_MS - 1,
            Ordering::SeqCst,
        );
        assert_eq!(
            resolver
                .forge_web_for_cwd(&cwd)
                .unwrap()
                .reference_repository,
            None
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // Once a minute has passed the next refresh retries.
        now.store(1_000_000 + REFERENCE_REPOSITORY_RETRY_MS, Ordering::SeqCst);
        let settled = wait_for(&resolver, &cwd, |web| {
            web.reference_repository.as_deref() == Some("up/repo")
        });
        assert_eq!(settled.host, "github.com");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    type Recorded = Arc<Mutex<Vec<Vec<String>>>>;

    fn fake_runner(
        recorded: &Recorded,
        respond: impl Fn(&str) -> crate::Result<String> + Send + Sync + 'static,
    ) -> crate::forge::ForgeCliRunner {
        let recorded = recorded.clone();
        Arc::new(move |args: &[String]| {
            recorded.lock().unwrap().push(args.to_vec());
            respond(&args.join(" "))
        })
    }

    fn failing_runner(recorded: &Recorded) -> crate::forge::ForgeCliRunner {
        fake_runner(recorded, |joined| {
            Err(crate::AgentsError::Other(format!("unexpected: {joined}")))
        })
    }

    fn resolution(forge: Option<&str>, host: &str, repo: &str) -> ForgeResolution {
        ForgeResolution {
            forge: forge.map(str::to_string),
            host: host.to_string(),
            repo: repo.to_string(),
            remote_url: format!("git@{host}:{repo}.git"),
            non_default_port: false,
        }
    }

    #[test]
    fn default_lookup_github_gitlab_gitea_fork_parents() {
        // GitHub: existing repository view, pinned to the cloud
        // host, naming the origin repository.
        let calls: Recorded = Arc::default();
        let runners = ForgeCliRunners {
            gh: fake_runner(&calls, |joined| {
                assert_eq!(
                    joined,
                    "repo view github.com/me/fork --json nameWithOwner,defaultBranchRef,parent,url"
                );
                Ok(r#"{"nameWithOwner":"me/fork","defaultBranchRef":{"name":"main"},"parent":{"nameWithOwner":"up/repo","defaultBranchRef":{"name":"main"},"parent":null,"url":"https://github.com/up/repo"},"url":"https://github.com/me/fork"}"#.to_string())
            }),
            // github.com reads through the token-preserving
            // runner; the stripped runner must not be used.
            gh_strip: failing_runner(&calls),
            glab: failing_runner(&calls),
            tea: failing_runner(&calls),
        };
        assert_eq!(
            reference_repository_lookup(
                &resolution(Some("github"), "github.com", "me/fork"),
                &runners
            )
            .unwrap()
            .as_deref(),
            Some("up/repo")
        );

        // GitLab: glab api pinned by --hostname, origin project
        // URL-encoded (nested groups included), forked_from wins.
        let calls: Recorded = Arc::default();
        let runners = ForgeCliRunners {
            gh: failing_runner(&calls),
            gh_strip: failing_runner(&calls),
            glab: fake_runner(&calls, |joined| {
                assert_eq!(
                    joined,
                    "api --hostname gitlab.com projects/group%2Fsub%2Ffork"
                );
                Ok(r#"{"path_with_namespace":"group/sub/fork","forked_from_project":{"path_with_namespace":"up/sub/project"}}"#.to_string())
            }),
            tea: failing_runner(&calls),
        };
        assert_eq!(
            reference_repository_lookup(
                &resolution(Some("gitlab"), "gitlab.com", "group/sub/fork"),
                &runners
            )
            .unwrap()
            .as_deref(),
            Some("up/sub/project")
        );

        // Gitea family: tea login matched by URL host, api selects
        // that login and names the origin repository, parent wins.
        let calls: Recorded = Arc::default();
        let runners = ForgeCliRunners {
            gh: failing_runner(&calls),
            gh_strip: failing_runner(&calls),
            glab: failing_runner(&calls),
            tea: fake_runner(&calls, |joined| {
                match joined {
                "login list" => Ok(
                    "│ NAME │ URL │ SSHHOST │ USER │\n│ codeberg │ https://codeberg.org │ codeberg.org │ me │\n│ other │ https://git.example.com │ git.example.com │ me │"
                        .to_string(),
                ),
                "api --login codeberg /repos/me/fork" => Ok(
                    r#"{"full_name":"me/fork","parent":{"full_name":"up/repo"}}"#.to_string(),
                ),
                other => Err(crate::AgentsError::Other(format!("unexpected: {other}"))),
            }
            }),
        };
        assert_eq!(
            reference_repository_lookup(
                &resolution(Some("codeberg"), "codeberg.org", "me/fork"),
                &runners
            )
            .unwrap()
            .as_deref(),
            Some("up/repo")
        );
    }

    #[test]
    fn default_lookup_self_hosted_trust_gate() {
        // No CLI authenticated to the self-hosted host: failure
        // (60s retry), and no repository read is attempted.
        let calls: Recorded = Arc::default();
        let unauthenticated = |calls: &Recorded| {
            fake_runner(calls, |_| {
                Err(crate::AgentsError::Other("not logged in".into()))
            })
        };
        let runners = ForgeCliRunners {
            gh: failing_runner(&calls),
            gh_strip: unauthenticated(&calls),
            glab: unauthenticated(&calls),
            tea: fake_runner(&calls, |joined| match joined {
                "login list" => Ok("│ other │ https://git.example.com │ x │ me │".to_string()),
                other => Err(crate::AgentsError::Other(format!("unexpected: {other}"))),
            }),
        };
        let err = reference_repository_lookup(
            &resolution(None, "git.corp.example.com", "me/fork"),
            &runners,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("no forge CLI is authenticated"),
            "{err}"
        );
        let joined: Vec<String> = calls
            .lock()
            .unwrap()
            .iter()
            .map(|args| args.join(" "))
            .collect();
        assert_eq!(
            joined,
            vec![
                "auth status --hostname git.corp.example.com",
                "auth status --hostname git.corp.example.com",
                "login list",
            ]
        );

        // glab authenticated to the self-hosted host owns the
        // lookup; the read stays pinned to that host.
        let calls: Recorded = Arc::default();
        let runners = ForgeCliRunners {
            gh: failing_runner(&calls),
            gh_strip: unauthenticated(&calls),
            glab: fake_runner(&calls, |joined| {
                match joined {
                "auth status --hostname git.corp.example.com" => Ok("Logged in".to_string()),
                "api --hostname git.corp.example.com projects/me%2Ffork" => Ok(
                    r#"{"path_with_namespace":"me/fork","forked_from_project":{"path_with_namespace":"up/repo"}}"#
                        .to_string(),
                ),
                other => Err(crate::AgentsError::Other(format!("unexpected: {other}"))),
            }
            }),
            tea: failing_runner(&calls),
        };
        assert_eq!(
            reference_repository_lookup(
                &resolution(None, "git.corp.example.com", "me/fork"),
                &runners
            )
            .unwrap()
            .as_deref(),
            Some("up/repo")
        );

        // A server answer that is not a valid repository path is
        // never published.
        let calls: Recorded = Arc::default();
        let runners = ForgeCliRunners {
            gh: failing_runner(&calls),
            gh_strip: failing_runner(&calls),
            glab: fake_runner(&calls, |_| {
                Ok(r#"{"path_with_namespace":"../../etc"}"#.to_string())
            }),
            tea: failing_runner(&calls),
        };
        assert!(reference_repository_lookup(
            &resolution(Some("gitlab"), "gitlab.com", "me/fork"),
            &runners
        )
        .is_err());
    }

    #[test]
    fn self_hosted_github_lookup_uses_stripped_runner() {
        // GHES authenticated in gh's own config owns the lookup,
        // and both probe and read run through the
        // secret-stripped runner: the token-preserving runner
        // (github.com only) is never invoked for this host.
        let calls: Recorded = Arc::default();
        let runners = ForgeCliRunners {
            gh: failing_runner(&calls),
            gh_strip: fake_runner(&calls, |joined| {
                match joined {
                "auth status --hostname ghe.corp.example" => Ok("Logged in".to_string()),
                "repo view ghe.corp.example/me/fork --json nameWithOwner,defaultBranchRef,parent,url" => Ok(
                    r#"{"nameWithOwner":"me/fork","defaultBranchRef":{"name":"main"},"parent":{"nameWithOwner":"up/repo","defaultBranchRef":{"name":"main"},"parent":null,"url":"https://ghe.corp.example/up/repo"},"url":"https://ghe.corp.example/me/fork"}"#
                        .to_string(),
                ),
                other => Err(crate::AgentsError::Other(format!("unexpected: {other}"))),
            }
            }),
            glab: failing_runner(&calls),
            tea: failing_runner(&calls),
        };
        assert_eq!(
            reference_repository_lookup(&resolution(None, "ghe.corp.example", "me/fork"), &runners)
                .unwrap()
                .as_deref(),
            Some("up/repo")
        );
    }

    #[test]
    fn ssh_g_hostname_parse() {
        assert_eq!(
            parse_ssh_g_hostname("user git\nhostname ssh.github.com\nport 443\n").as_deref(),
            Some("ssh.github.com")
        );
        assert_eq!(parse_ssh_g_hostname("user git\n"), None);
    }

    /// Write `home/.ssh/config` (plus extra files) and scan it
    /// the way `ssh_g_hostname` scans the operator config.
    fn scan_config(home: &Path, config: &str) -> bool {
        let ssh_dir = home.join(".ssh");
        std::fs::create_dir_all(&ssh_dir).unwrap();
        std::fs::write(ssh_dir.join("config"), config).unwrap();
        ssh_config_has_match_exec(
            &[(ssh_dir.join("config"), ssh_dir)],
            Some(home),
            "git-alias",
        )
    }

    #[test]
    fn ssh_glob_match_is_not_exponential_and_scan_caps_args() {
        let pattern = format!("{}b", "*a".repeat(30));
        assert!(!ssh_glob_match(&pattern, &"a".repeat(200)));
        assert!(ssh_glob_match(&pattern, &format!("{}b", "a".repeat(200))));
        // Semantics preserved: class, negation, unterminated.
        assert!(ssh_glob_match("[a-c]x", "bx"));
        assert!(!ssh_glob_match("[!a-c]x", "bx"));
        assert!(ssh_glob_match("[a", "[a"));
        assert!(ssh_glob_match("?.conf", "a.conf"));
        // Include arg flood fails closed.
        let home = tempfile::tempdir().unwrap();
        let flood = format!("Include {}\n", "nope.conf ".repeat(5000));
        assert!(scan_config(home.path(), &flood));
    }

    #[test]
    fn ssh_config_scanner_match_exec_variants() {
        let home = tempfile::tempdir().unwrap();
        // Direct and combined criteria, `=` separators, case.
        assert!(scan_config(
            home.path(),
            "Match exec \"touch /tmp/pwned\"\n  HostName x\n"
        ));
        assert!(scan_config(
            home.path(),
            "match host git-alias exec \"touch /tmp/pwned\"\n"
        ));
        assert!(scan_config(home.path(), "Match=exec \"id\"\n"));
        assert!(scan_config(home.path(), "Match exec=\"id\"\n"));
        // Not a criterion: comment, hostname containing exec,
        // ordinary Match/Host blocks.
        assert!(!scan_config(
            home.path(),
            "# Match exec \"id\"\nHost git-alias\n  HostName git.corp.example.com\n"
        ));
        assert!(!scan_config(
            home.path(),
            "Match host exec.example.com\n  User git\n"
        ));
        assert!(!scan_config(
            home.path(),
            "Match user git\n  IdentityFile ~/.ssh/id\n"
        ));
        // Missing config is fine (OpenSSH ignores it too).
        let empty = tempfile::tempdir().unwrap();
        assert!(!ssh_config_has_match_exec(
            &[(empty.path().join(".ssh/config"), empty.path().join(".ssh"))],
            Some(empty.path()),
            "git-alias",
        ));
    }

    #[test]
    fn ssh_config_scanner_follows_includes() {
        let home = tempfile::tempdir().unwrap();
        let ssh_dir = home.path().join(".ssh");
        std::fs::create_dir_all(ssh_dir.join("conf.d")).unwrap();
        // Relative include (against ~/.ssh) carrying the exec.
        std::fs::write(
            ssh_dir.join("extra.conf"),
            "Match exec \"touch /tmp/pwned\"\n",
        )
        .unwrap();
        assert!(scan_config(home.path(), "Include extra.conf\n"));
        // Glob include, nested through a second include
        // (relative includes resolve against ~/.ssh, the
        // origin base, not the included file's directory).
        std::fs::write(
            ssh_dir.join("conf.d").join("a.conf"),
            "Include extra.conf\n",
        )
        .unwrap();
        assert!(scan_config(home.path(), "Include conf.d/*.conf\n"));
        // ~/ include and %d include resolve against the home.
        assert!(scan_config(home.path(), "Include ~/.ssh/extra.conf\n"));
        assert!(scan_config(home.path(), "Include %d/.ssh/extra.conf\n"));
        // Missing include and include cycle: no exec, no hang.
        assert!(!scan_config(home.path(), "Include nope.conf\n"));
        std::fs::write(ssh_dir.join("loop.conf"), "Include loop.conf\n").unwrap();
        assert!(!scan_config(home.path(), "Include loop.conf\n"));
        // Unexpandable include token fails closed: the file it
        // names could carry a Match exec the scan cannot see.
        assert!(scan_config(home.path(), "Include %r.conf\n"));
        assert!(scan_config(home.path(), "Include ~other/.ssh/config\n"));
    }

    #[cfg(unix)]
    #[test]
    fn status_read_does_not_spawn_ssh_when_config_has_match_exec() {
        // Fake `ssh` that leaves a marker if spawned. The
        // status-read path (forge_web_for_cwd -> alias
        // resolution) must not spawn it when the config
        // carries a Match exec (here via an Include): the
        // alias publishes host-only instead. Without the
        // Match exec the same path resolves through ssh.
        use std::os::unix::fs::PermissionsExt;
        let home = tempfile::tempdir().unwrap();
        let ssh_dir = home.path().join(".ssh");
        std::fs::create_dir_all(&ssh_dir).unwrap();
        std::fs::write(
            ssh_dir.join("extra.conf"),
            "Match exec \"touch /tmp/pwned\"\n",
        )
        .unwrap();
        std::fs::write(
            ssh_dir.join("config"),
            "Include extra.conf\nHost git-alias\n  HostName git.corp.example.com\n",
        )
        .unwrap();
        let marker = home.path().join("ssh-spawned");
        let fake_ssh = home.path().join("fake-ssh");
        std::fs::write(
            &fake_ssh,
            format!(
                "#!/bin/sh\ntouch '{}'\necho 'hostname git.corp.example.com'\n",
                marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_ssh, std::fs::Permissions::from_mode(0o755)).unwrap();

        let configs = vec![(ssh_dir.join("config"), ssh_dir.clone())];
        let home_path = home.path().to_path_buf();
        let fake_program = fake_ssh.to_string_lossy().into_owned();
        let alias: SshAliasResolver = Arc::new(move |host| {
            ssh_g_hostname_with(host, &fake_program, &configs, Some(&home_path))
        });
        let resolver = ForgeWebResolver::with_parts(Arc::new(|_| Ok(None)), alias);
        let (_d, cwd) = repo_with_origin(Some("git@git-alias:team/app.git"));
        let web = resolver.forge_web_for_cwd(&cwd).unwrap();
        assert_eq!(web.host, "git-alias", "host-only when ssh is not spawned");
        assert!(!marker.exists(), "fake ssh must not spawn on a status read");

        // Positive control: same fake ssh, config without the
        // Match exec include — resolution spawns and resolves.
        std::fs::write(
            ssh_dir.join("config"),
            "Host git-alias\n  HostName git.corp.example.com\n",
        )
        .unwrap();
        let configs = vec![(ssh_dir.join("config"), ssh_dir.clone())];
        let home_path = home.path().to_path_buf();
        let fake_program = fake_ssh.to_string_lossy().into_owned();
        let alias: SshAliasResolver = Arc::new(move |host| {
            ssh_g_hostname_with(host, &fake_program, &configs, Some(&home_path))
        });
        let resolver = ForgeWebResolver::with_parts(Arc::new(|_| Ok(None)), alias);
        let web = resolver.forge_web_for_cwd(&cwd).unwrap();
        assert_eq!(web.host, "git.corp.example.com");
        assert!(marker.exists(), "fake ssh spawns when config is clean");
    }

    #[test]
    fn non_default_port_remote_publishes_host_only() {
        let resolver = ForgeWebResolver::with_parts(
            Arc::new(|_| panic!("lookup must not run for non-default port")),
            Arc::new(|_| None),
        );
        let resolution = resolver
            .resolve_remote("https://git.example.com:8443/o/r.git")
            .unwrap();
        assert!(resolution.non_default_port);
        assert!(!lookup_possible(&resolution));
        let default = resolver
            .resolve_remote("https://git.example.com:443/o/r.git")
            .unwrap();
        assert!(!default.non_default_port);
        let ssh443 = resolver
            .resolve_remote("ssh://git@ssh.github.com:443/o/r.git")
            .unwrap();
        assert!(!ssh443.non_default_port);
    }
}
