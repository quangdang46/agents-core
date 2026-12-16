//! Forge integrations — adapter registry boundary.
//!
//! Port of `packages/server/src/services/forge-registry.ts`
//! (`ForgeRegistry`, `ForgeAdapterRegistration`, `parseForgeId`,
//! `matchesCloudHost`, `defaultForgeRegistry`) and the forge-definition
//! cloud hosts from `packages/protocol/src/forge-manifest.ts`.
//!
//! The forge clients live in `forge_github.rs`, `forge_gitlab.rs`, and
//! `forge_gitea.rs` (argv-only over `gh`/`glab`/`tea`); this module is
//! the registry boundary they register with. Git remote parsing lives
//! in `agents-forge`.
//!
//! The registry is generic over the service type `S` so the boundary can
//! be tested without any forge client: register adapters, resolve them by
//! id or host, probe hosts.

use std::collections::HashMap;
use std::sync::Arc;

/// Check-result trait constants (docs/forge-providers.md): producers
/// and consumers share these instead of string literals so
/// classification and emission cannot drift apart. Traits refine the
/// stable normalized check `status`; consumers ignore unknown traits.
pub const CHECK_TRAIT_MANUAL: &str = "manual";
pub const CHECK_TRAIT_ACTION_REQUIRED: &str = "action_required";
pub const CHECK_TRAIT_WARNING: &str = "warning";

/// One check result normalized to the forge-neutral shape
/// (docs/forge-providers.md): stable `status` for aggregation, open
/// `traits` refinements, provider-native detail in `raw_status`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NormalizedCheck {
    pub name: String,
    pub status: String,
    pub traits: Vec<String>,
    pub raw_status: String,
    pub link: Option<String>,
}

/// Aggregate normalized checks: any failure wins, then any pending,
/// then success; no checks is `none`, never a fabricated pass.
pub fn aggregate_checks(checks: &[NormalizedCheck]) -> &'static str {
    if checks.is_empty() {
        return "none";
    }
    if checks.iter().any(|c| c.status == "failure") {
        return "failure";
    }
    if checks.iter().any(|c| c.status == "pending") {
        return "pending";
    }
    "success"
}

/// Injectable forge CLI runner (argv only, never a shell).
pub type ForgeCliRunner = Arc<dyn Fn(&[String]) -> crate::Result<String> + Send + Sync>;
/// Same, in a working directory (checkout).
pub type ForgeCliCwdRunner =
    Arc<dyn Fn(&[String], &std::path::Path) -> crate::Result<String> + Send + Sync>;

/// Default runner for a forge CLI: 60s bound, secret env stripped
/// except `preserve_env` (gh needs its token vars to authenticate;
/// glab/tea keep auth in their own config, so they preserve none).
///
/// Non-checkout operations run in a neutral directory
/// (`std::env::temp_dir`), never the daemon/CLI process cwd: every
/// operation names its repository explicitly, and inheriting the
/// process cwd would let a checkout the operator happens to sit in
/// (its git config, remotes, or a repo-local forge CLI config)
/// influence an operation addressed elsewhere. Checkout is the one
/// operation that needs a real directory; it uses
/// [`default_cli_cwd_runner`] with the validated target cwd.
pub fn default_cli_runner(
    binary: &'static str,
    preserve_env: &'static [&'static str],
) -> ForgeCliRunner {
    Arc::new(move |args: &[String]| {
        crate::subprocess::run_cli_text(
            binary,
            args,
            Some(std::env::temp_dir()),
            std::time::Duration::from_secs(60),
            preserve_env,
        )
    })
}

/// Default checkout runner: 300s bound in `cwd`.
pub fn default_cli_cwd_runner(
    binary: &'static str,
    preserve_env: &'static [&'static str],
) -> ForgeCliCwdRunner {
    Arc::new(move |args: &[String], cwd: &std::path::Path| {
        crate::subprocess::run_cli_text(
            binary,
            args,
            Some(cwd.to_path_buf()),
            std::time::Duration::from_secs(300),
            preserve_env,
        )
    })
}

/// Normalize a forge id the way TS `parseForgeId` does: trim, lowercase,
/// then require `^[a-z0-9][a-z0-9._-]*$`. Returns `None` for invalid ids.
pub fn parse_forge_id(forge: &str) -> Option<String> {
    if forge.len() > 64 {
        return None;
    }
    let normalized = forge.trim().to_ascii_lowercase();
    if normalized.is_empty() {
        return None;
    }
    let mut chars = normalized.chars();
    let first = chars.next()?;
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return None;
    }
    if !normalized
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.' || c == '_' || c == '-')
    {
        return None;
    }
    Some(normalized)
}

/// Normalize a hostname for comparison. Delegates to the
/// contract-tested kernel implementation; kernel semantics win, so
/// trimming is JS `trim()`, all trailing dots are stripped, and
/// lowercasing is Unicode, not ASCII-only.
pub fn normalize_host(host: &str) -> String {
    agents_forge::git_remote::normalize_host(host)
}

/// One row per forge: (forge id, manifest cloud hosts, explicit-host
/// trust-gate hosts). The two host lists differ on purpose and must
/// not be merged: the manifest list (forge-manifest.ts) drives
/// host->forge recognition (`codeberg` is its own forge id there,
/// `gitea` has no manifest cloud host), while the trust gate is the
/// set an untrusted caller may name explicitly for a forge RPC
/// (`gitea` RPCs serve both codeberg.org and gitea.com). The third
/// table, `agents_forge::git_remote::forge_cloud_hosts`, is the
/// contract-tested remote-parsing view (adds `ssh.github.com`,
/// splits gitea/codeberg) and stays separate.
const FORGE_HOST_TABLE: &[(&str, &[&str], &[&str])] = &[
    ("github", &["github.com"], &["github.com"]),
    ("gitlab", &["gitlab.com"], &["gitlab.com"]),
    ("codeberg", &["codeberg.org"], &[]),
    ("gitea", &[], &["codeberg.org", "gitea.com"]),
];

/// Cloud hosts a forge is known by, from the forge manifest
/// (`packages/protocol/src/forge-manifest.ts`). Forges with no cloud hosts
/// (Forgejo) are recognized only by runtime probe.
pub fn cloud_hosts_for(forge_id: &str) -> &'static [&'static str] {
    FORGE_HOST_TABLE
        .iter()
        .find(|(id, _, _)| *id == forge_id)
        .map(|(_, manifest, _)| *manifest)
        .unwrap_or(&[])
}

/// Forge trust-gate field caps (bytes), shared by the daemon
/// dispatch gate and the CLI parity gate: caller strings ride
/// into forge CLI argv, so an unbounded repo/title/body is an
/// unbounded argv (and error echo) from a less-trusted caller.
pub const MAX_FORGE_REPO_BYTES: usize = 512;
pub const MAX_FORGE_TITLE_BYTES: usize = 1024;
pub const MAX_FORGE_BODY_BYTES: usize = 64 * 1024;
/// Host cap: the DNS name limit. Enum cap (`state`/`method`):
/// every legitimate value is a short lowercase word.
pub const MAX_FORGE_HOST_BYTES: usize = 253;
pub const MAX_FORGE_ENUM_BYTES: usize = 32;

/// Forge id safe to name in an error: only the known ids are
/// echoed; a caller-invented segment (the daemon gate derives
/// it from the RPC type) reads as plain `forge`, however long
/// or control-laden it was.
fn forge_label(forge_id: &str) -> &str {
    match forge_id {
        "github" | "gitlab" | "gitea" | "codeberg" => forge_id,
        _ => "forge",
    }
}

/// Validate a forge enum field (`state`, `method`): capped, no
/// control characters. The error names the field and the
/// allowed values are the caller's to state; the rejected value
/// is never echoed (it is caller-controlled and, before this
/// cap, frame-sized).
pub fn validate_forge_enum_field(field: &str, value: &str) -> Result<(), String> {
    if value.len() > MAX_FORGE_ENUM_BYTES || value.chars().any(|c| c.is_control()) {
        return Err(format!(
            "forge '{field}' must be at most {MAX_FORGE_ENUM_BYTES} bytes without control characters"
        ));
    }
    Ok(())
}

/// Refuse one forge text field over its cap. The error names
/// the field and the cap, never the value.
pub fn validate_forge_field_cap(field: &str, value: &str, max_bytes: usize) -> Result<(), String> {
    if value.len() > max_bytes {
        return Err(format!("forge '{field}' exceeds {max_bytes} byte limit"));
    }
    Ok(())
}

/// Validate a forge repository path from an untrusted caller.
/// GitHub/Gitea: exactly `owner/name`. GitLab: `group[/subgroup…]/project`.
/// Host-qualified paths (`host/owner/repo`), URLs, flag-shaped
/// (`-…`), whitespace/control, `@`/`:` and `.`/`..` segments are
/// refused: the host is never caller-selected through the repo
/// string (trust gate, docs/forge-providers.md). The error
/// never echoes the repo: it is caller-controlled and, before
/// the cap, arbitrarily long.
pub fn validate_forge_repo(forge_id: &str, repo: &str) -> Result<(), String> {
    validate_forge_field_cap("repo", repo, MAX_FORGE_REPO_BYTES)?;
    let segments: Vec<&str> = repo.split('/').collect();
    let count_ok = match forge_id {
        "gitlab" => segments.len() >= 2,
        _ => segments.len() == 2,
    };
    let part_ok = |part: &str| {
        !part.is_empty()
            && part != "."
            && part != ".."
            && !part.starts_with('-')
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    if !count_ok || !segments.iter().all(|part| part_ok(part)) {
        return Err(format!(
            "invalid {} repo: expected {}",
            forge_label(forge_id),
            if forge_id == "gitlab" {
                "group[/subgroup]/project"
            } else {
                "owner/name"
            }
        ));
    }
    Ok(())
}

/// Validate an explicit forge host from an untrusted caller.
/// Only GitHub's cloud host is accepted: `gh` pinning is wired
/// (host-qualified `--repo HOST/owner/repo`, `api --hostname`),
/// so an explicit `github.com` really operates on github.com
/// even when the operator default points at GHES. Every other
/// explicit host is refused rather than validate-then-ignored:
/// glab/tea pinning is not wired/proven yet. Omit `host` to use
/// the operator-configured CLI default (incl. self-hosted).
/// Returns the normalized host: callers must pin with the
/// returned value, never the raw caller string (`GitHub.COM.`
/// validates as github.com but is not a usable pin).
pub fn validate_forge_host(forge_id: &str, host: &str) -> Result<String, String> {
    // Cap/control-check before normalizing (which copies) and
    // never echo the host: it is caller-controlled and was
    // frame-sized in the error before this gate.
    if host.len() > MAX_FORGE_HOST_BYTES || host.chars().any(|c| c.is_control()) {
        return Err(format!(
            "forge 'host' must be at most {MAX_FORGE_HOST_BYTES} bytes without control characters"
        ));
    }
    let normalized = normalize_host(host);
    if forge_id == "github" && normalized == "github.com" {
        return Ok(normalized);
    }
    let cloud: &[&str] = FORGE_HOST_TABLE
        .iter()
        .find(|(id, _, _)| *id == forge_id)
        .map(|(_, _, trust)| *trust)
        .unwrap_or(&[]);
    if cloud.iter().any(|h| normalize_host(h) == normalized) {
        Err(format!(
            "explicit forge host is not supported yet (host pinning is not wired for {}); omit 'host' to use the operator-configured CLI default",
            forge_label(forge_id)
        ))
    } else {
        Err(format!(
            "forge host is not a known {} cloud host; omit 'host' to use the operator-configured CLI default",
            forge_label(forge_id)
        ))
    }
}

/// How a forge adapter is registered. Mirrors TS `ForgeAdapterRegistration`.
/// `create_service` builds the adapter's service object; `matches_host`
/// answers synchronously from the manifest's cloud hosts; `probe_host` is
/// the async fallback for self-hosted instances (GHES, self-hosted GitLab,
/// Gitea/Forgejo) and is only used when no adapter claims the host.
// Registration callbacks mirror the TS registry shape.
#[allow(clippy::type_complexity)]
pub struct ForgeAdapterRegistration<S> {
    pub create_service: Arc<dyn Fn() -> S + Send + Sync>,
    /// Explicit host matcher. Defaults to the manifest cloud hosts when
    /// `None` and the forge has any.
    pub matches_host: Option<Arc<dyn Fn(&str) -> bool + Send + Sync>>,
    pub probe_host: Option<Arc<dyn Fn(String) -> futures_probe::ProbeFuture + Send + Sync>>,
}

/// Boxed future type for async host probes, so the registry needs no
/// async runtime trait dependency.
pub mod futures_probe {
    use std::future::Future;
    use std::pin::Pin;

    pub type ProbeFuture = Pin<Box<dyn Future<Output = bool> + Send>>;
}

/// Open composition boundary for forge adapters (TS `ForgeRegistry`).
pub struct ForgeRegistry<S> {
    adapters: HashMap<String, ForgeAdapterRegistration<S>>,
    warned_ambiguous_hosts: std::collections::HashSet<String>,
}

impl<S> Default for ForgeRegistry<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> ForgeRegistry<S> {
    pub fn new() -> Self {
        ForgeRegistry {
            adapters: HashMap::new(),
            warned_ambiguous_hosts: std::collections::HashSet::new(),
        }
    }

    /// Register an adapter. Errors on an invalid id or a duplicate id.
    /// Returns an unregister closure equivalent (call [`ForgeRegistry::unregister`]).
    pub fn register(
        &mut self,
        forge: &str,
        registration: ForgeAdapterRegistration<S>,
    ) -> Result<(), String> {
        let normalized =
            parse_forge_id(forge).ok_or_else(|| "Invalid forge adapter id".to_string())?;
        if self.adapters.contains_key(&normalized) {
            return Err(format!("Forge adapter already registered: {normalized}"));
        }
        self.adapters.insert(normalized, registration);
        Ok(())
    }

    pub fn unregister(&mut self, forge: &str) {
        if let Some(normalized) = parse_forge_id(forge) {
            self.adapters.remove(&normalized);
        }
    }

    pub fn ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.adapters.keys().cloned().collect();
        ids.sort();
        ids
    }

    pub fn has(&self, forge: &str) -> bool {
        parse_forge_id(forge)
            .map(|id| self.adapters.contains_key(&id))
            .unwrap_or(false)
    }

    /// Build the adapter's service object, or `None` for an unknown forge.
    pub fn create(&self, forge: &str) -> Option<S>
    where
        S: Clone,
    {
        let id = parse_forge_id(forge)?;
        self.adapters.get(&id).map(|r| (r.create_service)())
    }

    /// True when the adapter claims `host`, either via its explicit matcher
    /// or via the manifest cloud hosts for its forge id.
    pub fn matches_host(&self, forge: &str, host: &str) -> bool {
        let Some(id) = parse_forge_id(forge) else {
            return false;
        };
        let Some(reg) = self.adapters.get(&id) else {
            return false;
        };
        if let Some(matches) = &reg.matches_host {
            return matches(host);
        }
        let normalized = normalize_host(host);
        cloud_hosts_for(&id)
            .iter()
            .any(|h| normalize_host(h) == normalized)
    }

    /// Resolve which registered forge owns `host`: an exact matcher hit
    /// wins; genuine ambiguity (two adapters claiming one host) degrades
    /// to `None` rather than erroring, mirroring the TS resolver.
    /// Returns the forge id, or `None` when no adapter claims the host.
    pub fn resolve_host(&self, host: &str) -> Option<String> {
        let mut matches: Vec<String> = self
            .adapters
            .keys()
            .filter(|id| self.matches_host(id, host))
            .cloned()
            .collect();
        matches.sort();
        match matches.len() {
            1 => matches.into_iter().next(),
            _ => None,
        }
    }

    /// Async host probe across adapters that registered one, in id order.
    /// Returns the first forge whose probe accepts the host.
    pub async fn probe_host(&self, host: &str) -> Option<String> {
        let mut ids: Vec<String> = self.adapters.keys().cloned().collect();
        ids.sort();
        for id in ids {
            let Some(reg) = self.adapters.get(&id) else {
                continue;
            };
            if let Some(probe) = &reg.probe_host {
                if probe(host.to_string()).await {
                    return Some(id);
                }
            }
        }
        None
    }

    /// Warn-once helper for ambiguous hosts (TS `#warnAmbiguous`).
    /// Returns true the first time a given (verb, host) pair is seen.
    pub fn note_ambiguous(&mut self, verb: &str, host: &str) -> bool {
        self.warned_ambiguous_hosts.insert(format!("{verb}:{host}"))
    }
}

/// A minimal service handle used by the registry tests below.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DummyForgeService {
    pub forge: &'static str,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy(forge: &'static str) -> ForgeAdapterRegistration<DummyForgeService> {
        ForgeAdapterRegistration {
            create_service: Arc::new(move || DummyForgeService { forge }),
            matches_host: None,
            probe_host: None,
        }
    }

    #[test]
    fn parse_forge_id_rules() {
        assert_eq!(parse_forge_id("github"), Some("github".into()));
        assert_eq!(parse_forge_id("  GitHub "), Some("github".into()));
        assert_eq!(parse_forge_id("forgejo"), Some("forgejo".into()));
        assert_eq!(parse_forge_id("my.forge-2_x"), Some("my.forge-2_x".into()));
        assert_eq!(parse_forge_id(""), None);
        assert_eq!(parse_forge_id("-github"), None);
        assert_eq!(parse_forge_id(".github"), None);
        assert_eq!(parse_forge_id("git hub"), None);
        assert_eq!(parse_forge_id("git/hub"), None);
    }

    #[test]
    fn normalize_host_uses_kernel_semantics() {
        assert_eq!(normalize_host("  GitHub.COM.  "), "github.com");
        // Kernel semantics: all trailing dots stripped, JS trim.
        assert_eq!(normalize_host("\u{feff}GitHub.com.."), "github.com");
    }

    #[test]
    fn registry_register_create_and_host_matching() {
        let mut registry = ForgeRegistry::new();
        registry.register("github", dummy("github")).unwrap();
        registry.register("gitlab", dummy("gitlab")).unwrap();
        registry.register("codeberg", dummy("codeberg")).unwrap();

        assert!(registry.register("github", dummy("github")).is_err());
        assert!(registry.register("not a forge!", dummy("x")).is_err());
        assert_eq!(registry.ids(), vec!["codeberg", "github", "gitlab"]);
        assert!(registry.has("GitHub"));
        assert!(!registry.has("gitea"));

        assert_eq!(
            registry.create("github"),
            Some(DummyForgeService { forge: "github" })
        );
        assert_eq!(registry.create("nope"), None);

        assert!(registry.matches_host("github", "github.com"));
        assert!(registry.matches_host("github", "GitHub.COM."));
        assert!(!registry.matches_host("github", "gitlab.com"));
        assert!(registry.matches_host("gitlab", "gitlab.com"));
        assert!(registry.matches_host("codeberg", "codeberg.org"));
        assert_eq!(
            registry.resolve_host("github.com").as_deref(),
            Some("github")
        );
        assert_eq!(registry.resolve_host("example.com"), None);
    }

    #[test]
    fn ambiguous_host_degrades_to_none() {
        let mut registry = ForgeRegistry::new();
        let both = |forge: &'static str| ForgeAdapterRegistration {
            create_service: Arc::new(move || DummyForgeService { forge }),
            matches_host: Some(Arc::new(|_| true)),
            probe_host: None,
        };
        registry.register("github", both("github")).unwrap();
        registry.register("gitlab", both("gitlab")).unwrap();
        assert_eq!(registry.resolve_host("anything.example"), None);
        assert!(registry.note_ambiguous("matches", "anything.example"));
        assert!(!registry.note_ambiguous("matches", "anything.example"));
    }

    #[tokio::test]
    async fn probe_host_finds_self_hosted_forge() {
        let mut registry = ForgeRegistry::new();
        registry
            .register(
                "gitea",
                ForgeAdapterRegistration {
                    create_service: Arc::new(|| DummyForgeService { forge: "gitea" }),
                    matches_host: None,
                    probe_host: Some(Arc::new(|host: String| {
                        Box::pin(async move { host == "git.example.com" })
                            as futures_probe::ProbeFuture
                    })),
                },
            )
            .unwrap();
        assert_eq!(
            registry.probe_host("git.example.com").await.as_deref(),
            Some("gitea")
        );
        assert_eq!(registry.probe_host("other.example.com").await, None);
    }

    #[test]
    fn forge_repo_and_host_validation() {
        assert!(validate_forge_repo("github", "owner/name").is_ok());
        assert!(validate_forge_repo("gitea", "owner/name.git").is_ok());
        assert!(validate_forge_repo("gitlab", "group/sub/project").is_ok());
        for bad in [
            "host.example/owner/name",
            "https://github.com/owner/name",
            "-owner/name",
            "owner/-name",
            "owner",
            "owner/",
            "/name",
            "owner/../name",
            "owner/na me",
            "owner@host/name",
            "owner:name/repo",
            "",
        ] {
            assert!(validate_forge_repo("github", bad).is_err(), "{bad}");
        }
        assert!(validate_forge_repo("gitlab", "onlyone").is_err());
        // Explicit hosts fail closed until pinning is wired: even a
        // known cloud host must not validate-then-ignore.
        assert!(validate_forge_host("github", "github.com").is_ok());
        assert!(validate_forge_host("github", "GitHub.com.").is_ok());
        assert!(validate_forge_host("gitlab", "gitlab.com").is_err());
        assert!(validate_forge_host("gitea", "codeberg.org").is_err());
        assert!(validate_forge_host("github", "evil.example").is_err());
        assert!(validate_forge_host("github", "169.254.169.254").is_err());
        // Pin the manifest/trust-gate divergence: recognition and
        // explicit-host trust are different sets (see FORGE_HOST_TABLE).
        assert_eq!(cloud_hosts_for("gitea"), &[] as &[&str]);
        assert_eq!(cloud_hosts_for("codeberg"), &["codeberg.org"]);
        assert!(validate_forge_host("gitea", "gitea.com").is_err());
        assert!(validate_forge_host("codeberg", "codeberg.org").is_err());
        assert!(validate_forge_host("github", "ssh.github.com").is_err());
    }

    #[test]
    fn forge_gate_field_caps_and_repo_error_never_echoes() {
        // Repo at the cap validates; one byte over refuses,
        // for the plain and the nested (GitLab) shape alike.
        let owner = "a".repeat(255);
        let name = "b".repeat(256);
        let at_cap = format!("{owner}/{name}");
        assert_eq!(at_cap.len(), MAX_FORGE_REPO_BYTES);
        assert!(validate_forge_repo("github", &at_cap).is_ok());
        let over_cap = format!("{at_cap}c");
        let err = validate_forge_repo("github", &over_cap).unwrap_err();
        assert!(err.contains("512"), "{err}");
        assert!(!err.contains(&over_cap), "repo echoed: {err}");
        assert!(validate_forge_repo("gitlab", &over_cap).is_err());
        // A malformed repo is not echoed either, however long.
        let malformed = format!("{}/../{}", "x".repeat(200), "y".repeat(200));
        let err = validate_forge_repo("github", &malformed).unwrap_err();
        assert!(!err.contains(&malformed), "repo echoed: {err}");
        assert!(err.len() < 128, "error unbounded: {err}");
        // Title/body/comment caps at their boundaries; the
        // error names the field, never the value.
        for (field, max) in [
            ("title", MAX_FORGE_TITLE_BYTES),
            ("body", MAX_FORGE_BODY_BYTES),
            ("comment", MAX_FORGE_BODY_BYTES),
        ] {
            assert!(validate_forge_field_cap(field, &"x".repeat(max), max).is_ok());
            let over = "x".repeat(max + 1);
            let err = validate_forge_field_cap(field, &over, max).unwrap_err();
            assert!(err.contains(field), "{err}");
            assert!(!err.contains(&over), "value echoed: {err}");
        }
        assert_eq!(MAX_FORGE_TITLE_BYTES, 1024);
        assert_eq!(MAX_FORGE_BODY_BYTES, 64 * 1024);
    }

    #[test]
    fn forge_host_state_method_caps_and_no_echo() {
        let long_host = format!("{}.example", "a".repeat(300));
        let err = validate_forge_host("github", &long_host).unwrap_err();
        assert!(!err.contains(&long_host) && err.len() < 160, "{err}");
        let err = validate_forge_host("github", "evil\nexample").unwrap_err();
        assert!(!err.contains("evil"), "{err}");
        // A known-shape but untrusted host is not echoed either.
        let err = validate_forge_host("github", "evil.example").unwrap_err();
        assert!(!err.contains("evil.example"), "{err}");
        // Caller-invented forge segment is not echoed.
        let weird = "x".repeat(500);
        let err = validate_forge_host(&weird, "evil.example").unwrap_err();
        assert!(!err.contains(&weird) && err.len() < 160, "{err}");
        for field in ["state", "method"] {
            assert!(validate_forge_enum_field(field, "open").is_ok());
            let long = "y".repeat(10_000);
            let err = validate_forge_enum_field(field, &long).unwrap_err();
            assert!(!err.contains(&long) && err.len() < 160, "{err}");
            assert!(validate_forge_enum_field(field, "a\nb").is_err());
        }
    }
}
