//! GitHub forge client.
//!
//! The TS `github-service.ts` is 4,647 lines (poll waves, facts, merges,
//! checkouts). This module ports only its read-only surface, one unit at
//! a time per MIGRATION_POLICY.md: per-host auth probe, repository view
//! (including the fork-parent reference repository), pull-request and
//! issue view/list, PR checks, and writes (issue create/comment/close,
//! PR comment/merge/checkout) — all through the `gh` CLI, which owns
//! authentication. Writes are permission-gated by callers (daemon RPC
//! layer); this client only builds argv, never a shell string.
//!
//! Trust gate (docs/forge-providers.md): callers must only point this at
//! a known cloud host or a host `gh` is already authenticated to
//! ([`GitHubClient::probe_host`]); credentials are never routed to an
//! unauthenticated host by this module — `gh` itself decides.

use serde::Deserialize;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

/// Runs one `gh` invocation, returning stdout. Injectable for tests.
pub type GhRunner = crate::forge::ForgeCliRunner;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubRepository {
    pub name_with_owner: String,
    pub default_branch_ref: Option<GitHubBranchRef>,
    pub parent: Option<Box<GitHubRepository>>,
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitHubBranchRef {
    pub name: String,
}

impl GitHubRepository {
    /// Repository that owns issue/PR numbers: the fork parent when
    /// present, else this repository (docs/forge-providers.md `forgeWeb`).
    pub fn reference_repository(&self) -> &str {
        match &self.parent {
            Some(parent) => &parent.name_with_owner,
            None => &self.name_with_owner,
        }
    }
}

const MAX_CHECKS: usize = 500;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubPullRequest {
    pub number: u64,
    pub title: String,
    pub state: String,
    pub url: String,
    pub head_ref_name: String,
    pub base_ref_name: String,
    pub mergeable: Option<String>,
    pub merged_at: Option<String>,
    #[serde(default)]
    pub head_ref_oid: Option<String>,
    #[serde(default)]
    pub is_draft: bool,
    #[serde(default)]
    pub review_decision: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubIssue {
    pub number: u64,
    pub title: String,
    pub state: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubCheck {
    pub name: String,
    pub state: String,
    pub bucket: Option<String>,
    pub link: Option<String>,
}

/// Normalize one `gh pr checks` row. Bucket wins when present;
/// `ACTION_REQUIRED` aggregates as failure with the
/// `action_required` trait, a manual gate aggregates as pending
/// with the `manual` trait. Unknown states stay `pending` with the
/// raw value preserved rather than failing the whole facts read.
pub use crate::forge::{aggregate_checks, NormalizedCheck};

pub fn normalize_check(check: &GitHubCheck) -> NormalizedCheck {
    use crate::forge::{CHECK_TRAIT_ACTION_REQUIRED, CHECK_TRAIT_MANUAL, CHECK_TRAIT_WARNING};
    let raw = check.state.clone();
    let upper = raw.to_ascii_uppercase();
    let (status, traits): (&str, Vec<String>) = match check.bucket.as_deref() {
        Some("pass") => ("success", Vec::new()),
        Some("fail") => ("failure", Vec::new()),
        Some("pending") => ("pending", Vec::new()),
        Some("skipping") => ("skipped", Vec::new()),
        Some("cancel") => ("cancelled", Vec::new()),
        _ if upper == "SUCCESS" => ("success", Vec::new()),
        _ if upper == "FAILURE" || upper == "ERROR" || upper == "TIMED_OUT" => {
            ("failure", Vec::new())
        }
        _ if upper == "ACTION_REQUIRED" => {
            ("failure", vec![CHECK_TRAIT_ACTION_REQUIRED.to_string()])
        }
        _ if upper.contains("MANUAL") => ("pending", vec![CHECK_TRAIT_MANUAL.to_string()]),
        _ if upper == "WARNING" || upper == "NEUTRAL" => {
            ("success", vec![CHECK_TRAIT_WARNING.to_string()])
        }
        _ if upper == "SKIPPED" => ("skipped", Vec::new()),
        _ if upper == "CANCELLED" || upper == "CANCELED" => ("cancelled", Vec::new()),
        _ => ("pending", Vec::new()),
    };
    NormalizedCheck {
        name: check.name.clone(),
        status: status.to_string(),
        traits,
        raw_status: raw,
        link: check.link.clone(),
    }
}

/// One retained change-request target for a poll wave.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PollTarget {
    pub repo: String,
    pub number: u64,
}

/// Hard cap on targets in one poll wave; the wave is one GraphQL
/// request regardless of target count up to this cap. This is
/// the one cap on every surface (core, daemon RPC gate, CLI):
/// more than this many entries — duplicates included — or zero
/// entries is `invalid_request`, never a per-surface bound with
/// a different code.
pub const MAX_POLL_TARGETS: usize = 50;

/// Account-wide GraphQL budget guard for polling
/// (docs/forge-providers.md): one budget per account, shared by
/// every retained target. When the last observed `remaining`
/// drops below `reserve`, polling stops until GitHub's reset
/// time; it never degrades into per-target requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PollBudget {
    pub reserve: u64,
    pub remaining: Option<u64>,
    pub reset_at_unix: Option<i64>,
}

impl Default for PollBudget {
    fn default() -> Self {
        PollBudget {
            reserve: 100,
            remaining: None,
            reset_at_unix: None,
        }
    }
}

impl PollBudget {
    /// True when a poll wave may run at `now_unix` (seconds).
    pub fn allows(&self, now_unix: i64) -> bool {
        match (self.remaining, self.reset_at_unix) {
            (Some(remaining), Some(reset_at)) if remaining < self.reserve => now_unix >= reset_at,
            _ => true,
        }
    }

    /// Merge one observed rate-limit window. Only a complete
    /// observation (both `remaining` and `reset_at_unix`)
    /// merges: a partial one leaves the budget unchanged
    /// instead of pairing one window's remaining with
    /// another's reset. Within the same reset window the
    /// lower remaining wins, so a concurrent wave's stale
    /// snapshot cannot raise the budget back over the
    /// reserve; a newer reset replaces the window; an older
    /// reset is ignored outright.
    pub fn record(&mut self, remaining: Option<u64>, reset_at_unix: Option<i64>) {
        let (Some(remaining), Some(reset_at_unix)) = (remaining, reset_at_unix) else {
            return;
        };
        match self.reset_at_unix {
            Some(current_reset) if reset_at_unix == current_reset => {
                self.remaining = Some(match self.remaining {
                    Some(current_remaining) => current_remaining.min(remaining),
                    None => remaining,
                });
            }
            Some(current_reset) if reset_at_unix < current_reset => {}
            _ => {
                self.remaining = Some(remaining);
                self.reset_at_unix = Some(reset_at_unix);
            }
        }
    }

    pub fn exhausted(&self, now_unix: i64) -> bool {
        !self.allows(now_unix)
    }
}

fn valid_repo_part(part: &str) -> bool {
    !part.is_empty()
        && part != "."
        && part != ".."
        && part
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// Build the single batched GraphQL query for a poll wave.
/// Targets are deduplicated in order; repo parts are validated
/// before interpolation so no query injection is possible.
pub fn build_poll_query(targets: &[PollTarget]) -> crate::Result<(String, Vec<PollTarget>)> {
    // One cap, checked on the raw input before dedup (dedup
    // must not be quadratic in caller-message size, and
    // duplicates do not buy a larger wave), plus the empty
    // wave: both are invalid input on every surface.
    if targets.is_empty() {
        return Err(crate::AgentsError::InvalidConfig(
            "poll wave requires at least one target".into(),
        ));
    }
    if targets.len() > MAX_POLL_TARGETS {
        return Err(crate::AgentsError::InvalidConfig(format!(
            "poll wave has {} targets, cap is {MAX_POLL_TARGETS}",
            targets.len()
        )));
    }
    let mut seen = std::collections::HashSet::new();
    let mut deduped: Vec<PollTarget> = Vec::new();
    for target in targets {
        if seen.insert(target.clone()) {
            deduped.push(target.clone());
        }
    }
    let mut query = String::from("query { rateLimit { cost remaining resetAt }");
    for (i, target) in deduped.iter().enumerate() {
        // Errors never echo the target: it is caller-supplied
        // and unbounded here.
        let (owner, name) = target.repo.split_once('/').ok_or_else(|| {
            crate::AgentsError::InvalidConfig("poll target repo is not owner/name".into())
        })?;
        if !valid_repo_part(owner) || !valid_repo_part(name) || target.number == 0 {
            return Err(crate::AgentsError::InvalidConfig(
                "invalid poll target".into(),
            ));
        }
        query.push_str(&format!(
            " t{i}: repository(owner: \"{owner}\", name: \"{name}\") {{ pullRequest(number: {}) {{ number title state url headRefName baseRefName mergeable mergedAt headRefOid isDraft reviewDecision updatedAt }} }}",
            target.number
        ));
    }
    query.push_str(" }");
    Ok((query, deduped))
}

/// Runs one `gh` invocation in a working directory (checkout).
pub type GhCwdRunner = crate::forge::ForgeCliCwdRunner;

/// Pin a `gh` argv to `host`: host-qualify every `--repo`
/// value and the `repo view` positional (`HOST/owner/repo` is
/// gh's documented host selection), and add `--hostname` to
/// `api` calls (GraphQL poll). Without this an explicit host
/// would be validate-then-ignored and gh would use the
/// operator default login host.
fn qualify_repo(value: &str, host: &str) -> String {
    // Already host-qualified (`HOST/owner/repo`, three or more
    // segments whose first looks like a host) or not a plain
    // owner/repo at all: leave the caller's value untouched
    // instead of rewriting it into `host/HOST/owner/repo`.
    let segments: Vec<&str> = value.split('/').collect();
    if segments.len() == 2
        && segments
            .iter()
            .all(|s| !s.is_empty() && !s.starts_with('-'))
    {
        format!("{host}/{value}")
    } else {
        value.to_string()
    }
}

pub fn pin_gh_args(args: &[String], host: &str) -> Vec<String> {
    // Normalize here, not only in `pinned`: the argv pin must
    // be the same host `pinned_host` records (trimmed,
    // lowercased, trailing dots dropped) no matter which
    // order pin/cancellation were applied in or whether a
    // caller pre-normalized.
    let host = &crate::forge::normalize_host(host);
    let mut out: Vec<String> = Vec::with_capacity(args.len() + 2);
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--repo" && i + 1 < args.len() && !args[i + 1].starts_with('-') {
            out.push(arg.clone());
            out.push(qualify_repo(&args[i + 1], host));
            i += 2;
        } else if let Some(value) = arg.strip_prefix("--repo=") {
            if value.starts_with('-') || value.is_empty() {
                out.push(arg.clone());
            } else {
                out.push(format!("--repo={}", qualify_repo(value, host)));
            }
            i += 1;
        } else if arg == "api" && out.is_empty() {
            out.push(arg.clone());
            out.push("--hostname".into());
            out.push(host.to_string());
            i += 1;
        } else if arg == "view"
            && out.len() == 1
            && out[0] == "repo"
            && i + 1 < args.len()
            && !args[i + 1].starts_with('-')
        {
            out.push(arg.clone());
            out.push(qualify_repo(&args[i + 1], host));
            i += 2;
        } else {
            out.push(arg.clone());
            i += 1;
        }
    }
    out
}

/// GitHub client over the `gh` CLI.
///
/// Token scoping: `runner`/`cwd_runner` preserve the
/// github.com token keys (`GH_TOKEN`/`GITHUB_TOKEN`);
/// `strip_runner`/`strip_cwd_runner` preserve nothing and are
/// selected whenever the target host is known not to be
/// github.com — a self-hosted/GHES pin, probe, or checkout
/// whose origin host is self-hosted — so the cloud token is
/// never routed to (or satisfies auth for) another instance.
/// An unpinned client targets the operator-configured `gh`
/// default; the default runner additionally strips by argv
/// pin / `GH_HOST` (see `forge::preserve_env_for`).
pub struct GitHubClient {
    runner: GhRunner,
    cwd_runner: GhCwdRunner,
    strip_runner: Option<GhRunner>,
    strip_cwd_runner: Option<GhCwdRunner>,
    pinned_host: Option<String>,
    /// True when the runners are the `default_cli_*` ones and
    /// can be rebuilt capturing a cancellation token; injected
    /// runners only get a pre-invocation check
    /// (`forge::cancellable_runner`).
    default_runners: bool,
    /// Shared parse-expansion budget charged in
    /// `run_json` (loop 59 M4).
    parse_budget: std::sync::Arc<crate::parse_budget::ParseBudget>,
}

impl Default for GitHubClient {
    fn default() -> Self {
        Self::new()
    }
}

impl GitHubClient {
    pub fn new() -> Self {
        GitHubClient {
            runner: crate::forge::default_cli_runner("gh", crate::forge::GH_CLOUD_TOKEN_KEYS),
            cwd_runner: crate::forge::default_cli_cwd_runner(
                "gh",
                crate::forge::GH_CLOUD_TOKEN_KEYS,
            ),
            strip_runner: Some(crate::forge::default_cli_runner("gh", &[])),
            strip_cwd_runner: Some(crate::forge::default_cli_cwd_runner("gh", &[])),
            pinned_host: None,
            default_runners: true,
            parse_budget: crate::parse_budget::shared_parse_budget(),
        }
    }

    /// Client pinned to an explicit host (validated by
    /// `forge::validate_forge_host` at the RPC gate).
    pub fn with_host(host: &str) -> Self {
        Self::new().pinned(host)
    }

    pub fn pinned(self, host: &str) -> Self {
        let pinned_host = crate::forge::normalize_host(host);
        let pin = |runner: GhRunner, host: String| -> GhRunner {
            Arc::new(move |args: &[String]| runner(&pin_gh_args(args, &host)))
        };
        let pin_cwd = |runner: GhCwdRunner, host: String| -> GhCwdRunner {
            Arc::new(move |args: &[String], cwd: &Path| runner(&pin_gh_args(args, &host), cwd))
        };
        GitHubClient {
            runner: pin(self.runner, pinned_host.clone()),
            cwd_runner: pin_cwd(self.cwd_runner, pinned_host.clone()),
            strip_runner: self.strip_runner.map(|r| pin(r, pinned_host.clone())),
            strip_cwd_runner: self
                .strip_cwd_runner
                .map(|r| pin_cwd(r, pinned_host.clone())),
            pinned_host: Some(pinned_host),
            default_runners: self.default_runners,
            parse_budget: self.parse_budget,
        }
    }

    /// Same client, with every `gh` invocation cancellable via
    /// `cancel`. Host pin and token-strip selection are
    /// preserved: the default runners are rebuilt capturing the
    /// token (preserve variant keeps the github.com token keys,
    /// strip variant keeps none) and the pin is re-applied, so
    /// `with_host(h).with_cancellation(t)` and
    /// `with_cancellation(t).pinned(h)` behave the same.
    /// Cancelling kills the local `gh` process group only; a
    /// request already sent to GitHub may still land.
    pub fn with_cancellation(mut self, cancel: crate::subprocess::CancelToken) -> Self {
        if self.default_runners {
            self.runner = crate::forge::default_cli_runner_with_cancel(
                "gh",
                crate::forge::GH_CLOUD_TOKEN_KEYS,
                cancel.clone(),
            );
            self.cwd_runner = crate::forge::default_cli_cwd_runner_with_cancel(
                "gh",
                crate::forge::GH_CLOUD_TOKEN_KEYS,
                cancel.clone(),
            );
            self.strip_runner = Some(crate::forge::default_cli_runner_with_cancel(
                "gh",
                &[],
                cancel.clone(),
            ));
            self.strip_cwd_runner = Some(crate::forge::default_cli_cwd_runner_with_cancel(
                "gh",
                &[],
                cancel,
            ));
            if let Some(host) = self.pinned_host.take() {
                return self.pinned(&host);
            }
            self
        } else {
            self.runner = crate::forge::cancellable_runner(self.runner, cancel.clone());
            self.cwd_runner = crate::forge::cancellable_cwd_runner(self.cwd_runner, cancel.clone());
            self.strip_runner = self
                .strip_runner
                .map(|r| crate::forge::cancellable_runner(r, cancel.clone()));
            self.strip_cwd_runner = self
                .strip_cwd_runner
                .map(|r| crate::forge::cancellable_cwd_runner(r, cancel));
            self
        }
    }

    pub fn with_runner(runner: GhRunner) -> Self {
        let cwd_runner: GhCwdRunner = {
            let runner = runner.clone();
            Arc::new(move |args: &[String], _cwd: &Path| runner(args))
        };
        // Injected runner owns its env; callers that need the
        // stripped variant inject it themselves (forge_web
        // selects by host before constructing the client).
        GitHubClient {
            runner,
            cwd_runner,
            strip_runner: None,
            strip_cwd_runner: None,
            pinned_host: None,
            default_runners: false,
            parse_budget: crate::parse_budget::shared_parse_budget(),
        }
    }

    /// Runner for a known target host: stripped unless the
    /// host is github.com.
    fn runner_for_host(&self, host: &str) -> &GhRunner {
        if crate::forge::gh_token_keys_for_host(host).is_empty() {
            if let Some(strip) = &self.strip_runner {
                return strip;
            }
        }
        &self.runner
    }

    /// Runner for this client's operations: by pinned host
    /// when pinned, else the operator-default runner.
    fn active_runner(&self) -> &GhRunner {
        match &self.pinned_host {
            Some(host) => self.runner_for_host(host),
            None => &self.runner,
        }
    }

    fn run_json(&self, args: &[&str]) -> crate::Result<(Value, crate::parse_budget::ParseGuard)> {
        let owned: Vec<String> = args.iter().map(|a| a.to_string()).collect();
        let stdout = (self.active_runner())(&owned)?;
        crate::forge::parse_forge_json(&self.parse_budget, &stdout)
    }

    /// True when `gh` is already authenticated to exactly this host.
    /// Never makes an anonymous request to a remote-derived host.
    /// A non-github.com probe runs secret-stripped, so the
    /// github.com env token cannot satisfy it.
    pub fn probe_host(&self, host: &str) -> bool {
        let args: Vec<String> = vec![
            "auth".into(),
            "status".into(),
            "--hostname".into(),
            host.to_string(),
        ];
        (self.runner_for_host(host))(&args).is_ok()
    }

    pub fn repository(&self, repo: &str) -> crate::Result<GitHubRepository> {
        let (value, _parse_guard) = self.run_json(&[
            "repo",
            "view",
            repo,
            "--json",
            "nameWithOwner,defaultBranchRef,parent,url",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn pull_request(&self, repo: &str, number: u64) -> crate::Result<GitHubPullRequest> {
        let (value, _parse_guard) = self.run_json(&[
            "pr",
            "view",
            &number.to_string(),
            "--repo",
            repo,
            "--json",
            "number,title,state,url,headRefName,baseRefName,mergeable,mergedAt,headRefOid,isDraft,reviewDecision,updatedAt",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn list_pull_requests(
        &self,
        repo: &str,
        state: &str,
        limit: u32,
    ) -> crate::Result<Vec<GitHubPullRequest>> {
        // Allowlist before argv: a dash-leading state must never
        // be reinterpreted as another gh flag.
        crate::forge::validate_forge_enum_field("state", state)
            .map_err(crate::AgentsError::Other)?;
        if !matches!(state, "open" | "closed" | "merged" | "all") {
            return Err(crate::AgentsError::Other(
                "invalid pull request state (open|closed|merged|all)".to_string(),
            ));
        }
        let (value, _parse_guard) = self.run_json(&[
            "pr",
            "list",
            "--repo",
            repo,
            "--state",
            state,
            "--limit",
            &limit.to_string(),
            "--json",
            "number,title,state,url,headRefName,baseRefName,mergeable,mergedAt,headRefOid,isDraft,reviewDecision,updatedAt",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn issue(&self, repo: &str, number: u64) -> crate::Result<GitHubIssue> {
        let (value, _parse_guard) = self.run_json(&[
            "issue",
            "view",
            &number.to_string(),
            "--repo",
            repo,
            "--json",
            "number,title,state,url",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn list_issues(
        &self,
        repo: &str,
        state: &str,
        limit: u32,
    ) -> crate::Result<Vec<GitHubIssue>> {
        crate::forge::validate_forge_enum_field("state", state)
            .map_err(crate::AgentsError::Other)?;
        if !matches!(state, "open" | "closed" | "all") {
            return Err(crate::AgentsError::Other(
                "invalid issue state (open|closed|all)".to_string(),
            ));
        }
        let (value, _parse_guard) = self.run_json(&[
            "issue",
            "list",
            "--repo",
            repo,
            "--state",
            state,
            "--limit",
            &limit.to_string(),
            "--json",
            "number,title,state,url",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn pull_request_checks(&self, repo: &str, number: u64) -> crate::Result<Vec<GitHubCheck>> {
        let (value, _parse_guard) = self.run_json(&[
            "pr",
            "checks",
            &number.to_string(),
            "--repo",
            repo,
            "--json",
            "name,state,bucket,link",
        ])?;
        let mut checks: Vec<GitHubCheck> =
            serde_json::from_value(value).map_err(crate::AgentsError::from)?;
        if checks.len() > MAX_CHECKS {
            return Err(crate::AgentsError::Other(format!(
                "pull request has more than {MAX_CHECKS} checks; refusing unbounded checks list"
            )));
        }
        for check in &mut checks {
            check.name = crate::forge::cap_field(&check.name, 256);
            check.state = crate::forge::cap_field(&check.state, 64);
            check.bucket = check
                .bucket
                .as_deref()
                .map(|v| crate::forge::cap_field(v, 64));
            check.link = check
                .link
                .as_deref()
                .map(|v| crate::forge::cap_field(v, 2048));
        }
        Ok(checks)
    }

    /// The `forge pr view` / `forge.github.pull_request`
    /// payload, shared by the CLI and daemon RPC so the two
    /// surfaces cannot drift. A checks read failure degrades to
    /// `checks: []` plus the error in `checksError` (a string;
    /// `null` when the checks read succeeded, including a PR
    /// with no checks) — never an empty list that reads as
    /// "no checks" when the read itself failed. The PR read
    /// itself still errors.
    pub fn pull_request_view(&self, repo: &str, number: u64) -> crate::Result<Value> {
        let pr = self.pull_request(repo, number)?;
        let (checks, checks_error) = match self.pull_request_checks(repo, number) {
            Ok(rows) => (rows, None),
            Err(e) => (Vec::new(), Some(e.to_string())),
        };
        Ok(serde_json::json!({
            "number": pr.number, "title": crate::forge::cap_field(&pr.title, 1024), "state": crate::forge::cap_field(&pr.state, 64),
            "url": crate::forge::cap_field(&pr.url, 2048), "headRefName": crate::forge::cap_field(&pr.head_ref_name, 256),
            "baseRefName": crate::forge::cap_field(&pr.base_ref_name, 256), "mergeable": pr.mergeable.as_deref().map(|v| crate::forge::cap_field(v, 64)),
            "checks": checks.iter().map(|ch| serde_json::json!({
                "name": ch.name, "state": ch.state, "bucket": ch.bucket,
            })).collect::<Vec<_>>(),
            "checksError": checks_error,
        }))
    }

    /// Change-request facts as the open `forgeSpecific` envelope
    /// (docs/forge-providers.md): `forge` facts-family tag plus
    /// adapter-owned fields. Shared code promises only the envelope;
    /// consumers guard the fields they understand. A checks read
    /// failure degrades to `checksStatus: "none"` with the error in
    /// `checksError`, so one failing sub-read never hides the PR.
    pub fn pull_request_facts(&self, repo: &str, number: u64) -> crate::Result<Value> {
        let pr = self.pull_request(repo, number)?;
        let (checks, checks_error) = match self.pull_request_checks(repo, number) {
            Ok(rows) => (rows.iter().map(normalize_check).collect::<Vec<_>>(), None),
            Err(e) => (Vec::new(), Some(e.to_string())),
        };
        let checks_status = aggregate_checks(&checks);
        Ok(serde_json::json!({
            "forge": "github",
            "number": pr.number,
            "title": crate::forge::cap_field(&pr.title, 1024),
            "state": crate::forge::cap_field(&pr.state.to_ascii_lowercase(), 64),
            "rawState": crate::forge::cap_field(&pr.state, 64),
            "url": crate::forge::cap_field(&pr.url, 2048),
            "headRefName": crate::forge::cap_field(&pr.head_ref_name, 256),
            "headRefOid": crate::forge::cap_opt(&pr.head_ref_oid, 128),
            "baseRefName": crate::forge::cap_field(&pr.base_ref_name, 256),
            "isDraft": pr.is_draft,
            "mergeable": crate::forge::cap_opt(&pr.mergeable, 64),
            "reviewDecision": crate::forge::cap_opt(&pr.review_decision, 64),
            "mergedAt": crate::forge::cap_opt(&pr.merged_at, 64),
            "updatedAt": crate::forge::cap_opt(&pr.updated_at, 64),
            "checks": checks,
            "checksStatus": checks_status,
            "checksError": checks_error,
        }))
    }

    /// One poll wave: every retained target in a single batched
    /// GraphQL request against the shared account budget
    /// (docs/forge-providers.md). Never one request per target.
    /// A target that is missing or errors becomes an `error`
    /// entry; it does not fail the wave. Facts omit checks —
    /// `pull_request_facts` is the checks-bearing read. When the
    /// budget reserve is exhausted, no request is made at all
    /// and every target reports `budget_exhausted`.
    pub fn poll_pull_requests(
        &self,
        targets: &[PollTarget],
        budget: &mut PollBudget,
        now_unix: i64,
    ) -> crate::Result<Value> {
        // Empty/over-cap waves refuse in `build_poll_query`
        // before any request: no empty success.
        let (query, deduped) = build_poll_query(targets)?;
        if budget.exhausted(now_unix) {
            let results: Vec<Value> = deduped
                .iter()
                .map(|t| {
                    serde_json::json!({
                        "repo": t.repo, "number": t.number, "error": "budget_exhausted",
                    })
                })
                .collect();
            return Ok(serde_json::json!({
                "results": results,
                "rateLimit": {
                    "remaining": budget.remaining,
                    "resetAtUnix": budget.reset_at_unix,
                    "reserve": budget.reserve,
                },
                "budgetExhausted": true,
            }));
        }
        let args: Vec<String> = vec![
            "api".into(),
            "graphql".into(),
            "-f".into(),
            format!("query={query}"),
        ];
        let stdout = (self.active_runner())(&args)?;
        let (payload, _parse_guard) = crate::forge::parse_forge_json(&self.parse_budget, &stdout)?;
        let data = payload.get("data").cloned().unwrap_or(Value::Null);
        let rate = data.get("rateLimit").cloned().unwrap_or(Value::Null);
        budget.record(
            rate.get("remaining").and_then(|v| v.as_u64()),
            rate.get("resetAt")
                .and_then(|v| v.as_str())
                .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
                .map(|v| v.timestamp()),
        );
        let errors = payload
            .get("errors")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let mut results = Vec::new();
        for (i, target) in deduped.iter().enumerate() {
            let alias = format!("t{i}");
            let pr_value = data
                .get(&alias)
                .and_then(|repo| repo.get("pullRequest"))
                .cloned()
                .unwrap_or(Value::Null);
            if pr_value.is_null() {
                let message = errors
                    .iter()
                    .find(|e| {
                        e.get("path")
                            .and_then(|p| p.as_array())
                            .and_then(|p| p.first())
                            .and_then(|p| p.as_str())
                            == Some(alias.as_str())
                    })
                    .and_then(|e| e.get("message"))
                    .and_then(|m| m.as_str())
                    .unwrap_or("pull request not found");
                let message = crate::forge::cap_field(message, 1024);
                results.push(serde_json::json!({
                    "repo": target.repo, "number": target.number, "error": message,
                }));
                continue;
            }
            match serde_json::from_value::<GitHubPullRequest>(pr_value) {
                Ok(pr) => results.push(serde_json::json!({
                    "repo": target.repo,
                    "number": target.number,
                    "forgeSpecific": {
                        "forge": "github",
                        "number": pr.number,
                        "title": crate::forge::cap_field(&pr.title, 1024),
                        "state": crate::forge::cap_field(&pr.state.to_ascii_lowercase(), 64),
                        "rawState": crate::forge::cap_field(&pr.state, 64),
                        "url": crate::forge::cap_field(&pr.url, 2048),
                        "headRefName": crate::forge::cap_field(&pr.head_ref_name, 256),
                        "headRefOid": crate::forge::cap_opt(&pr.head_ref_oid, 128),
                        "baseRefName": crate::forge::cap_field(&pr.base_ref_name, 256),
                        "isDraft": pr.is_draft,
                        "mergeable": crate::forge::cap_opt(&pr.mergeable, 64),
                        "reviewDecision": crate::forge::cap_opt(&pr.review_decision, 64),
                        "mergedAt": crate::forge::cap_opt(&pr.merged_at, 64),
                        "updatedAt": crate::forge::cap_opt(&pr.updated_at, 64),
                    },
                })),
                Err(e) => results.push(serde_json::json!({
                    "repo": target.repo, "number": target.number,
                    "error": format!("poll facts parse: {e}"),
                })),
            }
        }
        Ok(serde_json::json!({
            "results": results,
            "rateLimit": {
                "remaining": rate.get("remaining").and_then(|v| v.as_u64()),
                "resetAt": rate.get("resetAt").and_then(|v| v.as_str()).map(|v| crate::forge::cap_field(v, 64)),
                "reserve": budget.reserve,
            },
            "budgetExhausted": budget.exhausted(now_unix),
        }))
    }

    fn run_text(&self, args: &[String]) -> crate::Result<String> {
        (self.active_runner())(args)
    }

    /// Create an issue; returns the created issue URL printed by `gh`.
    pub fn create_issue(&self, repo: &str, title: &str, body: &str) -> crate::Result<String> {
        let out = self.run_text(&[
            "issue".into(),
            "create".into(),
            "--repo".into(),
            repo.into(),
            "--title".into(),
            title.into(),
            "--body".into(),
            body.into(),
        ])?;
        Ok(out.trim().to_string())
    }

    pub fn comment_issue(&self, repo: &str, number: u64, body: &str) -> crate::Result<String> {
        let out = self.run_text(&[
            "issue".into(),
            "comment".into(),
            number.to_string(),
            "--repo".into(),
            repo.into(),
            "--body".into(),
            body.into(),
        ])?;
        Ok(out.trim().to_string())
    }

    pub fn close_issue(&self, repo: &str, number: u64, comment: Option<&str>) -> crate::Result<()> {
        let mut args = vec![
            "issue".into(),
            "close".into(),
            number.to_string(),
            "--repo".into(),
            repo.into(),
        ];
        if let Some(comment) = comment {
            args.push("--comment".into());
            args.push(comment.into());
        }
        self.run_text(&args)?;
        Ok(())
    }

    pub fn comment_pull_request(
        &self,
        repo: &str,
        number: u64,
        body: &str,
    ) -> crate::Result<String> {
        let out = self.run_text(&[
            "pr".into(),
            "comment".into(),
            number.to_string(),
            "--repo".into(),
            repo.into(),
            "--body".into(),
            body.into(),
        ])?;
        Ok(out.trim().to_string())
    }

    /// Merge a PR. `method`: `merge` | `squash` | `rebase`.
    pub fn merge_pull_request(
        &self,
        repo: &str,
        number: u64,
        method: &str,
        delete_branch: bool,
    ) -> crate::Result<()> {
        crate::forge::validate_forge_enum_field("method", method)
            .map_err(crate::AgentsError::Other)?;
        let flag = match method {
            "merge" => "--merge",
            "squash" => "--squash",
            "rebase" => "--rebase",
            _ => {
                return Err(crate::AgentsError::Other(
                    "unknown merge method (merge|squash|rebase)".to_string(),
                ))
            }
        };
        let mut args = vec![
            "pr".into(),
            "merge".into(),
            number.to_string(),
            "--repo".into(),
            repo.into(),
            flag.into(),
        ];
        if delete_branch {
            args.push("--delete-branch".into());
        }
        self.run_text(&args)?;
        Ok(())
    }

    /// Argv for checking out a PR in a working directory.
    pub fn checkout_pull_request_args(repo: &str, number: u64) -> Vec<String> {
        vec![
            "pr".into(),
            "checkout".into(),
            number.to_string(),
            "--repo".into(),
            repo.into(),
        ]
    }

    /// Check out a PR branch in an existing working directory.
    /// Mutates that checkout; callers permission-gate it
    /// (daemon RPC layer requires `daemon.manage`). A missing or
    /// non-directory `cwd` is an explicit error, never a fallback
    /// to the daemon's own directory.
    pub fn checkout_pull_request(&self, repo: &str, number: u64, cwd: &Path) -> crate::Result<()> {
        crate::forge::validate_forge_checkout_cwd_path(cwd)?;
        let args = Self::checkout_pull_request_args(repo, number);
        // Target host: the pin when pinned, else the checkout's
        // origin host (`gh` infers it from the remote for an
        // unpinned `--repo owner/name`). A known non-github.com
        // target checks out secret-stripped; no origin at all
        // is the operator default.
        let target_host = self
            .pinned_host
            .clone()
            .or_else(|| crate::workspace_git::origin_remote_host(&cwd.to_string_lossy()));
        let runner = match &target_host {
            Some(host)
                if crate::forge::gh_token_keys_for_host(host).is_empty()
                    && self.strip_cwd_runner.is_some() =>
            {
                self.strip_cwd_runner.as_ref().unwrap()
            }
            _ => &self.cwd_runner,
        };
        runner(&args, cwd)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn run_json_refuses_parse_expansion_past_shared_budget() {
        // Loop 59 M4: forge subprocess JSON parses charge
        // the shared parse budget. A number-dense body
        // whose estimated tree alone passes the whole
        // budget is refused as resource_limit before
        // parsing, not parsed into a ~500MiB tree.
        let mut dense = String::with_capacity(18_000_000);
        dense.push('[');
        for _ in 0..8_500_000 {
            dense.push_str("0,");
        }
        dense.push_str("0]");
        let runner: GhRunner = Arc::new(move |_args: &[String]| Ok(dense.clone()));
        let client = GitHubClient::with_runner(runner);
        let err = client.repository("o/r").unwrap_err();
        assert!(
            matches!(err, crate::AgentsError::ResourceLimit(_)),
            "dense forge body refused by parse budget: {err}"
        );
    }

    fn mock_client() -> (GitHubClient, Arc<Mutex<Vec<Vec<String>>>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let runner: GhRunner = Arc::new(move |args: &[String]| {
            recorded.lock().unwrap().push(args.to_vec());
            let joined = args.join(" ");
            let out = if joined.starts_with("auth status") {
                if joined.contains("github.com") {
                    "Logged in".to_string()
                } else {
                    return Err(crate::AgentsError::Io(std::io::Error::other(
                        "not logged in",
                    )));
                }
            } else if joined.starts_with("repo view") {
                r#"{"nameWithOwner":"me/fork","defaultBranchRef":{"name":"main"},"parent":{"nameWithOwner":"up/repo","defaultBranchRef":{"name":"main"},"parent":null,"url":"https://github.com/up/repo"},"url":"https://github.com/me/fork"}"#.to_string()
            } else if joined.starts_with("api graphql") {
                r#"{"data":{"rateLimit":{"cost":1,"remaining":4999,"resetAt":"2026-12-12T11:00:00Z"},"t0":{"pullRequest":{"number":9,"title":"auth","state":"OPEN","url":"u","headRefName":"feat","baseRefName":"main","mergeable":"MERGEABLE","mergedAt":null,"headRefOid":"abc","isDraft":false,"reviewDecision":null,"updatedAt":"2026-12-12T10:00:00Z"}},"t1":null},"errors":[{"message":"Could not resolve to a Repository","path":["t1"]}]}"#.to_string()
            } else if joined.starts_with("pr view") {
                r#"{"number":9,"title":"auth","state":"MERGED","url":"u","headRefName":"feat","baseRefName":"main","mergeable":"MERGEABLE","mergedAt":"2026-12-12T00:00:00Z"}"#.to_string()
            } else if joined.starts_with("pr list") {
                r#"[{"number":9,"title":"auth","state":"MERGED","url":"u","headRefName":"feat","baseRefName":"main","mergeable":null,"mergedAt":null}]"#.to_string()
            } else if joined.starts_with("pr checks") {
                r#"[{"name":"test","state":"SUCCESS","bucket":"pass","link":"l"},{"name":"clippy","state":"FAILURE","bucket":"fail","link":null}]"#.to_string()
            } else if joined.starts_with("issue view") {
                r#"{"number":8,"title":"auth issue","state":"CLOSED","url":"u"}"#.to_string()
            } else if joined.starts_with("issue list") {
                r#"[{"number":8,"title":"auth issue","state":"CLOSED","url":"u"}]"#.to_string()
            } else if joined.starts_with("issue create") {
                "https://github.com/o/r/issues/10\n".to_string()
            } else if joined.starts_with("issue comment") || joined.starts_with("pr comment") {
                "https://github.com/o/r/issues/8#issuecomment-1\n".to_string()
            } else if joined.starts_with("issue close")
                || joined.starts_with("pr merge")
                || joined.starts_with("pr checkout")
            {
                "".to_string()
            } else {
                return Err(crate::AgentsError::Io(std::io::Error::other(format!(
                    "unexpected gh args: {joined}"
                ))));
            };
            Ok(out)
        });
        (GitHubClient::with_runner(runner), calls)
    }

    #[test]
    fn writes_build_argv_without_shell() {
        let (client, calls) = mock_client();
        let url = client
            .create_issue("o/r", "title; rm -rf /", "body")
            .unwrap();
        assert_eq!(url, "https://github.com/o/r/issues/10");
        client.comment_issue("o/r", 8, "hi").unwrap();
        client.close_issue("o/r", 8, Some("done")).unwrap();
        client.comment_pull_request("o/r", 9, "lgtm").unwrap();
        client.merge_pull_request("o/r", 9, "merge", true).unwrap();
        assert!(client
            .merge_pull_request("o/r", 9, "octopus", false)
            .is_err());
        assert_eq!(
            GitHubClient::checkout_pull_request_args("o/r", 9),
            vec!["pr", "checkout", "9", "--repo", "o/r"]
        );
        let calls = calls.lock().unwrap();
        // Title travels as one argv entry, never shell-interpolated.
        assert!(calls[0].iter().any(|a| a == "title; rm -rf /"));
        assert!(calls
            .iter()
            .any(|args| args.contains(&"--delete-branch".to_string())));
    }

    #[test]
    fn checkout_execution_validates_cwd_and_runs_argv() {
        let (client, calls) = mock_client();
        let dir = std::env::temp_dir();
        client.checkout_pull_request("o/r", 9, &dir).unwrap();
        assert_eq!(
            calls.lock().unwrap().last().unwrap(),
            &vec!["pr", "checkout", "9", "--repo", "o/r"]
        );
        let missing = dir.join("agents-core-no-such-checkout-dir");
        let err = client
            .checkout_pull_request("o/r", 9, &missing)
            .unwrap_err();
        assert!(
            !err.to_string().contains("agents-core-no-such-checkout-dir"),
            "cwd echoed: {err}"
        );
        // Shape gate (empty / over 4096 / NUL) refuses before
        // the runner, without echoing the cwd.
        let before = calls.lock().unwrap().len();
        for bad in [
            std::path::PathBuf::new(),
            std::path::PathBuf::from("x".repeat(4097)),
            std::path::PathBuf::from("/tmp/a\0b"),
        ] {
            let err = client.checkout_pull_request("o/r", 9, &bad).unwrap_err();
            assert_eq!(err.wire_code(), "invalid_request", "{err:?}");
            assert!(err.to_string().len() < 160, "error unbounded: {err}");
        }
        assert_eq!(calls.lock().unwrap().len(), before, "runner not called");
    }

    #[test]
    fn pull_request_facts_envelope_and_check_normalization() {
        let (client, _) = mock_client();
        let facts = client.pull_request_facts("o/r", 9).unwrap();
        assert_eq!(facts["forge"], "github");
        assert_eq!(facts["state"], "merged");
        assert_eq!(facts["rawState"], "MERGED");
        // clippy FAILURE aggregates over test SUCCESS.
        assert_eq!(facts["checksStatus"], "failure");
        assert_eq!(facts["checks"][0]["status"], "success");
        assert_eq!(facts["checks"][1]["rawStatus"], "FAILURE");
        let manual = normalize_check(&GitHubCheck {
            name: "deploy".into(),
            state: "ACTION_REQUIRED".into(),
            bucket: None,
            link: None,
        });
        assert_eq!(manual.status, "failure");
        assert_eq!(manual.traits, vec!["action_required".to_string()]);
        assert_eq!(aggregate_checks(&[]), "none");
    }

    #[test]
    fn pull_request_view_checks_error_is_string_or_null_never_silent() {
        // Success (incl. rows present): checksError is null.
        let (client, _) = mock_client();
        let view = client.pull_request_view("o/r", 9).unwrap();
        assert_eq!(view["number"], 9);
        assert_eq!(view["checks"].as_array().unwrap().len(), 2);
        assert_eq!(view["checksError"], Value::Null);
        // Checks read fails: the PR still returns, checks is
        // empty, and checksError carries the failure instead of
        // an empty list reading as "no checks".
        let runner: GhRunner = Arc::new(move |args: &[String]| {
            let joined = args.join(" ");
            if joined.starts_with("pr view") {
                Ok(r#"{"number":9,"title":"auth","state":"OPEN","url":"u","headRefName":"feat","baseRefName":"main","mergeable":null,"mergedAt":null}"#.to_string())
            } else if joined.starts_with("pr checks") {
                Err(crate::AgentsError::Io(std::io::Error::other("checks boom")))
            } else {
                Err(crate::AgentsError::Io(std::io::Error::other(format!(
                    "unexpected gh args: {joined}"
                ))))
            }
        });
        let view = GitHubClient::with_runner(runner)
            .pull_request_view("o/r", 9)
            .unwrap();
        assert_eq!(view["title"], "auth");
        assert_eq!(view["checks"], serde_json::json!([]));
        assert!(
            view["checksError"]
                .as_str()
                .unwrap()
                .contains("checks boom"),
            "{view}"
        );
    }

    #[test]
    fn poll_wave_is_one_batched_graphql_request_with_budget_guard() {
        let (client, calls) = mock_client();
        let targets = vec![
            PollTarget {
                repo: "o/r".into(),
                number: 9,
            },
            PollTarget {
                repo: "o/r".into(),
                number: 9,
            },
            PollTarget {
                repo: "up/repo".into(),
                number: 3,
            },
        ];
        let mut budget = PollBudget::default();
        let out = client
            .poll_pull_requests(&targets, &mut budget, 1_797_071_400)
            .unwrap();
        // Exactly one gh invocation for the whole wave.
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert_eq!(out["results"].as_array().unwrap().len(), 2);
        assert_eq!(out["results"][0]["forgeSpecific"]["state"], "open");
        assert_eq!(out["results"][0]["forgeSpecific"]["headRefOid"], "abc");
        assert!(out["results"][1]["error"]
            .as_str()
            .unwrap()
            .contains("Could not resolve"));
        assert_eq!(out["rateLimit"]["remaining"], 4999);
        assert_eq!(budget.remaining, Some(4999));
        // Reserve exhausted before reset: no request is made.
        budget.remaining = Some(10);
        let out = client
            .poll_pull_requests(&targets, &mut budget, 1_797_071_400)
            .unwrap();
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert_eq!(out["budgetExhausted"], true);
        assert_eq!(out["results"][0]["error"], "budget_exhausted");
        // After reset time the guard allows polling again.
        assert!(budget.allows(1_797_073_201));
        // Query injection through repo parts is rejected.
        assert!(build_poll_query(&[PollTarget {
            repo: "o\") { rateLimit { remaining } } x: repository(owner: \"a".into(),
            number: 1,
        }])
        .is_err());
        // One cap, invalid-input code: empty wave, 51 entries
        // (duplicates included), and a malformed target are
        // all `invalid_request`, never `forge_error`/empty Ok.
        let target = |number: u64| PollTarget {
            repo: "o/r".into(),
            number,
        };
        for targets in [
            Vec::new(),
            (1..=51).map(target).collect::<Vec<_>>(),
            vec![target(1); 51],
            vec![PollTarget {
                repo: "noslash".into(),
                number: 1,
            }],
            vec![target(0)],
        ] {
            let err = build_poll_query(&targets).unwrap_err();
            assert_eq!(err.wire_code(), "invalid_request", "{err:?}");
            assert_eq!(err.cli_exit_code(), 2, "{err:?}");
        }
        // The cap itself is admitted.
        assert!(build_poll_query(&(1..=50).map(target).collect::<Vec<_>>()).is_ok());
    }

    #[test]
    fn poll_budget_merge_observed_window_rules() {
        let mut budget = PollBudget::default();
        // Partial observations never merge, into an empty or
        // an established budget alike.
        budget.record(Some(10), None);
        budget.record(None, Some(1_000));
        budget.record(None, None);
        assert_eq!(budget, PollBudget::default());
        // First complete observation establishes the window.
        budget.record(Some(500), Some(1_000));
        assert_eq!(
            (budget.remaining, budget.reset_at_unix),
            (Some(500), Some(1_000))
        );
        // Same reset: the lower remaining wins, in either
        // order — a stale snapshot cannot raise it back.
        budget.record(Some(900), Some(1_000));
        assert_eq!(budget.remaining, Some(500));
        budget.record(Some(50), Some(1_000));
        assert_eq!(budget.remaining, Some(50));
        budget.record(Some(400), Some(1_000));
        assert_eq!(budget.remaining, Some(50));
        // Partial observations leave the established window
        // untouched (no cross-window pairing).
        budget.record(Some(9_999), None);
        budget.record(None, Some(9_999));
        assert_eq!(
            (budget.remaining, budget.reset_at_unix),
            (Some(50), Some(1_000))
        );
        // Older reset is ignored outright, however large its
        // remaining.
        budget.record(Some(9_999), Some(999));
        assert_eq!(
            (budget.remaining, budget.reset_at_unix),
            (Some(50), Some(1_000))
        );
        // Newer reset replaces the window wholesale, even
        // with a lower remaining.
        budget.record(Some(10), Some(2_000));
        assert_eq!(
            (budget.remaining, budget.reset_at_unix),
            (Some(10), Some(2_000))
        );
        // The previous window is now the older one.
        budget.record(Some(9_999), Some(1_000));
        assert_eq!(
            (budget.remaining, budget.reset_at_unix),
            (Some(10), Some(2_000))
        );
    }

    #[test]
    fn probe_host_only_true_when_gh_authenticated() {
        let (client, _) = mock_client();
        assert!(client.probe_host("github.com"));
        assert!(!client.probe_host("evil.example.com"));
    }

    #[test]
    fn repository_reference_is_fork_parent() {
        let (client, _) = mock_client();
        let repo = client.repository("me/fork").unwrap();
        assert_eq!(repo.reference_repository(), "up/repo");
        assert_eq!(repo.default_branch_ref.unwrap().name, "main");
    }

    #[test]
    fn pull_request_issue_and_checks_parse() {
        let (client, calls) = mock_client();
        let pr = client.pull_request("o/r", 9).unwrap();
        assert_eq!(pr.state, "MERGED");
        assert_eq!(client.list_pull_requests("o/r", "all", 5).unwrap().len(), 1);
        assert_eq!(client.issue("o/r", 8).unwrap().state, "CLOSED");
        assert_eq!(client.list_issues("o/r", "all", 5).unwrap().len(), 1);
        assert!(client.list_pull_requests("o/r", "--json", 5).is_err());
        assert!(client.list_issues("o/r", "merged", 5).is_err());
        let checks = client.pull_request_checks("o/r", 9).unwrap();
        assert_eq!(checks[0].bucket.as_deref(), Some("pass"));
        assert_eq!(checks[1].state, "FAILURE");
        // Every invocation names the repo explicitly (no cwd default).
        assert!(calls.lock().unwrap().iter().all(|args| args
            .iter()
            .any(|a| a == "o/r" || a == "me/fork" || a == "auth")));
    }
    #[test]
    fn pin_gh_args_qualifies_repo_and_api() {
        let v = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(
            pin_gh_args(&v(&["pr", "view", "9", "--repo", "o/r"]), "github.com"),
            v(&["pr", "view", "9", "--repo", "github.com/o/r"])
        );
        assert_eq!(
            pin_gh_args(&v(&["repo", "view", "o/r", "--json", "url"]), "github.com"),
            v(&["repo", "view", "github.com/o/r", "--json", "url"])
        );
        assert_eq!(
            pin_gh_args(&v(&["api", "graphql", "-f", "query=x"]), "github.com"),
            v(&[
                "api",
                "--hostname",
                "github.com",
                "graphql",
                "-f",
                "query=x"
            ])
        );
        // Already-qualified and --repo= values are not rewritten
        // into host/HOST/owner/repo; a flag value is left alone.
        assert_eq!(
            pin_gh_args(
                &v(&["pr", "view", "9", "--repo", "github.com/o/r"]),
                "github.com"
            ),
            v(&["pr", "view", "9", "--repo", "github.com/o/r"])
        );
        assert_eq!(
            pin_gh_args(&v(&["pr", "view", "9", "--repo=o/r"]), "github.com"),
            v(&["pr", "view", "9", "--repo=github.com/o/r"])
        );
        assert_eq!(
            pin_gh_args(&v(&["repo", "view", "github.com/o/r"]), "github.com"),
            v(&["repo", "view", "github.com/o/r"])
        );
        // Pinned client: recorded argv carries the host.
        let (client, calls) = mock_client();
        let client = client.pinned("github.com");
        let _ = client.pull_request("o/r", 9).unwrap();
        assert!(calls.lock().unwrap()[0].contains(&"github.com/o/r".to_string()));
        // An unnormalized pin is normalized in argv (trim,
        // case, trailing dots, BOM), not passed raw to `gh`.
        assert_eq!(
            pin_gh_args(
                &v(&["pr", "view", "9", "--repo", "o/r"]),
                "\u{feff}  GitHub.COM..  "
            ),
            v(&["pr", "view", "9", "--repo", "github.com/o/r"])
        );
        assert_eq!(
            pin_gh_args(&v(&["api", "graphql"]), "  GHE.Corp.Example. "),
            v(&["api", "--hostname", "ghe.corp.example", "graphql"])
        );
        let (client, calls) = mock_client();
        let client = client.pinned("  GitHub.COM. ");
        let _ = client.pull_request("o/r", 9).unwrap();
        assert!(calls.lock().unwrap()[0].contains(&"github.com/o/r".to_string()));
    }

    #[test]
    fn with_cancellation_preserves_pin_and_token_strip() {
        // Labeled runners record (variant, argv) per call.
        type Calls = Arc<Mutex<Vec<(&'static str, Vec<String>)>>>;
        let make_client = |calls: &Calls| -> GitHubClient {
            let labeled = |label: &'static str| -> GhRunner {
                let calls = calls.clone();
                Arc::new(move |args: &[String]| {
                    calls.lock().unwrap().push((label, args.to_vec()));
                    Ok(r#"{"nameWithOwner":"me/fork","defaultBranchRef":{"name":"main"},"parent":null,"url":null}"#.to_string())
                })
            };
            let labeled_cwd = |label: &'static str| -> GhCwdRunner {
                let calls = calls.clone();
                Arc::new(move |args: &[String], _cwd: &Path| {
                    calls.lock().unwrap().push((label, args.to_vec()));
                    Ok(String::new())
                })
            };
            GitHubClient {
                runner: labeled("preserve"),
                cwd_runner: labeled_cwd("preserve-cwd"),
                strip_runner: Some(labeled("strip")),
                strip_cwd_runner: Some(labeled_cwd("strip-cwd")),
                pinned_host: None,
                default_runners: false,
                parse_budget: crate::parse_budget::shared_parse_budget(),
            }
        };

        // Pin first, then cancellation: a self-hosted pin still
        // selects the stripped runner and host-qualifies argv.
        // The pin is normalized in argv in either order.
        let calls: Calls = Arc::default();
        let token = crate::subprocess::CancelToken::new();
        let client = make_client(&calls)
            .pinned("  GHE.Corp.Example. ")
            .with_cancellation(token.clone());
        client.repository("me/fork").unwrap();
        {
            let calls = calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, "strip");
            assert!(calls[0].1.contains(&"ghe.corp.example/me/fork".to_string()));
        }
        // Cancelled: no further invocation reaches the runner.
        token.cancel();
        let err = client.repository("me/fork").unwrap_err();
        assert!(err.to_string().contains("cancelled"), "{err}");
        assert_eq!(calls.lock().unwrap().len(), 1);

        // Cancellation first, then pin: github.com still
        // selects the token-preserving runner, with the pin
        // normalized exactly as in the pin-first order above
        // (previously this order passed the raw host to `gh`
        // while pin-first re-pinned the normalized host).
        let calls: Calls = Arc::default();
        let token = crate::subprocess::CancelToken::new();
        let client = make_client(&calls)
            .with_cancellation(token)
            .pinned("\u{feff}GitHub.COM..");
        client.repository("me/fork").unwrap();
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "preserve");
        assert!(calls[0].1.contains(&"github.com/me/fork".to_string()));
    }

    #[test]
    fn cloud_token_runner_only_for_github_com_targets() {
        // Labeled runners record which env variant ran each call.
        let labels: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        let labeled = |label: &'static str| -> GhRunner {
            let labels = labels.clone();
            Arc::new(move |args: &[String]| {
                labels.lock().unwrap().push(label);
                if args.first().map(String::as_str) == Some("auth") {
                    Ok("Logged in".to_string())
                } else {
                    Ok(r#"{"nameWithOwner":"me/fork","defaultBranchRef":{"name":"main"},"parent":null,"url":null}"#.to_string())
                }
            })
        };
        let labeled_cwd = |label: &'static str| -> GhCwdRunner {
            let labels = labels.clone();
            Arc::new(move |_args: &[String], _cwd: &Path| {
                labels.lock().unwrap().push(label);
                Ok(String::new())
            })
        };
        let client = GitHubClient {
            runner: labeled("preserve"),
            cwd_runner: labeled_cwd("preserve-cwd"),
            strip_runner: Some(labeled("strip")),
            strip_cwd_runner: Some(labeled_cwd("strip-cwd")),
            pinned_host: None,
            default_runners: false,
            parse_budget: crate::parse_budget::shared_parse_budget(),
        };
        // Probe: github.com preserves, self-hosted/GHES strips.
        assert!(client.probe_host("github.com"));
        assert!(client.probe_host("ghe.corp.example"));
        // Pinned operations follow the pin.
        let ghe = GitHubClient {
            runner: labeled("preserve"),
            cwd_runner: labeled_cwd("preserve-cwd"),
            strip_runner: Some(labeled("strip")),
            strip_cwd_runner: Some(labeled_cwd("strip-cwd")),
            pinned_host: None,
            default_runners: false,
            parse_budget: crate::parse_budget::shared_parse_budget(),
        }
        .pinned("ghe.corp.example");
        ghe.repository("me/fork").unwrap();
        let cloud = GitHubClient {
            runner: labeled("preserve"),
            cwd_runner: labeled_cwd("preserve-cwd"),
            strip_runner: Some(labeled("strip")),
            strip_cwd_runner: Some(labeled_cwd("strip-cwd")),
            pinned_host: None,
            default_runners: false,
            parse_budget: crate::parse_budget::shared_parse_budget(),
        }
        .pinned("github.com");
        cloud.repository("me/fork").unwrap();
        assert_eq!(
            labels.lock().unwrap().as_slice(),
            ["preserve", "strip", "strip", "preserve"]
        );

        // Unpinned checkout follows the checkout's origin host.
        let checkout_labels = |origin: &str| -> Vec<&'static str> {
            labels.lock().unwrap().clear();
            let dir = tempfile::tempdir().unwrap();
            for args in [
                vec!["init", "-b", "main"],
                vec!["remote", "add", "origin", origin],
            ] {
                let status = std::process::Command::new("git")
                    .args(&args)
                    .current_dir(dir.path())
                    .env_remove("GIT_DIR")
                    .env_remove("GIT_WORK_TREE")
                    .status()
                    .unwrap();
                assert!(status.success(), "git {args:?}");
            }
            client.checkout_pull_request("o/r", 9, dir.path()).unwrap();
            labels.lock().unwrap().clone()
        };
        assert_eq!(
            checkout_labels("https://ghe.corp.example/o/r.git"),
            ["strip-cwd"]
        );
        assert_eq!(checkout_labels("git@github.com:o/r.git"), ["preserve-cwd"]);
    }
    #[test]
    fn cap_field_truncates_on_char_boundary_with_marker() {
        assert_eq!(crate::forge::cap_field("short", 256), "short");
        let capped = crate::forge::cap_field(&"é".repeat(200), 255);
        assert!(capped.len() <= 255 + 3 && capped.ends_with('…'), "{capped}");
    }
}
