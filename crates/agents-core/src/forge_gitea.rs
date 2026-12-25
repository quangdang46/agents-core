//! Gitea-family forge client over the `tea` CLI (read + write slice).
//!
//! Same shape as `forge_github`/`forge_gitlab`: argv-only, injectable
//! runner, `tea` owns authentication and login selection. Covers
//! Gitea, Forgejo, and Codeberg instances configured in `tea`.
//! Writes are permission-gated by callers (daemon RPC layer).

use serde::Deserialize;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

pub type TeaRunner = crate::forge::ForgeCliRunner;

/// Runs one `tea` invocation in a working directory (checkout).
pub type TeaCwdRunner = crate::forge::ForgeCliCwdRunner;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GiteaPullRequest {
    pub index: u64,
    pub title: String,
    pub state: String,
    pub html_url: String,
    pub head: GiteaRef,
    pub base: GiteaRef,
    /// Gitea reports a merged PR as `state: "closed"` plus this
    /// flag; older `tea` output may omit it.
    #[serde(default)]
    pub merged: bool,
    #[serde(default)]
    pub merged_at: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub draft: bool,
    #[serde(default)]
    pub mergeable: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GiteaRef {
    #[serde(rename = "ref")]
    pub name: String,
    #[serde(default)]
    pub sha: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GiteaIssue {
    pub index: u64,
    pub title: String,
    pub state: String,
    pub html_url: String,
}

pub struct GiteaClient {
    runner: TeaRunner,
    cwd_runner: TeaCwdRunner,
    /// See `GitHubClient::default_runners`.
    default_runners: bool,
    /// Shared parse-expansion budget charged in
    /// `run_json` (loop 59 M4).
    parse_budget: std::sync::Arc<crate::parse_budget::ParseBudget>,
}

/// Path-injection guard: repo is embedded in API paths, so it
/// must be plain owner/name.
fn valid_repo_path(repo: &str) -> bool {
    let mut parts = repo.split('/');
    matches!(
        (parts.next(), parts.next(), parts.next()),
        (Some(o), Some(r), None)
            if !o.is_empty()
                && !r.is_empty()
                && [o, r].iter().all(|p| {
                    p.chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
                        && !p.contains("..")
                })
    )
}

/// Find the login name for `host` in `tea login list` output: a
/// table row whose URL cell's host matches, with the login name in
/// the first cell. Box-drawing borders and the header row are
/// skipped by construction (the header carries no URL).
/// Split an authority / host pin into (normalized host, port).
/// Handles userinfo, `[v6]:port`, and a trailing path/query/
/// fragment on URL authorities (`host#frag`, `host?x`): the
/// fragment must not become part of the host, and a non-numeric
/// "port" is not a port (fail closed: it stays in the host and
/// simply will not match a real wanted host).
fn split_host_port(authority: &str) -> (String, Option<u16>) {
    let authority = authority.split(['/', '?', '#']).next().unwrap_or(authority);
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    if let Some(rest) = authority.strip_prefix('[') {
        if let Some((host, tail)) = rest.split_once(']') {
            let port = tail.strip_prefix(':').and_then(|p| p.parse::<u16>().ok());
            return (crate::forge::normalize_host(host), port);
        }
    }
    match authority.rsplit_once(':') {
        Some((host, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
            (crate::forge::normalize_host(host), port.parse::<u16>().ok())
        }
        _ => (crate::forge::normalize_host(authority), None),
    }
}

fn parse_tea_login_for_host(text: &str, host: &str) -> Option<String> {
    let (wanted_host, wanted_port) = split_host_port(host.trim());
    for line in text.lines() {
        let cells: Vec<&str> = line
            .split(['│', '|'])
            .map(str::trim)
            .filter(|cell| !cell.is_empty())
            .collect();
        // Whitespace-table fallback: no border characters at all.
        let cells: Vec<&str> = if cells.len() <= 1 {
            line.split_whitespace().collect()
        } else {
            cells
        };
        let Some(name) = cells.first() else { continue };
        let url_authority = cells.iter().skip(1).find_map(|cell| {
            let rest = cell
                .strip_prefix("https://")
                .or_else(|| cell.strip_prefix("http://"))?;
            Some(split_host_port(rest))
        });
        // Host must match; an explicit wanted port must match
        // the login URL's port exactly (a login for the same
        // host on another port is another instance).
        let host_matches = url_authority.as_ref().is_some_and(|(url_host, url_port)| {
            *url_host == wanted_host && wanted_port.is_none_or(|port| *url_port == Some(port))
        });
        if host_matches
            && !name.eq_ignore_ascii_case("name")
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Some(name.to_string());
        }
    }
    None
}

impl Default for GiteaClient {
    fn default() -> Self {
        Self::new()
    }
}

impl GiteaClient {
    pub fn new() -> Self {
        GiteaClient {
            runner: crate::forge::default_cli_runner("tea", &[]),
            cwd_runner: crate::forge::default_cli_cwd_runner("tea", &[]),
            default_runners: true,
            parse_budget: crate::parse_budget::shared_parse_budget(),
        }
    }

    /// Same client, with every `tea` invocation cancellable
    /// via `cancel` (secret-stripped as before: tea keeps auth
    /// in its own config). Cancelling kills the local `tea`
    /// process group only; a request already sent to the
    /// instance may still land.
    pub fn with_cancellation(mut self, cancel: crate::subprocess::CancelToken) -> Self {
        if self.default_runners {
            self.runner = crate::forge::default_cli_runner_with_cancel("tea", &[], cancel.clone());
            self.cwd_runner = crate::forge::default_cli_cwd_runner_with_cancel("tea", &[], cancel);
        } else {
            self.runner = crate::forge::cancellable_runner(self.runner, cancel.clone());
            self.cwd_runner = crate::forge::cancellable_cwd_runner(self.cwd_runner, cancel);
        }
        self
    }

    pub fn with_runner(runner: TeaRunner) -> Self {
        let cwd_runner: TeaCwdRunner = {
            let runner = runner.clone();
            Arc::new(move |args: &[String], _cwd: &Path| runner(args))
        };
        GiteaClient {
            runner,
            cwd_runner,
            default_runners: false,
            parse_budget: crate::parse_budget::shared_parse_budget(),
        }
    }

    fn run_json(&self, args: &[String]) -> crate::Result<(Value, crate::parse_budget::ParseGuard)> {
        let stdout = (self.runner)(args)?;
        crate::forge::parse_forge_json(&self.parse_budget, &stdout)
    }

    fn run_text(&self, args: &[String]) -> crate::Result<String> {
        (self.runner)(args)
    }

    /// True when `tea` has a configured login (any instance).
    pub fn probe(&self) -> bool {
        (self.runner)(&["login".into(), "list".into()]).is_ok()
    }

    /// True when `tea` has a configured login for exactly `host`
    /// (trust gate for self-hosted instances).
    pub fn probe_host(&self, host: &str) -> bool {
        self.login_for_host(host).is_some()
    }

    /// The `tea` login whose configured URL host is `host`, from
    /// `tea login list`. Fail-closed: a table this parser cannot
    /// match to the host yields `None`, never the default login,
    /// so credentials are not routed to another instance.
    fn login_for_host(&self, host: &str) -> Option<String> {
        let text = (self.runner)(&["login".into(), "list".into()]).ok()?;
        parse_tea_login_for_host(&text, host)
    }

    /// Repository that owns issue/PR numbers for `repo` on `host`:
    /// `parent` when `repo` is a fork, else `repo` itself
    /// (docs/forge-providers.md `forgeWeb`). Names the origin
    /// repository explicitly and selects the login for `host`;
    /// any CLI failure rejects (the caller retries after 60s).
    /// Mock-proven like the other `tea api` reads: no
    /// authenticated tea login on this host.
    pub fn reference_repository(&self, host: &str, repo: &str) -> crate::Result<String> {
        if !valid_repo_path(repo) {
            return Err(crate::AgentsError::Other(format!(
                "invalid repo for gitea reference lookup: {repo}"
            )));
        }
        let login = self.login_for_host(host).ok_or_else(|| {
            crate::AgentsError::Other(format!("no tea login is configured for '{host}'"))
        })?;
        let (value, _parse_guard) = self.run_json(&[
            "api".into(),
            "--login".into(),
            login,
            format!("/repos/{repo}"),
        ])?;
        let reference = value
            .get("parent")
            .and_then(|parent| parent.get("full_name"))
            .and_then(Value::as_str)
            .or_else(|| value.get("full_name").and_then(Value::as_str))
            .ok_or_else(|| {
                crate::AgentsError::Other(format!("tea api /repos/{repo} carried no full_name"))
            })?;
        Ok(reference.to_string())
    }

    pub fn pull_request(&self, repo: &str, index: u64) -> crate::Result<GiteaPullRequest> {
        let (value, _parse_guard) = self.run_json(&[
            "pr".into(),
            index.to_string(),
            "--repo".into(),
            repo.into(),
            "--output".into(),
            "json".into(),
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    /// Combined commit-status checks for a head sha via
    /// `tea api` (tea >= 0.12; older tea has no `api` command and
    /// the read degrades in facts). Covers external CI and
    /// Actions, which both write commit statuses. Argv verified
    /// against tea 0.16.0 `tea api --help` (endpoint prefixed
    /// with /api/v1/, GET default); live-instance proof pending
    /// an authenticated login, so this is mock-proven.
    pub fn commit_status_checks(
        &self,
        repo: &str,
        sha: &str,
    ) -> crate::Result<Vec<crate::forge::NormalizedCheck>> {
        if !valid_repo_path(repo)
            || !(7..=64).contains(&sha.len())
            || !sha.chars().all(|c| c.is_ascii_hexdigit())
        {
            return Err(crate::AgentsError::Other(format!(
                "invalid repo/sha for gitea status read: {repo}@{sha}"
            )));
        }
        #[derive(Deserialize)]
        struct Combined {
            #[serde(default)]
            total_count: u64,
            #[serde(default)]
            statuses: Vec<Status>,
        }
        #[derive(Deserialize)]
        struct Status {
            #[serde(default)]
            context: String,
            #[serde(default)]
            status: String,
            #[serde(default)]
            target_url: Option<String>,
        }
        let mut checks = Vec::new();
        let mut page = 1u64;
        loop {
            if page > 10 {
                return Err(crate::AgentsError::Other(
                    "gitea commit statuses exceed 10 pages".to_string(),
                ));
            }
            let (value, _parse_guard) = self.run_json(&[
                "api".into(),
                format!("/repos/{repo}/commits/{sha}/status?limit=50&page={page}"),
            ])?;
            let combined: Combined =
                serde_json::from_value(value).map_err(crate::AgentsError::from)?;
            // Loop 59 L6: never trust the server's page
            // size — a page larger than the requested
            // limit=50 is refused instead of feeding an
            // unbounded checks vector.
            if combined.statuses.len() > 50 {
                return Err(crate::AgentsError::Other(format!(
                    "gitea commit statuses page exceeds requested page size 50 (got {})",
                    combined.statuses.len()
                )));
            }
            // The retained total is capped too: a
            // total_count past the 10-page × 50 bound is
            // refused on the first page instead of after
            // ten requests.
            if combined.total_count > 500 {
                return Err(crate::AgentsError::Other(format!(
                    "gitea commit statuses total {} exceeds the 500-status bound",
                    combined.total_count
                )));
            }
            let got = combined.statuses.len() as u64;
            for st in combined.statuses {
                // Kernel contract: warning -> failure (unlike
                // GitHub warning -> success); trait records why.
                let traits = if st.status.eq_ignore_ascii_case("warning") {
                    vec![crate::forge::CHECK_TRAIT_WARNING.to_string()]
                } else {
                    Vec::new()
                };
                checks.push(crate::forge::NormalizedCheck {
                    name: st.context,
                    status: agents_forge::gitea_status::map_gitea_commit_state(&st.status)
                        .to_string(),
                    traits,
                    raw_status: st.status,
                    link: st.target_url,
                });
            }
            // Termination must not trust a missing
            // total_count (serde default 0): a short page
            // ends the walk, a full page with no total
            // keeps paging (still page-capped above).
            let done = got == 0
                || (combined.total_count > 0 && checks.len() as u64 >= combined.total_count)
                || (combined.total_count == 0 && got < 50);
            if done {
                break;
            }
            page += 1;
        }
        Ok(checks)
    }

    /// Actions workflow runs for a head sha via `tea api`
    /// (`GET /repos/{repo}/actions/runs`, Gitea >= 1.25;
    /// older instances 404 and facts degrade). Run-level
    /// detail beyond combined commit status: id, name,
    /// status/conclusion, link. Mock-proven only; no
    /// authenticated tea login on this host.
    pub fn actions_runs(&self, repo: &str, sha: &str) -> crate::Result<Vec<Value>> {
        if !valid_repo_path(repo)
            || !(7..=64).contains(&sha.len())
            || !sha.chars().all(|c| c.is_ascii_hexdigit())
        {
            return Err(crate::AgentsError::Other(format!(
                "invalid repo/sha for gitea actions read: {repo}@{sha}"
            )));
        }
        let (value, _parse_guard) = self.run_json(&[
            "api".into(),
            format!("/repos/{repo}/actions/runs?head_sha={sha}&limit=50&page=1"),
        ])?;
        let runs_len = value
            .get("workflow_runs")
            .and_then(|v| v.as_array())
            .map_or(0, |runs| runs.len());
        if runs_len > 50 {
            return Err(crate::AgentsError::Other(format!(
                "gitea actions runs page exceeds requested page size 50 (got {runs_len})"
            )));
        }
        let runs = value
            .get("workflow_runs")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        Ok(runs
            .into_iter()
            .filter(|run| run.get("head_sha").and_then(|v| v.as_str()) == Some(sha))
            .map(|run| {
                serde_json::json!({
                    "id": run.get("id"),
                    "runNumber": run.get("run_number"),
                    "name": run.get("name").or_else(|| run.get("display_title")),
                    "status": run.get("status"),
                    "conclusion": run.get("conclusion"),
                    "url": run.get("html_url"),
                    "headSha": run.get("head_sha"),
                    "headBranch": run.get("head_branch"),
                    "createdAt": run.get("created_at"),
                })
            })
            .collect())
    }

    /// Change-request facts as the open `forgeSpecific` envelope
    /// (docs/forge-providers.md), mirroring the GitHub/GitLab
    /// facts shape. The facts-family tag is always `gitea`, even
    /// for Forgejo/Codeberg instances. Gitea reports merged PRs
    /// as closed plus a `merged` flag, so the normalized state
    /// prefers `merged`; the raw state is preserved. Checks come
    /// from the combined commit status of the head sha; a failed
    /// checks read degrades to `checksStatus: "none"` plus
    /// `checksError`, never hiding the PR itself.
    pub fn pull_request_facts(&self, repo: &str, index: u64) -> crate::Result<Value> {
        let pr = self.pull_request(repo, index)?;
        let state = if pr.merged {
            "merged"
        } else {
            pr.state.as_str()
        };
        let (checks, checks_status, checks_error) = match pr.head.sha.as_deref() {
            Some(sha) => match self.commit_status_checks(repo, sha) {
                Ok(checks) => {
                    let status = crate::forge::aggregate_checks(&checks);
                    (checks, status, None)
                }
                Err(e) => (Vec::new(), "none", Some(e.to_string())),
            },
            None => (Vec::new(), "none", Some("head sha unavailable".to_string())),
        };
        let checks_json = serde_json::to_value(&checks).unwrap_or(Value::Null);
        Ok(serde_json::json!({
            "forge": "gitea",
            "number": pr.index,
            "title": crate::forge::cap_field(&pr.title, 1024),
            "state": crate::forge::cap_field(state, 64),
            "rawState": crate::forge::cap_field(&pr.state, 64),
            "url": crate::forge::cap_field(&pr.html_url, 2048),
            "headRefName": crate::forge::cap_field(&pr.head.name, 256),
            "headRefOid": crate::forge::cap_opt(&pr.head.sha, 128),
            "baseRefName": crate::forge::cap_field(&pr.base.name, 256),
            "isDraft": pr.draft,
            "mergeable": pr.mergeable,
            "mergedAt": crate::forge::cap_opt(&pr.merged_at, 64),
            "updatedAt": crate::forge::cap_opt(&pr.updated_at, 64),
            "checks": checks_json,
            "checksStatus": checks_status,
            "checksError": checks_error,
        }))
    }

    pub fn issue(&self, repo: &str, index: u64) -> crate::Result<GiteaIssue> {
        let (value, _parse_guard) = self.run_json(&[
            "issue".into(),
            index.to_string(),
            "--repo".into(),
            repo.into(),
            "--output".into(),
            "json".into(),
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn create_issue(&self, repo: &str, title: &str, body: &str) -> crate::Result<String> {
        let out = self.run_text(&[
            "issue".into(),
            "create".into(),
            "--repo".into(),
            repo.into(),
            "--title".into(),
            title.into(),
            "--description".into(),
            body.into(),
        ])?;
        Ok(out.trim().to_string())
    }

    pub fn close_issue(&self, repo: &str, index: u64) -> crate::Result<()> {
        self.run_text(&[
            "issue".into(),
            "close".into(),
            index.to_string(),
            "--repo".into(),
            repo.into(),
        ])?;
        Ok(())
    }

    /// Merge a PR. `style`: `merge` | `squash` | `rebase`.
    pub fn merge_pull_request(
        &self,
        repo: &str,
        index: u64,
        style: &str,
        delete_branch: bool,
    ) -> crate::Result<()> {
        crate::forge::validate_forge_enum_field("method", style)
            .map_err(crate::AgentsError::Other)?;
        if !matches!(style, "merge" | "squash" | "rebase") {
            return Err(crate::AgentsError::Other(
                "unknown merge style (merge|squash|rebase)".to_string(),
            ));
        }
        let mut args = vec![
            "pr".into(),
            "merge".into(),
            index.to_string(),
            "--repo".into(),
            repo.into(),
            "--style".into(),
            style.into(),
        ];
        if delete_branch {
            args.push("--delete-branch".into());
        }
        self.run_text(&args)?;
        Ok(())
    }

    /// Argv for checking out a PR in a working directory.
    pub fn checkout_pull_request_args(repo: &str, index: u64) -> Vec<String> {
        vec![
            "pulls".into(),
            "checkout".into(),
            index.to_string(),
            "--repo".into(),
            repo.into(),
        ]
    }

    /// Check out a PR branch in an existing working directory.
    /// Mutates that checkout; callers permission-gate it (daemon
    /// RPC layer requires `daemon.manage`). A missing or
    /// non-directory `cwd` is an explicit error, never a fallback
    /// to the daemon's own directory.
    pub fn checkout_pull_request(&self, repo: &str, index: u64, cwd: &Path) -> crate::Result<()> {
        crate::forge::validate_forge_checkout_cwd_path(cwd)?;
        let args = Self::checkout_pull_request_args(repo, index);
        (self.cwd_runner)(&args, cwd)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn gitea_read_write_argv() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let runner: TeaRunner = Arc::new(move |args: &[String]| {
            recorded.lock().unwrap().push(args.to_vec());
            let joined = args.join(" ");
            let out = if joined.starts_with("login list") {
                "codeberg".to_string()
            } else if joined.starts_with("pr ") && joined.contains("--output") {
                r#"{"index":5,"title":"feat","state":"closed","html_url":"u","head":{"ref":"feat"},"base":{"ref":"main"}}"#.to_string()
            } else if joined.starts_with("issue ") && joined.contains("--output") {
                r#"{"index":2,"title":"bug","state":"open","html_url":"u"}"#.to_string()
            } else if joined.starts_with("issue create") {
                "https://codeberg.org/o/r/issues/3\n".to_string()
            } else if joined.starts_with("issue close")
                || joined.starts_with("pr merge")
                || joined.starts_with("pulls checkout")
            {
                "".to_string()
            } else {
                return Err(crate::AgentsError::Other(format!(
                    "unexpected tea args: {joined}"
                )));
            };
            Ok(out)
        });
        let client = GiteaClient::with_runner(runner);
        assert!(client.probe());
        assert_eq!(client.pull_request("o/r", 5).unwrap().head.name, "feat");
        assert_eq!(client.issue("o/r", 2).unwrap().state, "open");
        assert_eq!(
            client.create_issue("o/r", "t; rm -rf /", "b").unwrap(),
            "https://codeberg.org/o/r/issues/3"
        );
        client.close_issue("o/r", 2).unwrap();
        client.merge_pull_request("o/r", 5, "squash", true).unwrap();
        assert!(client
            .merge_pull_request("o/r", 5, "octopus", false)
            .is_err());
        let calls = calls.lock().unwrap();
        assert!(calls.iter().flatten().any(|a| a == "t; rm -rf /"));
    }

    #[test]
    fn pull_request_facts_envelope_and_merged_normalization() {
        let runner: TeaRunner = Arc::new(move |args: &[String]| {
            let joined = args.join(" ");
            if joined.contains("/actions/runs") {
                assert_eq!(
                    joined,
                    "api /repos/o/r/actions/runs?head_sha=abc1234&limit=50&page=1"
                );
                Ok(r#"{"total_count":2,"workflow_runs":[{"id":9,"run_number":3,"name":"ci","status":"completed","conclusion":"success","html_url":"https://ci/run/9","head_sha":"abc1234","head_branch":"feat","created_at":"2026-12-12T00:00:00Z"},{"id":10,"name":"other","status":"completed","conclusion":"failure","head_sha":"fffffff"}]}"#.to_string())
            } else if joined.starts_with("api ") {
                assert_eq!(
                    joined,
                    "api /repos/o/r/commits/abc1234/status?limit=50&page=1"
                );
                Ok(r#"{"state":"failure","sha":"abc1234","total_count":3,"statuses":[{"context":"ci/build","status":"success","target_url":"https://ci/1"},{"context":"ci/lint","status":"warning","target_url":null},{"context":"ci/test","status":"running"}]}"#.to_string())
            } else if joined.starts_with("pr ") && joined.contains("--output") {
                Ok(r#"{"index":5,"title":"feat","state":"closed","html_url":"u","head":{"ref":"feat","sha":"abc1234"},"base":{"ref":"main","sha":"def456"},"merged":true,"merged_at":"2026-12-12T00:00:00Z","updated_at":"2026-12-12T01:00:00Z","draft":false,"mergeable":true}"#.to_string())
            } else {
                Err(crate::AgentsError::Other(format!(
                    "unexpected tea args: {joined}"
                )))
            }
        });
        let client = GiteaClient::with_runner(runner);
        let facts = client.pull_request_facts("o/r", 5).unwrap();
        assert_eq!(facts["forge"], "gitea");
        assert_eq!(facts["state"], "merged");
        assert_eq!(facts["rawState"], "closed");
        assert_eq!(facts["headRefOid"], "abc1234");
        assert_eq!(facts["baseRefName"], "main");
        assert_eq!(facts["isDraft"], false);
        assert_eq!(facts["mergeable"], true);
        assert_eq!(facts["mergedAt"], "2026-12-12T00:00:00Z");
        // Warning maps to failure per kernel contract, so the
        // aggregate is failure despite a running check.
        assert_eq!(facts["checksStatus"], "failure");
        assert_eq!(facts["checksError"], Value::Null);
        assert_eq!(facts["checks"][0]["status"], "success");
        assert_eq!(facts["checks"][1]["status"], "failure");
        assert_eq!(facts["checks"][1]["traits"][0], "warning");
        assert_eq!(facts["checks"][1]["rawStatus"], "warning");
        assert_eq!(facts["checks"][2]["status"], "pending");
        // Run-level detail is library-only (no facts wire yet),
        // filtered to the head sha.
        let runs = client.actions_runs("o/r", "abc1234").unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0]["id"], 9);
        assert_eq!(runs[0]["conclusion"], "success");
    }

    #[test]
    fn checkout_execution_validates_cwd_and_runs_argv() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let runner: TeaRunner = Arc::new(move |args: &[String]| {
            recorded.lock().unwrap().push(args.to_vec());
            Ok(String::new())
        });
        let client = GiteaClient::with_runner(runner);
        let dir = std::env::temp_dir();
        client.checkout_pull_request("o/r", 5, &dir).unwrap();
        assert_eq!(
            calls.lock().unwrap().last().unwrap(),
            &vec!["pulls", "checkout", "5", "--repo", "o/r"]
        );
        let missing = dir.join("agents-core-no-such-checkout-dir");
        let err = client
            .checkout_pull_request("o/r", 5, &missing)
            .unwrap_err();
        assert!(
            !err.to_string().contains("agents-core-no-such-checkout-dir"),
            "cwd echoed: {err}"
        );
        let before = calls.lock().unwrap().len();
        for bad in [
            std::path::PathBuf::new(),
            std::path::PathBuf::from("x".repeat(4097)),
            std::path::PathBuf::from("/tmp/a\0b"),
        ] {
            let err = client.checkout_pull_request("o/r", 5, &bad).unwrap_err();
            assert_eq!(err.wire_code(), "invalid_request", "{err:?}");
            assert!(err.to_string().len() < 160, "error unbounded: {err}");
        }
        assert_eq!(calls.lock().unwrap().len(), before, "runner not called");
    }

    #[test]
    fn tea_login_host_parse_port_fragment_query() {
        let table = "mine | https://git.example.com:3000/path#frag | me\n\
                     other | https://other.example.com#frag | me\n\
                     plain | http://plain.example.com?x=1 | me";
        assert_eq!(
            parse_tea_login_for_host(table, "git.example.com").as_deref(),
            Some("mine")
        );
        assert_eq!(
            parse_tea_login_for_host(table, "git.example.com:3000").as_deref(),
            Some("mine")
        );
        assert_eq!(
            parse_tea_login_for_host(table, "git.example.com:3001"),
            None
        );
        assert_eq!(
            parse_tea_login_for_host(table, "other.example.com").as_deref(),
            Some("other")
        );
        assert_eq!(
            parse_tea_login_for_host(table, "plain.example.com").as_deref(),
            Some("plain")
        );
        assert_eq!(parse_tea_login_for_host(table, "missing.example.com"), None);
    }

    #[test]
    fn checks_degrade_pagination_and_path_guard() {
        // tea api failure degrades facts, PR still returned.
        let runner: TeaRunner = Arc::new(move |args: &[String]| {
            let joined = args.join(" ");
            if joined.starts_with("api ") {
                Err(crate::AgentsError::Other("no api command".into()))
            } else {
                Ok(r#"{"index":5,"title":"feat","state":"open","html_url":"u","head":{"ref":"feat","sha":"abc12344"},"base":{"ref":"main"}}"#.to_string())
            }
        });
        let client = GiteaClient::with_runner(runner);
        let facts = client.pull_request_facts("o/r", 5).unwrap();
        assert_eq!(facts["checksStatus"], "none");
        assert!(facts["checksError"].as_str().unwrap().contains("no api"));

        // Pagination walks total_count; empty -> none.
        let runner: TeaRunner = Arc::new(move |args: &[String]| {
            let joined = args.join(" ");
            if joined.contains("page=1") {
                Ok(
                    r#"{"total_count":2,"statuses":[{"context":"a","status":"success"}]}"#
                        .to_string(),
                )
            } else if joined.contains("page=2") {
                Ok(
                    r#"{"total_count":2,"statuses":[{"context":"b","status":"skipped"}]}"#
                        .to_string(),
                )
            } else {
                Err(crate::AgentsError::Other(format!("unexpected: {joined}")))
            }
        });
        let client = GiteaClient::with_runner(runner);
        let checks = client.commit_status_checks("o/r", "abc12344").unwrap();
        assert_eq!(checks.len(), 2);
        assert_eq!(crate::forge::aggregate_checks(&checks), "success");

        // Path injection never reaches tea.
        let runner: TeaRunner =
            Arc::new(move |_args: &[String]| panic!("tea must not be called for invalid repo/sha"));
        let client = GiteaClient::with_runner(runner);
        assert!(client.commit_status_checks("../etc", "abc12344").is_err());
        assert!(client.commit_status_checks("o/r/x", "abc12344").is_err());
        assert!(client
            .commit_status_checks("o/r", "abc12344/statuses")
            .is_err());
    }

    #[test]
    fn commit_status_checks_walks_past_missing_total_count() {
        // A full first page with no total_count field
        // must not silently truncate at 50.
        let page1: Vec<String> = (0..50)
            .map(|i| format!(r#"{{"context":"c{i}","status":"success"}}"#))
            .collect();
        let body1 = format!(r#"{{"statuses":[{}]}}"#, page1.join(","));
        let runner: TeaRunner = Arc::new(move |args: &[String]| {
            let joined = args.join(" ");
            if joined.contains("page=1") {
                Ok(body1.clone())
            } else {
                Ok(r#"{"statuses":[{"context":"last","status":"success"}]}"#.to_string())
            }
        });
        let client = GiteaClient::with_runner(runner);
        let checks = client.commit_status_checks("o/r", "abc12344").unwrap();
        assert_eq!(checks.len(), 51);
        assert_eq!(checks[50].name, "last");
    }

    #[test]
    fn commit_status_checks_refuses_total_past_bound_on_first_page() {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        let runner: TeaRunner = Arc::new(move |_args: &[String]| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(
                r#"{"total_count":501,"statuses":[{"context":"a","status":"success"}]}"#
                    .to_string(),
            )
        });
        let client = GiteaClient::with_runner(runner);
        let err = client.commit_status_checks("o/r", "abc12344").unwrap_err();
        assert!(err.to_string().contains("500-status bound"), "{err}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn commit_status_checks_rejects_oversized_page() {
        // Loop 59 L6: the server must not return more
        // statuses than the requested page size (limit=50);
        // an oversized page is refused instead of being
        // trusted into an unbounded checks vector.
        let statuses: Vec<String> = (0..51)
            .map(|i| format!(r#"{{"context":"c{i}","status":"success"}}"#))
            .collect();
        let body = format!(
            r#"{{"total_count":51,"statuses":[{}]}}"#,
            statuses.join(",")
        );
        let runner: TeaRunner = Arc::new(move |_args: &[String]| Ok(body.clone()));
        let client = GiteaClient::with_runner(runner);
        let err = client.commit_status_checks("o/r", "abc12344").unwrap_err();
        assert!(
            err.to_string().contains("page size"),
            "oversized page refused: {err}"
        );
    }
}
