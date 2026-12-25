//! GitLab forge client over the `glab` CLI (read + write slice).
//!
//! Same shape as `forge_github`: argv-only invocations, injectable
//! runner for tests, `glab` owns authentication. Callers must only
//! point this at a host `glab` is already authenticated to
//! ([`GitLabClient::probe_host`]). Writes are permission-gated by
//! callers (daemon RPC layer).

use serde::Deserialize;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

/// Runs one `glab` invocation, returning stdout. Injectable for tests.
pub type GlabRunner = crate::forge::ForgeCliRunner;

/// Runs one `glab` invocation in a working directory (checkout).
pub type GlabCwdRunner = crate::forge::ForgeCliCwdRunner;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitLabMergeRequest {
    pub iid: u64,
    pub title: String,
    pub state: String,
    pub web_url: String,
    pub source_branch: String,
    pub target_branch: String,
    #[serde(default)]
    pub draft: bool,
    #[serde(default)]
    pub sha: Option<String>,
    #[serde(default)]
    pub detailed_merge_status: Option<String>,
    #[serde(default)]
    pub head_pipeline: Option<GitLabPipeline>,
    #[serde(default)]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub merged_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitLabPipeline {
    pub status: String,
    #[serde(default)]
    pub web_url: Option<String>,
}

/// Normalize a GitLab pipeline status to the forge-neutral check
/// shape (docs/forge-providers.md): stable status, trait
/// refinements, raw status preserved by the caller. A `manual`
/// pipeline aggregates as pending with the `manual` trait; it is
/// not a failure and not a pass.
pub fn normalize_pipeline_status(raw: &str) -> (&'static str, Vec<String>) {
    use crate::forge::CHECK_TRAIT_MANUAL;
    match raw.to_ascii_lowercase().as_str() {
        "success" => ("success", Vec::new()),
        "failed" => ("failure", Vec::new()),
        "manual" => ("pending", vec![CHECK_TRAIT_MANUAL.to_string()]),
        "canceled" | "cancelled" => ("cancelled", Vec::new()),
        "skipped" => ("skipped", Vec::new()),
        _ => ("pending", Vec::new()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitLabIssue {
    pub iid: u64,
    pub title: String,
    pub state: String,
    pub web_url: String,
}

pub struct GitLabClient {
    runner: GlabRunner,
    cwd_runner: GlabCwdRunner,
    /// See `GitHubClient::default_runners`.
    default_runners: bool,
    /// Shared parse-expansion budget charged in
    /// `run_json` (loop 59 M4).
    parse_budget: std::sync::Arc<crate::parse_budget::ParseBudget>,
}

impl Default for GitLabClient {
    fn default() -> Self {
        Self::new()
    }
}

impl GitLabClient {
    pub fn new() -> Self {
        GitLabClient {
            runner: crate::forge::default_cli_runner("glab", &[]),
            cwd_runner: crate::forge::default_cli_cwd_runner("glab", &[]),
            default_runners: true,
            parse_budget: crate::parse_budget::shared_parse_budget(),
        }
    }

    /// Same client, with every `glab` invocation cancellable
    /// via `cancel` (secret-stripped as before: glab keeps auth
    /// in its own config). Cancelling kills the local `glab`
    /// process group only; a request already sent to GitLab
    /// may still land.
    pub fn with_cancellation(mut self, cancel: crate::subprocess::CancelToken) -> Self {
        if self.default_runners {
            self.runner = crate::forge::default_cli_runner_with_cancel("glab", &[], cancel.clone());
            self.cwd_runner = crate::forge::default_cli_cwd_runner_with_cancel("glab", &[], cancel);
        } else {
            self.runner = crate::forge::cancellable_runner(self.runner, cancel.clone());
            self.cwd_runner = crate::forge::cancellable_cwd_runner(self.cwd_runner, cancel);
        }
        self
    }

    pub fn with_runner(runner: GlabRunner) -> Self {
        let cwd_runner: GlabCwdRunner = {
            let runner = runner.clone();
            Arc::new(move |args: &[String], _cwd: &Path| runner(args))
        };
        GitLabClient {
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

    /// True when `glab` is authenticated to exactly this host.
    pub fn probe_host(&self, host: &str) -> bool {
        let args = vec![
            "auth".into(),
            "status".into(),
            "--hostname".into(),
            host.to_string(),
        ];
        (self.runner)(&args).is_ok()
    }

    /// Repository that owns issue/MR numbers for `repo` on `host`:
    /// `forked_from_project` when `repo` is a fork, else `repo`
    /// itself (docs/forge-providers.md `forgeWeb`). Names the
    /// origin project explicitly and pins `--hostname`, so the
    /// read never depends on glab's default instance; any CLI
    /// failure rejects (the caller retries after 60s).
    pub fn reference_repository(&self, host: &str, repo: &str) -> crate::Result<String> {
        crate::forge::validate_forge_repo("gitlab", repo).map_err(crate::AgentsError::Other)?;
        let encoded: String = repo
            .bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    (b as char).to_string()
                }
                _ => format!("%{b:02X}"),
            })
            .collect();
        let (value, _parse_guard) = self.run_json(&[
            "api".into(),
            "--hostname".into(),
            host.into(),
            format!("projects/{encoded}"),
        ])?;
        let reference = value
            .get("forked_from_project")
            .and_then(|parent| parent.get("path_with_namespace"))
            .and_then(Value::as_str)
            .or_else(|| value.get("path_with_namespace").and_then(Value::as_str))
            .ok_or_else(|| {
                crate::AgentsError::Other(format!(
                    "glab api projects/{encoded} carried no path_with_namespace"
                ))
            })?;
        Ok(reference.to_string())
    }

    pub fn merge_request(&self, repo: &str, iid: u64) -> crate::Result<GitLabMergeRequest> {
        let (value, _parse_guard) = self.run_json(&[
            "mr".into(),
            "view".into(),
            iid.to_string(),
            "--repo".into(),
            repo.into(),
            "--output".into(),
            "json".into(),
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    /// Change-request facts as the open `forgeSpecific` envelope
    /// (docs/forge-providers.md), mirroring the GitHub facts shape:
    /// forge tag, normalized state (`opened` -> `open`), head sha,
    /// draft/merge status, and the head pipeline normalized to a
    /// stable check status with traits. No pipeline is
    /// `pipelineStatus: "none"`, never a fabricated pass.
    pub fn merge_request_facts(&self, repo: &str, iid: u64) -> crate::Result<Value> {
        let mr = self.merge_request(repo, iid)?;
        let state = match mr.state.as_str() {
            "opened" => "open",
            other => other,
        };
        let (pipeline_status, pipeline_traits, pipeline_raw) = match &mr.head_pipeline {
            Some(pipeline) => {
                let (status, traits) = normalize_pipeline_status(&pipeline.status);
                (status, traits, Some(pipeline.status.clone()))
            }
            None => ("none", Vec::new(), None),
        };
        Ok(serde_json::json!({
            "forge": "gitlab",
            "number": mr.iid,
            "title": crate::forge::cap_field(&mr.title, 1024),
            "state": crate::forge::cap_field(state, 64),
            "rawState": crate::forge::cap_field(&mr.state, 64),
            "url": crate::forge::cap_field(&mr.web_url, 2048),
            "headRefName": crate::forge::cap_field(&mr.source_branch, 256),
            "headRefOid": crate::forge::cap_opt(&mr.sha, 128),
            "baseRefName": crate::forge::cap_field(&mr.target_branch, 256),
            "isDraft": mr.draft,
            "mergeable": crate::forge::cap_opt(&mr.detailed_merge_status, 64),
            "mergedAt": crate::forge::cap_opt(&mr.merged_at, 64),
            "updatedAt": crate::forge::cap_opt(&mr.updated_at, 64),
            "pipelineStatus": pipeline_status,
            "pipelineTraits": pipeline_traits,
            "pipelineRawStatus": pipeline_raw.as_deref().map(|v| crate::forge::cap_field(v, 64)),
            "pipelineUrl": mr.head_pipeline.as_ref().and_then(|p| p.web_url.as_deref()).map(|v| crate::forge::cap_field(v, 2048)),
        }))
    }

    pub fn list_merge_requests(
        &self,
        repo: &str,
        state: &str,
        limit: u32,
    ) -> crate::Result<Vec<GitLabMergeRequest>> {
        let mut args = vec![
            "mr".into(),
            "list".into(),
            "--repo".into(),
            repo.into(),
            "--per-page".into(),
            limit.to_string(),
            "--output".into(),
            "json".into(),
        ];
        crate::forge::validate_forge_enum_field("state", state)
            .map_err(crate::AgentsError::Other)?;
        match state {
            "open" | "opened" => {}
            "merged" => args.push("--merged".into()),
            "closed" => args.push("--closed".into()),
            "all" => args.push("--all".into()),
            _ => {
                return Err(crate::AgentsError::Other(
                    "invalid merge request state (open|merged|closed|all)".to_string(),
                ))
            }
        }
        let (value, _parse_guard) = self.run_json(&args)?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn issue(&self, repo: &str, iid: u64) -> crate::Result<GitLabIssue> {
        let (value, _parse_guard) = self.run_json(&[
            "issue".into(),
            "view".into(),
            iid.to_string(),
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

    pub fn close_issue(&self, repo: &str, iid: u64) -> crate::Result<()> {
        self.run_text(&[
            "issue".into(),
            "close".into(),
            iid.to_string(),
            "--repo".into(),
            repo.into(),
        ])?;
        Ok(())
    }

    pub fn merge_merge_request(
        &self,
        repo: &str,
        iid: u64,
        squash: bool,
        delete_branch: bool,
    ) -> crate::Result<()> {
        let mut args = vec![
            "mr".into(),
            "merge".into(),
            iid.to_string(),
            "--repo".into(),
            repo.into(),
            "--yes".into(),
        ];
        if squash {
            args.push("--squash".into());
        }
        if delete_branch {
            args.push("--remove-source-branch".into());
        }
        self.run_text(&args)?;
        Ok(())
    }

    /// Argv for checking out a merge request in a working directory.
    pub fn checkout_merge_request_args(repo: &str, iid: u64) -> Vec<String> {
        vec![
            "mr".into(),
            "checkout".into(),
            iid.to_string(),
            "--repo".into(),
            repo.into(),
        ]
    }

    /// Check out a merge-request branch in an existing working
    /// directory. Mutates that checkout; callers permission-gate it
    /// (daemon RPC layer requires `daemon.manage`). A missing or
    /// non-directory `cwd` is an explicit error, never a fallback
    /// to the daemon's own directory.
    pub fn checkout_merge_request(&self, repo: &str, iid: u64, cwd: &Path) -> crate::Result<()> {
        crate::forge::validate_forge_checkout_cwd_path(cwd)?;
        let args = Self::checkout_merge_request_args(repo, iid);
        (self.cwd_runner)(&args, cwd)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn mock_client() -> (GitLabClient, Arc<Mutex<Vec<Vec<String>>>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let runner: GlabRunner = Arc::new(move |args: &[String]| {
            recorded.lock().unwrap().push(args.to_vec());
            let joined = args.join(" ");
            let out = if joined.starts_with("auth status") {
                if joined.contains("gitlab.com") {
                    "Logged in".to_string()
                } else {
                    return Err(crate::AgentsError::Other("not logged in".into()));
                }
            } else if joined.starts_with("mr view") {
                r#"{"iid":7,"title":"feat","state":"merged","web_url":"u","source_branch":"feat","target_branch":"main","draft":false,"sha":"abc123","detailed_merge_status":"mergeable","head_pipeline":{"status":"manual","web_url":"pu"},"updated_at":"2026-12-12T00:00:00Z","merged_at":null}"#.to_string()
            } else if joined.starts_with("mr list") {
                r#"[{"iid":7,"title":"feat","state":"opened","web_url":"u","source_branch":"feat","target_branch":"main"}]"#.to_string()
            } else if joined.starts_with("issue view") {
                r#"{"iid":3,"title":"bug","state":"opened","web_url":"u"}"#.to_string()
            } else if joined.starts_with("issue create") {
                "https://gitlab.com/o/r/-/issues/4\n".to_string()
            } else if joined.starts_with("issue close")
                || joined.starts_with("mr merge")
                || joined.starts_with("mr checkout")
            {
                "".to_string()
            } else {
                return Err(crate::AgentsError::Other(format!(
                    "unexpected glab args: {joined}"
                )));
            };
            Ok(out)
        });
        (GitLabClient::with_runner(runner), calls)
    }

    #[test]
    fn gitlab_read_write_argv() {
        let (client, calls) = mock_client();
        assert!(client.probe_host("gitlab.com"));
        assert!(!client.probe_host("evil.example.com"));
        assert_eq!(client.merge_request("o/r", 7).unwrap().state, "merged");
        assert_eq!(
            client.list_merge_requests("o/r", "all", 5).unwrap().len(),
            1
        );
        assert_eq!(client.issue("o/r", 3).unwrap().title, "bug");
        assert_eq!(
            client.create_issue("o/r", "t; rm -rf /", "b").unwrap(),
            "https://gitlab.com/o/r/-/issues/4"
        );
        client.close_issue("o/r", 3).unwrap();
        client.merge_merge_request("o/r", 7, true, true).unwrap();
        let calls = calls.lock().unwrap();
        assert!(calls.iter().flatten().any(|a| a == "t; rm -rf /"));
        assert!(calls
            .iter()
            .any(|args| args.contains(&"--remove-source-branch".to_string())));
    }

    #[test]
    fn merge_request_facts_envelope_and_pipeline_normalization() {
        let (client, _) = mock_client();
        let facts = client.merge_request_facts("o/r", 7).unwrap();
        assert_eq!(facts["forge"], "gitlab");
        assert_eq!(facts["state"], "merged");
        assert_eq!(facts["headRefOid"], "abc123");
        // Manual pipeline: pending + manual trait, not pass/fail.
        assert_eq!(facts["pipelineStatus"], "pending");
        assert_eq!(facts["pipelineTraits"][0], "manual");
        assert_eq!(facts["pipelineRawStatus"], "manual");
        assert_eq!(normalize_pipeline_status("success").0, "success");
        assert_eq!(normalize_pipeline_status("failed").0, "failure");
    }

    #[test]
    fn checkout_execution_validates_cwd_and_runs_argv() {
        let (client, calls) = mock_client();
        let dir = std::env::temp_dir();
        client.checkout_merge_request("o/r", 7, &dir).unwrap();
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(
                recorded.last().unwrap(),
                &vec!["mr", "checkout", "7", "--repo", "o/r"]
            );
        }
        let missing = dir.join("agents-core-no-such-checkout-dir");
        let err = client
            .checkout_merge_request("o/r", 7, &missing)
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
            let err = client.checkout_merge_request("o/r", 7, &bad).unwrap_err();
            assert_eq!(err.wire_code(), "invalid_request", "{err:?}");
            assert!(err.to_string().len() < 160, "error unbounded: {err}");
        }
        assert_eq!(calls.lock().unwrap().len(), before, "runner not called");
    }
}
