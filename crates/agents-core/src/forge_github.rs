//! GitHub forge client, read-only slice.
//!
//! The TS `github-service.ts` is 4,647 lines (poll waves, facts, merges,
//! checkouts). This module ports only its read-only surface, one unit at
//! a time per MIGRATION_POLICY.md: per-host auth probe, repository view
//! (including the fork-parent reference repository), pull-request and
//! issue view/list, and PR checks — all through the `gh` CLI, which owns
//! authentication. No writes, merges, or checkouts live here.
//!
//! Trust gate (docs/forge-providers.md): callers must only point this at
//! a known cloud host or a host `gh` is already authenticated to
//! ([`GitHubClient::probe_host`]); credentials are never routed to an
//! unauthenticated host by this module — `gh` itself decides.

use serde::Deserialize;
use serde_json::Value;
use std::process::Command;
use std::sync::Arc;

/// Runs one `gh` invocation, returning stdout. Injectable for tests.
pub type GhRunner = Arc<dyn Fn(&[String]) -> crate::Result<String> + Send + Sync>;

fn default_runner() -> GhRunner {
    Arc::new(|args: &[String]| {
        let output = Command::new("gh").args(args).output().map_err(|e| {
            crate::AgentsError::Io(std::io::Error::new(e.kind(), format!("spawn gh: {e}")))
        })?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(crate::AgentsError::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!(
                    "gh {} failed: {}",
                    args.first().map(String::as_str).unwrap_or(""),
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            )))
        }
    })
}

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

/// Read-only GitHub client over the `gh` CLI.
pub struct GitHubClient {
    runner: GhRunner,
}

impl Default for GitHubClient {
    fn default() -> Self {
        Self::new()
    }
}

impl GitHubClient {
    pub fn new() -> Self {
        GitHubClient {
            runner: default_runner(),
        }
    }

    pub fn with_runner(runner: GhRunner) -> Self {
        GitHubClient { runner }
    }

    fn run_json(&self, args: &[&str]) -> crate::Result<Value> {
        let owned: Vec<String> = args.iter().map(|a| a.to_string()).collect();
        let stdout = (self.runner)(&owned)?;
        serde_json::from_str(&stdout).map_err(crate::AgentsError::from)
    }

    /// True when `gh` is already authenticated to exactly this host.
    /// Never makes an anonymous request to a remote-derived host.
    pub fn probe_host(&self, host: &str) -> bool {
        let args: Vec<String> = vec![
            "auth".into(),
            "status".into(),
            "--hostname".into(),
            host.to_string(),
        ];
        (self.runner)(&args).is_ok()
    }

    pub fn repository(&self, repo: &str) -> crate::Result<GitHubRepository> {
        let value = self.run_json(&[
            "repo",
            "view",
            repo,
            "--json",
            "nameWithOwner,defaultBranchRef,parent,url",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn pull_request(&self, repo: &str, number: u64) -> crate::Result<GitHubPullRequest> {
        let value = self.run_json(&[
            "pr",
            "view",
            &number.to_string(),
            "--repo",
            repo,
            "--json",
            "number,title,state,url,headRefName,baseRefName,mergeable,mergedAt",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn list_pull_requests(
        &self,
        repo: &str,
        state: &str,
        limit: u32,
    ) -> crate::Result<Vec<GitHubPullRequest>> {
        let value = self.run_json(&[
            "pr",
            "list",
            "--repo",
            repo,
            "--state",
            state,
            "--limit",
            &limit.to_string(),
            "--json",
            "number,title,state,url,headRefName,baseRefName,mergeable,mergedAt",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    pub fn issue(&self, repo: &str, number: u64) -> crate::Result<GitHubIssue> {
        let value = self.run_json(&[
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
        let value = self.run_json(&[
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
        let value = self.run_json(&[
            "pr",
            "checks",
            &number.to_string(),
            "--repo",
            repo,
            "--json",
            "name,state,bucket,link",
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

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
                    return Err(crate::AgentsError::Io(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "not logged in",
                    )));
                }
            } else if joined.starts_with("repo view") {
                r#"{"nameWithOwner":"me/fork","defaultBranchRef":{"name":"main"},"parent":{"nameWithOwner":"up/repo","defaultBranchRef":{"name":"main"},"parent":null,"url":"https://github.com/up/repo"},"url":"https://github.com/me/fork"}"#.to_string()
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
            } else {
                return Err(crate::AgentsError::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("unexpected gh args: {joined}"),
                )));
            };
            Ok(out)
        });
        (GitHubClient::with_runner(runner), calls)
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
        let checks = client.pull_request_checks("o/r", 9).unwrap();
        assert_eq!(checks[0].bucket.as_deref(), Some("pass"));
        assert_eq!(checks[1].state, "FAILURE");
        // Every invocation names the repo explicitly (no cwd default).
        assert!(calls.lock().unwrap().iter().all(|args| args
            .iter()
            .any(|a| a == "o/r" || a == "me/fork" || a == "auth")));
    }
}
