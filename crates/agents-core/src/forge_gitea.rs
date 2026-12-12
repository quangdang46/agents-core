//! Gitea-family forge client over the `tea` CLI (read + write slice).
//!
//! Same shape as `forge_github`/`forge_gitlab`: argv-only, injectable
//! runner, `tea` owns authentication and login selection. Covers
//! Gitea, Forgejo, and Codeberg instances configured in `tea`.
//! Writes are permission-gated by callers (daemon RPC layer).

use serde::Deserialize;
use serde_json::Value;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

pub type TeaRunner = Arc<dyn Fn(&[String]) -> crate::Result<String> + Send + Sync>;

/// Runs one `tea` invocation in a working directory (checkout).
pub type TeaCwdRunner = Arc<dyn Fn(&[String], &Path) -> crate::Result<String> + Send + Sync>;

fn default_cwd_runner() -> TeaCwdRunner {
    Arc::new(|args: &[String], cwd: &Path| {
        let output = Command::new("tea")
            .args(args)
            .current_dir(cwd)
            .output()
            .map_err(|e| {
                crate::AgentsError::Io(std::io::Error::new(e.kind(), format!("spawn tea: {e}")))
            })?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(crate::AgentsError::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!(
                    "tea {} failed: {}",
                    args.first().map(String::as_str).unwrap_or(""),
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            )))
        }
    })
}

fn default_runner() -> TeaRunner {
    Arc::new(|args: &[String]| {
        let output = Command::new("tea").args(args).output().map_err(|e| {
            crate::AgentsError::Io(std::io::Error::new(e.kind(), format!("spawn tea: {e}")))
        })?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(crate::AgentsError::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!(
                    "tea {} failed: {}",
                    args.first().map(String::as_str).unwrap_or(""),
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            )))
        }
    })
}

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
}

impl Default for GiteaClient {
    fn default() -> Self {
        Self::new()
    }
}

impl GiteaClient {
    pub fn new() -> Self {
        GiteaClient {
            runner: default_runner(),
            cwd_runner: default_cwd_runner(),
        }
    }

    pub fn with_runner(runner: TeaRunner) -> Self {
        let cwd_runner: TeaCwdRunner = {
            let runner = runner.clone();
            Arc::new(move |args: &[String], _cwd: &Path| runner(args))
        };
        GiteaClient { runner, cwd_runner }
    }

    fn run_json(&self, args: &[String]) -> crate::Result<Value> {
        let stdout = (self.runner)(args)?;
        serde_json::from_str(&stdout).map_err(crate::AgentsError::from)
    }

    fn run_text(&self, args: &[String]) -> crate::Result<String> {
        (self.runner)(args)
    }

    /// True when `tea` has a configured login (any instance).
    pub fn probe(&self) -> bool {
        (self.runner)(&["login".into(), "list".into()]).is_ok()
    }

    pub fn pull_request(&self, repo: &str, index: u64) -> crate::Result<GiteaPullRequest> {
        let value = self.run_json(&[
            "pr".into(),
            index.to_string(),
            "--repo".into(),
            repo.into(),
            "--output".into(),
            "json".into(),
        ])?;
        serde_json::from_value(value).map_err(crate::AgentsError::from)
    }

    /// Change-request facts as the open `forgeSpecific` envelope
    /// (docs/forge-providers.md), mirroring the GitHub/GitLab
    /// facts shape. The facts-family tag is always `gitea`, even
    /// for Forgejo/Codeberg instances. Gitea reports merged PRs
    /// as closed plus a `merged` flag, so the normalized state
    /// prefers `merged`; the raw state is preserved. No checks
    /// fields are emitted: Actions status is not read here, and
    /// an absent field is honest where a fabricated `none`
    /// would read as "no checks ran".
    pub fn pull_request_facts(&self, repo: &str, index: u64) -> crate::Result<Value> {
        let pr = self.pull_request(repo, index)?;
        let state = if pr.merged {
            "merged"
        } else {
            pr.state.as_str()
        };
        Ok(serde_json::json!({
            "forge": "gitea",
            "number": pr.index,
            "title": pr.title,
            "state": state,
            "rawState": pr.state,
            "url": pr.html_url,
            "headRefName": pr.head.name,
            "headRefOid": pr.head.sha,
            "baseRefName": pr.base.name,
            "isDraft": pr.draft,
            "mergeable": pr.mergeable,
            "mergedAt": pr.merged_at,
            "updatedAt": pr.updated_at,
        }))
    }

    pub fn issue(&self, repo: &str, index: u64) -> crate::Result<GiteaIssue> {
        let value = self.run_json(&[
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
        if !matches!(style, "merge" | "squash" | "rebase") {
            return Err(crate::AgentsError::Other(format!(
                "unknown merge style '{style}' (merge|squash|rebase)"
            )));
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
        if !cwd.is_dir() {
            return Err(crate::AgentsError::Other(format!(
                "checkout cwd '{}' is not an existing directory",
                cwd.display()
            )));
        }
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
            if joined.starts_with("pr ") && joined.contains("--output") {
                Ok(r#"{"index":5,"title":"feat","state":"closed","html_url":"u","head":{"ref":"feat","sha":"abc123"},"base":{"ref":"main","sha":"def456"},"merged":true,"merged_at":"2026-12-12T00:00:00Z","updated_at":"2026-12-12T01:00:00Z","draft":false,"mergeable":true}"#.to_string())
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
        assert_eq!(facts["headRefOid"], "abc123");
        assert_eq!(facts["baseRefName"], "main");
        assert_eq!(facts["isDraft"], false);
        assert_eq!(facts["mergeable"], true);
        assert_eq!(facts["mergedAt"], "2026-12-12T00:00:00Z");
        assert!(facts.get("checksStatus").is_none());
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
        assert!(client.checkout_pull_request("o/r", 5, &missing).is_err());
    }
}
