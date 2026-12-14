//! Dogfood the shipped examples in `plugin-examples/` through the
//! real plugin manager: every example starts, answers its tools /
//! hooks / contributions, and its manifest id matches its
//! directory. The stub host stands in for the daemon's
//! `DaemonPluginHost` (agent list, daemon info, notifications);
//! settings go through the real store in a temp core home.

use agents_plugins::{PluginError, PluginHost, PluginManager, PluginStatus, Result};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const EXAMPLES: [&str; 9] = [
    "echo-python",
    "reference-python",
    "webhook-notify",
    "auto-check",
    "git-tools",
    "usage-quota",
    "provider-template",
    "worktree-git",
    "notify-shell",
];

fn examples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugin-examples")
        .canonicalize()
        .unwrap()
}

fn perms(list: &[&str]) -> HashSet<String> {
    list.iter().map(|s| s.to_string()).collect()
}

fn all_caller() -> HashSet<String> {
    perms(&[
        "workspace.read",
        "workspace.write",
        "daemon.read",
        "daemon.manage",
    ])
}

/// Stub daemon host: one agent (cwd/status configurable),
/// daemon info, and captured notifications.
struct StubHost {
    agent: Mutex<Value>,
    notifications: Mutex<Vec<Value>>,
}

impl StubHost {
    fn new() -> Arc<Self> {
        Arc::new(StubHost {
            agent: Mutex::new(json!({
                "id": "agent-1",
                "status": "idle",
                "title": "Fix the thing",
                "cwd": "/tmp",
                "provider": "mock",
                "model": "mock-1",
                "workspaceId": "ws-1",
                "requiresAttention": true,
                "attentionReason": "finished",
                "lastActivityAt": "2026-12-14T00:00:00Z",
                "updatedAt": "2026-12-14T00:00:00Z",
            })),
            notifications: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait::async_trait]
impl PluginHost for StubHost {
    async fn handle(&self, plugin_id: &str, method: &str, params: Value) -> Result<Value> {
        match method {
            "host.daemon.info" => Ok(json!({
                "serverId": "test-server",
                "version": "0.0.0-test",
                "protocolVersion": 1,
            })),
            "host.agent.list" => Ok(json!({
                "agents": [self.agent.lock().unwrap().clone()],
            })),
            "host.notification.send" => {
                self.notifications.lock().unwrap().push(params);
                Ok(json!({
                    "status": "sent",
                    "notificationId": "ntf_test",
                    "delivered": 1,
                }))
            }
            other => Err(PluginError::Rpc {
                plugin: plugin_id.to_string(),
                code: -32601,
                message: format!("unknown host method '{other}'"),
            }),
        }
    }
}

struct Harness {
    manager: PluginManager,
    host: Arc<StubHost>,
    _home: tempfile::TempDir,
}

async fn start(example: &str, settings: Option<Value>) -> Harness {
    let home = tempfile::tempdir().unwrap();
    let host = StubHost::new();
    let manager = PluginManager::new(
        Some(host.clone() as Arc<dyn PluginHost>),
        Some(home.path().to_path_buf()),
    );
    let info = manager
        .start_plugin_with_settings(&examples_dir().join(example), None, settings)
        .await
        .unwrap_or_else(|e| panic!("example {example} failed to start: {e}"));
    assert_eq!(info.id, example);
    assert_eq!(info.status, PluginStatus::Running, "{example}: {info:?}");
    Harness {
        manager,
        host,
        _home: home,
    }
}

#[test]
fn every_example_manifest_matches_its_directory() {
    let dir = examples_dir();
    // The index lists every example; a new directory without a
    // manifest/README/index entry fails here instead of rotting.
    let index = std::fs::read_to_string(dir.join("README.md")).unwrap();
    let mut on_disk: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().is_dir())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    on_disk.sort();
    let mut expected: Vec<String> = EXAMPLES.iter().map(|s| s.to_string()).collect();
    expected.sort();
    assert_eq!(on_disk, expected, "plugin-examples/ directories drifted");
    for example in EXAMPLES {
        let plugin_dir = dir.join(example);
        let manifest: Value = serde_json::from_str(
            &std::fs::read_to_string(plugin_dir.join("agents-plugin.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["id"], example, "{example} manifest id");
        assert!(
            manifest["command"]
                .as_array()
                .is_some_and(|c| !c.is_empty()),
            "{example} manifest command"
        );
        assert!(plugin_dir.join("README.md").is_file(), "{example} README");
        assert!(index.contains(example), "index missing {example}");
    }
}

#[tokio::test]
async fn echo_python_tool_and_hook() {
    let h = start("echo-python", None).await;
    let result = h
        .manager
        .call_tool(
            "echo-python",
            "echo",
            json!({"hello": "world"}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(result, json!({"echo": {"hello": "world"}}));
    let hooks = h
        .manager
        .emit_hook("agent.state", json!({"agentId": "agent-1"}))
        .await;
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0].1.as_ref().unwrap()["ok"], true);
    h.manager.shutdown_all().await;
}

#[tokio::test]
async fn reference_python_host_calls_settings_and_enriched_hook() {
    let h = start("reference-python", Some(json!({"notifyOnAttention": true}))).await;
    let info = h
        .manager
        .call_tool("reference-python", "daemon-info", json!({}), &all_caller())
        .await
        .unwrap();
    assert_eq!(info["serverId"], "test-server");
    let agents = h
        .manager
        .call_tool("reference-python", "list-agents", json!({}), &all_caller())
        .await
        .unwrap();
    assert_eq!(agents["count"], 1);
    assert_eq!(agents["agents"][0]["title"], "Fix the thing");
    let notified = h
        .manager
        .call_tool(
            "reference-python",
            "notify",
            json!({"title": "hi", "body": "there"}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(notified["status"], "sent");
    // settings-set merges over the seed instead of replacing it.
    h.manager
        .call_tool(
            "reference-python",
            "settings-set",
            json!({"values": {"theme": "dark"}}),
            &all_caller(),
        )
        .await
        .unwrap();
    let settings = h
        .manager
        .call_tool("reference-python", "settings-get", json!({}), &all_caller())
        .await
        .unwrap();
    assert_eq!(settings["settings"]["theme"], "dark");
    assert_eq!(settings["settings"]["notifyOnAttention"], true);
    // Hook payload is {agentId, reason}; status/title/cwd are
    // enriched through host.agent.list, and attention notifies.
    let hooks = h
        .manager
        .emit_hook(
            "agent.attention",
            json!({"agentId": "agent-1", "reason": "Finished"}),
        )
        .await;
    let summary = hooks[0].1.as_ref().unwrap();
    assert_eq!(summary["status"], "idle");
    assert_eq!(summary["title"], "Fix the thing");
    assert_eq!(summary["reason"], "Finished");
    {
        let notifications = h.host.notifications.lock().unwrap();
        assert_eq!(notifications.len(), 2, "tool notify + hook notify");
        assert_eq!(notifications[1]["dedupeKey"], "attention:agent-1");
    }
    h.manager.shutdown_all().await;
}

/// One-shot HTTP capture server: accepts `count` requests, replies
/// 200, and sends each raw request over the channel.
fn capture_server(count: usize) -> (String, std::sync::mpsc::Receiver<String>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for _ in 0..count {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            // Read headers, then the Content-Length body.
            let mut body_at = None;
            let mut want = 0usize;
            loop {
                let n = stream.read(&mut chunk).unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
                if body_at.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        body_at = Some(pos + 4);
                        let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                        want = head
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse().unwrap_or(0))
                            })
                            .unwrap_or(0);
                    }
                }
                if let Some(at) = body_at {
                    if buf.len() >= at + want {
                        break;
                    }
                }
            }
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
            let _ = tx.send(String::from_utf8_lossy(&buf).into_owned());
        }
    });
    (format!("http://{addr}/hook"), rx)
}

#[tokio::test]
async fn webhook_notify_test_tool_and_hook_post() {
    let (url, rx) = capture_server(2);
    let h = start(
        "webhook-notify",
        Some(json!({"allowInsecureHttp": true, "includeAgent": true, "webhookUrl": url, "events": ["agent.attention"]})),
    )
    .await;
    let result = h
        .manager
        .call_tool(
            "webhook-notify",
            "send-test",
            json!({"message": "hello"}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(result["delivered"], true);
    assert_eq!(result["status"], 200);
    let hooks = h
        .manager
        .emit_hook(
            "agent.attention",
            json!({"agentId": "agent-1", "reason": "Error"}),
        )
        .await;
    assert_eq!(hooks[0].1.as_ref().unwrap()["delivered"], true);
    // Filtered event is skipped without a POST.
    let hooks = h
        .manager
        .emit_hook("agent.state", json!({"agentId": "agent-1"}))
        .await;
    assert_eq!(hooks[0].1.as_ref().unwrap()["skipped"], true);

    let first = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    assert!(first.contains("\"event\": \"test\""), "{first}");
    let second = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    assert!(
        second.contains("\"event\": \"agent.attention\""),
        "{second}"
    );
    assert!(second.contains("\"reason\": \"Error\""), "{second}");
    // Enriched agent fields ride along.
    assert!(second.contains("Fix the thing"), "{second}");
    h.manager.shutdown_all().await;
}

#[tokio::test]
async fn auto_check_tool_hook_and_dedupe() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().to_string_lossy().into_owned();
    let h = start(
        "auto-check",
        Some(json!({
            "command": ["python3", "-c", "print('check ok')"],
            "allowedRoots": [root],
        })),
    )
    .await;
    // Point the stub agent at the allowed directory, idle.
    h.host.agent.lock().unwrap()["cwd"] = json!(root);
    let result = h
        .manager
        .call_tool(
            "auto-check",
            "run-check",
            json!({"cwd": root}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(result["passed"], true);
    assert_eq!(result["exitCode"], 0);
    assert!(result["outputTail"].as_str().unwrap().contains("check ok"));
    // Outside the allowlist is an explicit error.
    let err = h
        .manager
        .call_tool(
            "auto-check",
            "run-check",
            json!({"cwd": "/etc"}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("allowedRoots"), "{err}");
    // Idle hook runs the check once; the same state again dedupes.
    let hooks = h
        .manager
        .emit_hook("agent.state", json!({"agentId": "agent-1"}))
        .await;
    assert_eq!(hooks[0].1.as_ref().unwrap()["check"]["passed"], true);
    let hooks = h
        .manager
        .emit_hook("agent.state", json!({"agentId": "agent-1"}))
        .await;
    assert_eq!(hooks[0].1.as_ref().unwrap()["skipped"], true);
    h.manager.shutdown_all().await;
}

fn git(cwd: &Path, args: &[&str]) {
    let output = std::process::Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn init_repo() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "--quiet", "-b", "main"]);
    git(dir.path(), &["config", "user.email", "test@example.com"]);
    git(dir.path(), &["config", "user.name", "Test"]);
    std::fs::write(dir.path().join("file.txt"), "hello\n").unwrap();
    git(dir.path(), &["add", "."]);
    git(dir.path(), &["commit", "--quiet", "-m", "initial"]);
    dir
}

#[tokio::test]
async fn git_tools_status_log_branch_diff() {
    let repo = init_repo();
    let cwd = repo.path().to_string_lossy().into_owned();
    let h = start(
        "git-tools",
        Some(json!({"allowedRoots": [repo.path().parent().unwrap().to_string_lossy()]})),
    )
    .await;
    std::fs::write(repo.path().join("file.txt"), "changed\n").unwrap();
    let status = h
        .manager
        .call_tool("git-tools", "status", json!({"cwd": cwd}), &all_caller())
        .await
        .unwrap();
    assert_eq!(status["branch"], "main");
    assert_eq!(status["clean"], false);
    let log = h
        .manager
        .call_tool(
            "git-tools",
            "log",
            json!({"cwd": cwd, "limit": 5}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(log["commits"].as_array().unwrap().len(), 1);
    assert!(log["commits"][0].as_str().unwrap().contains("initial"));
    let branch = h
        .manager
        .call_tool("git-tools", "branch", json!({"cwd": cwd}), &all_caller())
        .await
        .unwrap();
    assert_eq!(branch["branch"], "main");
    assert!(!branch["head"].as_str().unwrap().is_empty());
    let diff = h
        .manager
        .call_tool(
            "git-tools",
            "diff-stat",
            json!({"cwd": cwd, "ref": "HEAD"}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(diff["clean"], false);
    assert!(diff["stat"].as_str().unwrap().contains("file.txt"));
    // A flag-shaped ref is rejected, never passed to git.
    let err = h
        .manager
        .call_tool(
            "git-tools",
            "log",
            json!({"cwd": cwd, "ref": "--all"}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("invalid ref"), "{err}");
    h.manager.shutdown_all().await;
}

#[tokio::test]
async fn usage_quota_report_and_record_persists() {
    let h = start(
        "usage-quota",
        Some(json!({"label": "Team quota", "used": 250, "limit": 1000, "unit": "requests"})),
    )
    .await;
    let report = h
        .manager
        .check_usage("usage-quota", "quota", &all_caller())
        .await
        .unwrap();
    assert_eq!(report["usedPercent"], 25.0);
    assert_eq!(report["remaining"], 750);
    assert_eq!(report["pluginId"], "usage-quota");
    assert_eq!(report["sourceId"], "quota");
    let after = h
        .manager
        .call_tool(
            "usage-quota",
            "record-usage",
            json!({"amount": 250}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(after["used"], 500);
    // Persisted: a fresh check (settings re-read) sees it.
    let report = h
        .manager
        .check_usage("usage-quota", "quota", &all_caller())
        .await
        .unwrap();
    assert_eq!(report["used"], 500);
    let reset = h
        .manager
        .call_tool("usage-quota", "reset-usage", json!({}), &all_caller())
        .await
        .unwrap();
    assert_eq!(reset["used"], 0);
    h.manager.shutdown_all().await;
}

#[tokio::test]
async fn provider_template_status_catalog_session() {
    let h = start(
        "provider-template",
        Some(json!({
            "label": "Acme",
            "models": [{"id": "acme-1", "label": "Acme 1"}],
            "replyPrefix": "acme reply: ",
        })),
    )
    .await;
    let status = h
        .manager
        .provider_status("provider-template", "template", &all_caller())
        .await
        .unwrap();
    assert_eq!(status["status"], "ready");
    assert_eq!(status["label"], "Acme");
    assert_eq!(status["providerId"], "template");
    let catalog = h
        .manager
        .provider_catalog("provider-template", "template", &all_caller())
        .await
        .unwrap();
    assert_eq!(catalog["models"][0]["id"], "acme-1");
    let session = h
        .manager
        .provider_session_run(
            "provider-template",
            "template",
            json!({"prompt": "hello", "model": "acme-1"}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(session["status"], "completed");
    assert_eq!(session["text"], "acme reply: hello");
    assert!(session["sessionId"].as_str().is_some_and(|s| !s.is_empty()));
    // Unknown model is an explicit error.
    let err = h
        .manager
        .provider_session_run(
            "provider-template",
            "template",
            json!({"prompt": "hello", "model": "nope"}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unknown model"), "{err}");
    h.manager.shutdown_all().await;
}

#[tokio::test]
async fn worktree_git_create_remove_restore_cycle() {
    let repo = init_repo();
    let root = tempfile::tempdir().unwrap();
    let cwd = repo.path().to_string_lossy().into_owned();
    let h = start(
        "worktree-git",
        Some(json!({"root": root.path().to_string_lossy()})),
    )
    .await;
    let created = h
        .manager
        .worktree_create(
            "worktree-git",
            json!({"cwd": cwd, "action": "branch-off", "worktreeSlug": "feat/login"}),
            &all_caller(),
        )
        .await
        .unwrap();
    let path = created["worktreeRoot"].as_str().unwrap().to_string();
    assert!(path.ends_with("feat-login"), "{path}");
    assert_eq!(created["branch"], "feat/login");
    assert!(Path::new(&path).join("file.txt").is_file());
    // Creating again over the same path is an explicit error.
    let err = h
        .manager
        .worktree_create(
            "worktree-git",
            json!({"cwd": cwd, "action": "checkout", "refName": "feat/login"}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("already exists"), "{err}");
    // Remove outside the managed root is refused.
    let err = h
        .manager
        .worktree_remove(
            "worktree-git",
            json!({"cwd": cwd, "worktreeRoot": cwd}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("settings.root"), "{err}");

    let removed = h
        .manager
        .worktree_remove(
            "worktree-git",
            json!({"cwd": cwd, "worktreeRoot": path}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(removed["removed"], true);
    assert!(!Path::new(&path).exists());

    let restored = h
        .manager
        .worktree_restore(
            "worktree-git",
            json!({"cwd": cwd, "worktreeRoot": path, "refName": "feat/login"}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(restored["existed"], false);
    assert!(Path::new(&path).join("file.txt").is_file());
    h.manager
        .worktree_remove(
            "worktree-git",
            json!({"cwd": cwd, "worktreeRoot": path}),
            &all_caller(),
        )
        .await
        .unwrap();
    h.manager.shutdown_all().await;
}

#[tokio::test]
async fn notify_shell_tool_and_attention_hook() {
    let h = start("notify-shell", None).await;
    let result = h
        .manager
        .call_tool(
            "notify-shell",
            "notify",
            json!({"title": "hello", "body": "from shell"}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(result["sent"], true);
    let hooks = h
        .manager
        .emit_hook(
            "agent.attention",
            json!({"agentId": "agent-1", "reason": "Finished"}),
        )
        .await;
    assert_eq!(hooks[0].1.as_ref().unwrap()["notification"]["sent"], true);
    // Empty reason (acknowledged) is skipped, no notification.
    let hooks = h
        .manager
        .emit_hook(
            "agent.attention",
            json!({"agentId": "agent-1", "reason": ""}),
        )
        .await;
    assert_eq!(hooks[0].1.as_ref().unwrap()["skipped"], true);
    {
        let notifications = h.host.notifications.lock().unwrap();
        assert_eq!(notifications.len(), 2);
        assert_eq!(notifications[0]["title"], "hello");
        assert_eq!(notifications[1]["dedupeKey"], "notify-shell:agent-1");
    }
    h.manager.shutdown_all().await;
}
