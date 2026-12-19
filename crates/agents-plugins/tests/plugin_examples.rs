//! Dogfood the shipped examples in `plugin-examples/` through the
//! real plugin manager: every example starts, answers its tools /
//! hooks / contributions, and its manifest id matches its
//! directory. The stub host stands in for the daemon's
//! `DaemonPluginHost` (agent list, daemon info, notifications);
//! settings go through the real store in a temp core home.

use agents_plugins::{
    PluginError, PluginGenerationValidity, PluginHost, PluginManager, PluginStatus, Result,
};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const EXAMPLES: [&str; 10] = [
    "echo-python",
    "reference-python",
    "webhook-notify",
    "auto-check",
    "git-tools",
    "usage-quota",
    "provider-template",
    "worktree-git",
    "notify-shell",
    "tunnel-ssh",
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
    async fn handle(
        &self,
        plugin_id: &str,
        method: &str,
        params: Value,
        _validity: PluginGenerationValidity,
    ) -> Result<Value> {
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

#[test]
fn readme_names_every_known_setting() {
    // Settings tables must not drift from KNOWN_SETTINGS in
    // plugin.py (webhook-notify shipped without its
    // allowInsecureHttp row).
    let dir = examples_dir();
    for example in EXAMPLES {
        let plugin_dir = dir.join(example);
        let Ok(source) = std::fs::read_to_string(plugin_dir.join("plugin.py")) else {
            continue; // shell example: no KNOWN_SETTINGS
        };
        let Some(start) = source.find("KNOWN_SETTINGS = frozenset({") else {
            continue;
        };
        let rest = &source[start..];
        let end = rest.find("})").unwrap();
        let readme = std::fs::read_to_string(plugin_dir.join("README.md")).unwrap();
        for token in rest[..end].split('"') {
            if !token.is_empty()
                && token
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                && token != "KNOWN_SETTINGS"
                && token != "frozenset"
            {
                assert!(
                    readme.contains(&format!("`{token}`")),
                    "{example} README must name setting `{token}`"
                );
            }
        }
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

/// Echo survives malformed frames and notifications: non-JSON,
/// non-object, and wrong-typed params are skipped/errored, a
/// request without an `id` is handled but never answered, and
/// a later well-formed request still gets its reply.
#[test]
fn echo_python_survives_malformed_and_notifications() {
    let mut child = std::process::Command::new("python3")
        .arg(examples_dir().join("echo-python/plugin.py"))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let input = concat!(
        "not json\n",
        "[1, 2]\n",
        "\"a string\"\n",
        "42\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"initialize\", \"params\": {}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"plugin.tool.call\", ",
        "\"params\": {\"name\": \"echo\", \"arguments\": {\"a\": 1}}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"plugin.hook.invoke\", ",
        "\"params\": {\"name\": \"agent.state\", \"payload\": {}}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"bogus\"}\n",
        "{\"jsonrpc\": \"2.0\", \"id\": 1, \"method\": \"initialize\", \"params\": {}}\n",
        "{\"jsonrpc\": \"2.0\", \"id\": 2, \"method\": \"plugin.tool.call\", ",
        "\"params\": \"oops\"}\n",
        "{\"jsonrpc\": \"2.0\", \"id\": 3, \"method\": \"plugin.tool.call\", ",
        "\"params\": {\"name\": \"echo\", \"arguments\": {\"hi\": true}}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"shutdown\"}\n",
    );
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "echo exited {:?}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let replies: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    // Only the three id-carrying requests are answered.
    let ids: Vec<Value> = replies.iter().map(|r| r["id"].clone()).collect();
    assert_eq!(ids, vec![json!(1), json!(2), json!(3)], "{replies:?}");
    assert_eq!(replies[1]["error"]["code"], -32602);
    assert_eq!(replies[2]["result"], json!({"echo": {"hi": true}}));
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
    // Untracked-only tree against a ref: `git diff HEAD` lists
    // nothing, but the new file must still read clean: false.
    std::fs::write(repo.path().join("untracked.txt"), "new\n").unwrap();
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
    assert_eq!(diff["clean"], false, "{diff}");
    assert!(
        diff["stat"].as_str().unwrap().contains("untracked.txt"),
        "{diff}"
    );
    std::fs::remove_file(repo.path().join("untracked.txt")).unwrap();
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
async fn tunnel_ssh_local_forward_open_status_close() {
    // Real TCP echo target the forward must reach.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let target_port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            std::thread::spawn(move || {
                let mut buf = [0u8; 1024];
                loop {
                    match stream.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            if stream.write_all(&buf[..n]).is_err() {
                                break;
                            }
                        }
                    }
                }
            });
        }
    });

    let h = start("tunnel-ssh", None).await;
    let status = h
        .manager
        .tunnel_status("tunnel-ssh", "ssh", &all_caller())
        .await
        .unwrap();
    assert_eq!(status["status"], "ready");
    assert_eq!(status["mode"], "local");
    assert_eq!(status["exposures"], json!([]));
    assert_eq!(status["pluginId"], "tunnel-ssh");
    assert_eq!(status["providerId"], "ssh");

    let opened = h
        .manager
        .tunnel_open(
            "tunnel-ssh",
            "ssh",
            json!({"id": "echo", "host": "127.0.0.1", "port": target_port,
                   "label": "Echo", "slug": "echo"}),
            &all_caller(),
        )
        .await
        .unwrap();
    assert_eq!(opened["status"], "ready");
    assert_eq!(opened["mode"], "local");
    assert_eq!(opened["target"]["label"], "Echo");
    assert_eq!(opened["target"]["slug"], "echo");
    let listen_port = opened["listenPort"].as_u64().unwrap() as u16;
    assert!(listen_port > 0);
    assert_eq!(opened["url"], format!("http://127.0.0.1:{listen_port}"));
    let exposure = opened["exposureId"].as_str().unwrap().to_string();

    // Bytes really flow through the forward to the echo target.
    let mut conn = std::net::TcpStream::connect(("127.0.0.1", listen_port)).unwrap();
    conn.set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    conn.write_all(b"ping-through-tunnel").unwrap();
    let mut buf = [0u8; 19];
    conn.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"ping-through-tunnel");
    drop(conn);

    let status = h
        .manager
        .tunnel_status("tunnel-ssh", "ssh", &all_caller())
        .await
        .unwrap();
    assert_eq!(status["exposures"].as_array().unwrap().len(), 1);
    assert_eq!(status["exposures"][0]["exposureId"], exposure);

    // Non-allowlisted target host and a bad slug are refused by
    // the plugin, not forwarded.
    let err = h
        .manager
        .tunnel_open(
            "tunnel-ssh",
            "ssh",
            json!({"id": "lan", "host": "192.168.1.10", "port": 80}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("allowedTargetHosts"), "{err}");
    let err = h
        .manager
        .tunnel_open(
            "tunnel-ssh",
            "ssh",
            json!({"id": "echo2", "host": "127.0.0.1", "port": target_port,
                   "slug": "Not A Slug"}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("slug"), "{err}");

    let closed = h
        .manager
        .tunnel_close("tunnel-ssh", "ssh", &exposure, &all_caller())
        .await
        .unwrap();
    assert_eq!(closed["status"], "closed");
    assert_eq!(closed["exposureId"], exposure);
    let status = h
        .manager
        .tunnel_status("tunnel-ssh", "ssh", &all_caller())
        .await
        .unwrap();
    assert_eq!(status["exposures"], json!([]));
    // The forwarded port is gone after close.
    assert!(
        std::net::TcpStream::connect(("127.0.0.1", listen_port)).is_err(),
        "forward still accepting after close"
    );
    h.manager.shutdown_all().await;

    // ssh mode without sshHost: status says unconfigured and
    // open fails clearly, spawning nothing.
    let h = start("tunnel-ssh", Some(json!({"mode": "ssh"}))).await;
    let status = h
        .manager
        .tunnel_status("tunnel-ssh", "ssh", &all_caller())
        .await
        .unwrap();
    assert_eq!(status["status"], "unconfigured");
    assert_eq!(status["mode"], "ssh");
    let err = h
        .manager
        .tunnel_open(
            "tunnel-ssh",
            "ssh",
            json!({"id": "echo", "host": "127.0.0.1", "port": target_port}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("sshHost"), "{err}");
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
    // Unknown mode / wrong-typed cwd are -32602 too, never
    // echoed back as if they applied.
    for request in [
        json!({"prompt": "hello", "model": "acme-1", "mode": "nope"}),
        json!({"prompt": "hello", "model": "acme-1", "cwd": 42}),
    ] {
        let err = h
            .manager
            .provider_session_run("provider-template", "template", request, &all_caller())
            .await
            .unwrap_err();
        assert!(
            matches!(err, agents_plugins::PluginError::Rpc { code: -32602, .. }),
            "{err:?}"
        );
    }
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
    // Spoofing: caller-controlled arguments carry method/id/
    // name/title lookalikes, nested and at the top level of
    // arguments. The unknown keys are now rejected host-side
    // (additionalProperties: false) before the plugin sees
    // them; none may dispatch, steal the response id, or
    // replace the real title/body -- and the plugin must still
    // be alive afterwards (the nested shutdown did not fire,
    // proven by the calls below).
    let err = h
        .manager
        .call_tool(
            "notify-shell",
            "notify",
            json!({
                "title": "real title",
                "body": "real body",
                "method": "shutdown",
                "id": 999999,
                "name": "evil",
                "arguments": {"title": "spoofed title"},
                "nested": {
                    "method": "shutdown",
                    "id": 1,
                    "name": "evil",
                    "title": "spoofed title",
                    "body": "spoofed body",
                    "status": "sent",
                },
            }),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unknown argument"), "{err}");
    // A non-string title is rejected by the host type check,
    // however title-shaped its nested contents are.
    let err = h
        .manager
        .call_tool(
            "notify-shell",
            "notify",
            json!({"title": {"title": "spoofed title"}, "body": "x"}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("argument 'title'") && err.to_string().contains("must be string"),
        "{err}"
    );
    // Enriched attention payload: status/title ride along and
    // are used, while nested agentId/reason/title lookalikes
    // are ignored.
    let hooks = h
        .manager
        .emit_hook(
            "agent.attention",
            json!({
                "agentId": "agent-1",
                "reason": "Error",
                "status": "error",
                "title": "Fix the thing",
                "cwd": "/tmp",
                "workspaceId": "ws-1",
                "provider": "mock",
                "archived": false,
                "nested": {
                    "agentId": "evil",
                    "reason": "",
                    "method": "shutdown",
                    "id": 7,
                    "title": "spoofed title",
                    "status": "idle",
                },
            }),
        )
        .await;
    let hook = hooks[0].1.as_ref().unwrap();
    assert_eq!(hook["agentId"], "agent-1");
    assert_eq!(hook["notification"]["sent"], true);
    // An unlisted reason never notifies, even with a nested
    // real-looking one.
    let hooks = h
        .manager
        .emit_hook(
            "agent.attention",
            json!({
                "agentId": "agent-1",
                "reason": "Bogus",
                "nested": {"reason": "Finished"},
            }),
        )
        .await;
    assert_eq!(hooks[0].1.as_ref().unwrap()["skipped"], true);
    {
        let notifications = h.host.notifications.lock().unwrap();
        assert_eq!(notifications.len(), 3);
        assert_eq!(notifications[0]["title"], "hello");
        assert_eq!(notifications[1]["dedupeKey"], "notify-shell:agent-1");
        assert_eq!(notifications[2]["dedupeKey"], "notify-shell:agent-1");
        let body = notifications[2]["body"].as_str().unwrap();
        assert!(body.contains("reason Error"), "{body}");
        assert!(body.contains("status error"), "{body}");
        assert!(body.contains("title Fix the thing"), "{body}");
        assert!(!body.contains("evil"), "{body}");
        assert!(!body.contains("spoofed"), "{body}");
    }
    h.manager.shutdown_all().await;
}

/// Direct-process spoofing: the manager always emits a
/// well-formed envelope and reply, so anchored dispatch/id and
/// anchored reply handling are exercised by speaking raw lines
/// to `sh plugin.sh` -- non-anchored envelopes, a wrong-id
/// reply, an interleaved request carrying a fake sent status,
/// and nested status/message lookalikes inside a real reply.
#[test]
fn notify_shell_anchored_dispatch_and_reply_spoofing() {
    fn send(stdin: &mut std::process::ChildStdin, line: &str) {
        stdin.write_all(line.as_bytes()).unwrap();
        stdin.write_all(b"\n").unwrap();
        stdin.flush().unwrap();
    }
    fn recv(rx: &std::sync::mpsc::Receiver<String>) -> Value {
        let line = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("plugin produced no line");
        serde_json::from_str(&line).unwrap_or_else(|e| panic!("bad plugin line {line:?}: {e}"))
    }

    let dir = examples_dir().join("notify-shell");
    let mut child = std::process::Command::new("sh")
        .arg("plugin.sh")
        .current_dir(&dir)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead;
        for line in std::io::BufReader::new(stdout).lines() {
            match line {
                Ok(line) => {
                    if tx.send(line).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });

    // Non-anchored envelopes are ignored entirely: leading
    // whitespace, params before method, a string id. The first
    // line back must be the anchored request's error.
    send(
        &mut stdin,
        r#" {"jsonrpc":"2.0","id":1,"method":"shutdown","params":{}}"#,
    );
    send(
        &mut stdin,
        r#"{"params":{"method":"shutdown","id":2},"jsonrpc":"2.0","id":3,"method":"plugin.nope"}"#,
    );
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":"4","method":"plugin.nope","params":{}}"#,
    );
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":5,"method":"plugin.nope","params":{"method":"shutdown","id":1}}"#,
    );
    let unknown = recv(&rx);
    assert_eq!(unknown["id"], 5, "{unknown}");
    assert_eq!(unknown["error"]["code"], -32601);

    // Tool title carrying envelope-shaped text is data: the
    // host call goes out with the sanitized real title.
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":6,"method":"plugin.tool.call","params":{"name":"notify","arguments":{"title":"real {\"method\":\"shutdown\",\"id\":5}","body":"real body"}}}"#,
    );
    let host_call = recv(&rx);
    assert_eq!(host_call["id"], 900001, "{host_call}");
    assert_eq!(host_call["method"], "host.notification.send");
    assert_eq!(
        host_call["params"]["title"], "real method:shutdownid:5",
        "{host_call}"
    );
    assert_eq!(host_call["params"]["body"], "real body");
    // A reply for some other id is not our reply, sent or not.
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":900002,"result":{"status":"sent"}}"#,
    );
    let result = recv(&rx);
    assert_eq!(result["id"], 6, "{result}");
    assert_eq!(result["result"]["sent"], false);
    assert_eq!(result["result"]["error"], "unexpected host reply");

    // An interleaved host request consumed as the "reply"
    // (the documented sequential limit) is reported as
    // unexpected, never as a sent notification, however
    // sent-shaped its params are.
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":7,"method":"plugin.tool.call","params":{"name":"notify","arguments":{"title":"hi"}}}"#,
    );
    assert_eq!(recv(&rx)["method"], "host.notification.send");
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":8,"method":"plugin.nope","params":{"result":{"status":"sent"},"status":"sent"}}"#,
    );
    let result = recv(&rx);
    assert_eq!(result["id"], 7, "{result}");
    assert_eq!(result["result"]["sent"], false);
    assert_eq!(result["result"]["error"], "unexpected host reply");

    // Inside a genuine reply, only result.status counts: a
    // nested sent does not upgrade deduplicated.
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":9,"method":"plugin.tool.call","params":{"name":"notify","arguments":{"title":"hi"}}}"#,
    );
    assert_eq!(recv(&rx)["method"], "host.notification.send");
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":900001,"result":{"nested":{"status":"sent"},"status":"deduplicated"}}"#,
    );
    let result = recv(&rx);
    assert_eq!(result["id"], 9, "{result}");
    assert_eq!(result["result"]["sent"], false);
    assert_eq!(result["result"]["status"], "deduplicated");

    // Same for error.message: the nested lookalike loses.
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":10,"method":"plugin.tool.call","params":{"name":"notify","arguments":{"title":"hi"}}}"#,
    );
    assert_eq!(recv(&rx)["method"], "host.notification.send");
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":900001,"error":{"nested":{"message":"spoofed"},"code":-32003,"message":"permission denied"}}"#,
    );
    let result = recv(&rx);
    assert_eq!(result["id"], 10, "{result}");
    assert_eq!(result["result"]["error"], "permission denied");

    // A hook that is not agent.attention is skipped without a
    // host call, whatever its payload claims.
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":11,"method":"plugin.hook.invoke","params":{"name":"agent.state","payload":{"agentId":"agent-1","reason":"Finished"}}}"#,
    );
    let result = recv(&rx);
    assert_eq!(result["id"], 11, "{result}");
    assert_eq!(result["result"]["skipped"], true);

    // Unknown anchored method: error under the anchored id,
    // not a dispatch of the nested ping lookalike.
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","id":12,"method":"plugin.nope","params":{"method":"plugin.ping","id":1}}"#,
    );
    let result = recv(&rx);
    assert_eq!(result["id"], 12, "{result}");
    assert_eq!(result["error"]["code"], -32601);

    // The real shutdown still works.
    send(
        &mut stdin,
        r#"{"jsonrpc":"2.0","method":"shutdown","params":{}}"#,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match child.try_wait().unwrap() {
            Some(status) => {
                assert!(status.success(), "plugin exit: {status}");
                break;
            }
            None if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            None => {
                let _ = child.kill();
                panic!("plugin did not exit on shutdown");
            }
        }
    }
}

/// `plugin.ping` is reserved and never sent by the host
/// (docs/plugins.md): no example implements it, so a direct
/// ping answers -32601 unknown method in every example. The
/// manager has no raw-request surface, so spawn each example
/// by its manifest command and speak one line.
#[test]
fn plugin_ping_is_unknown_method_in_every_example() {
    for example in EXAMPLES {
        let dir = examples_dir().join(example);
        let manifest: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("agents-plugin.json")).unwrap())
                .unwrap();
        let command: Vec<String> = manifest["command"]
            .as_array()
            .unwrap()
            .iter()
            .map(|part| part.as_str().unwrap().to_string())
            .collect();
        let mut child = std::process::Command::new(&command[0])
            .args(&command[1..])
            .current_dir(&dir)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("{example} spawn: {e}"));
        let mut stdin = child.stdin.take().unwrap();
        stdin
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"plugin.ping\",\"params\":{}}\n")
            .unwrap();
        stdin.flush().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::BufRead;
            if let Some(Ok(line)) = std::io::BufReader::new(stdout).lines().next() {
                let _ = tx.send(line);
            }
        });
        let line = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("{example} produced no ping reply"));
        let reply: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["id"], 1, "{example}: {reply}");
        assert_eq!(
            reply["error"]["code"], -32601,
            "{example} must not implement plugin.ping: {reply}"
        );
        let _ = child.kill();
        let _ = child.wait();
    }
}

/// Every example's `initialize` result is consistent with the
/// strict declaration rules (capabilities exactly match the
/// non-empty collections, hooks are known names, non-echo
/// tools declare `additionalProperties: false`), and every
/// non-echo tool rejects an unknown argument key plugin-side
/// (-32602) when spoken to directly, without the host's
/// schema check in front of it. Echo tools are the deliberate
/// exemption: their arguments are the payload.
#[test]
fn examples_declare_consistently_and_reject_unknown_arguments() {
    // (example, [(tool, arguments with one unknown key)])
    let cases: &[(&str, &[(&str, Value)])] = &[
        ("echo-python", &[]),
        (
            "reference-python",
            &[
                ("daemon-info", json!({"bogus": 1})),
                ("list-agents", json!({"bogus": 1})),
                ("notify", json!({"title": "x", "bogus": 1})),
                ("settings-get", json!({"bogus": 1})),
                ("settings-set", json!({"values": {}, "bogus": 1})),
            ],
        ),
        (
            "webhook-notify",
            &[("send-test", json!({"message": "x", "bogus": 1}))],
        ),
        (
            "auto-check",
            &[
                ("run-check", json!({"cwd": "/tmp", "bogus": 1})),
                ("last-result", json!({"bogus": 1})),
            ],
        ),
        (
            "git-tools",
            &[
                ("status", json!({"cwd": "/tmp", "bogus": 1})),
                ("log", json!({"cwd": "/tmp", "bogus": 1})),
                ("diff-stat", json!({"cwd": "/tmp", "bogus": 1})),
                ("branch", json!({"cwd": "/tmp", "bogus": 1})),
            ],
        ),
        (
            "usage-quota",
            &[
                ("quota-status", json!({"bogus": 1})),
                ("record-usage", json!({"amount": 1, "bogus": 1})),
                ("reset-usage", json!({"bogus": 1})),
            ],
        ),
        ("provider-template", &[]),
        ("worktree-git", &[]),
        (
            "notify-shell",
            &[("notify", json!({"title": "x", "bogus": 1}))],
        ),
        ("tunnel-ssh", &[]),
    ];
    assert_eq!(
        cases
            .iter()
            .map(|(example, _)| *example)
            .collect::<Vec<_>>(),
        EXAMPLES.to_vec(),
        "every example must be covered"
    );
    for (example, tool_cases) in cases {
        let dir = examples_dir().join(example);
        let manifest: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("agents-plugin.json")).unwrap())
                .unwrap();
        let command: Vec<String> = manifest["command"]
            .as_array()
            .unwrap()
            .iter()
            .map(|part| part.as_str().unwrap().to_string())
            .collect();
        let mut child = std::process::Command::new(&command[0])
            .args(&command[1..])
            .current_dir(&dir)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("{example} spawn: {e}"));
        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::BufRead;
            for line in std::io::BufReader::new(stdout).lines() {
                match line {
                    Ok(line) => {
                        if tx.send(line).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });
        let mut send = |value: Value| {
            stdin.write_all(format!("{value}\n").as_bytes()).unwrap();
            stdin.flush().unwrap();
        };
        let recv = |rx: &std::sync::mpsc::Receiver<String>| -> Value {
            let line = rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap_or_else(|_| panic!("{example} produced no reply"));
            serde_json::from_str(&line).unwrap()
        };
        send(json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "pluginId": example,
                "pluginDirectory": dir.display().to_string(),
                "capabilities": [],
                "permissions": [],
                "settings": {}
            }
        }));
        let reply = recv(&rx);
        let result = &reply["result"];
        assert!(result.is_object(), "{example} initialize: {reply}");
        // Capabilities exactly match the non-empty collections.
        let mut expected: Vec<&str> = Vec::new();
        for (capability, field) in [
            ("tools", "tools"),
            ("hooks", "hooks"),
            ("usage", "usageSources"),
            ("tunnel", "tunnelProviders"),
            ("provider", "providers"),
        ] {
            if result[field]
                .as_array()
                .is_some_and(|items| !items.is_empty())
            {
                expected.push(capability);
            }
        }
        if result.get("worktreeManager").is_some_and(|v| !v.is_null()) {
            expected.push("worktree");
        }
        let mut declared: Vec<&str> = result["capabilities"]
            .as_array()
            .unwrap_or_else(|| panic!("{example} capabilities: {result}"))
            .iter()
            .map(|capability| capability.as_str().unwrap())
            .collect();
        declared.sort_unstable();
        expected.sort_unstable();
        assert_eq!(declared, expected, "{example} capabilities vs collections");
        for hook in result["hooks"].as_array().into_iter().flatten() {
            assert!(
                matches!(
                    hook.as_str(),
                    Some("agent.state" | "agent.removed" | "agent.attention")
                ),
                "{example} unknown hook {hook}"
            );
        }
        for tool in result["tools"].as_array().into_iter().flatten() {
            if tool["name"] != "echo" {
                assert_eq!(
                    tool["inputSchema"]["additionalProperties"],
                    json!(false),
                    "{example} tool {} must declare additionalProperties: false",
                    tool["name"]
                );
            }
        }
        for (index, (tool, arguments)) in tool_cases.iter().enumerate() {
            send(json!({
                "jsonrpc": "2.0", "id": 10 + index,
                "method": "plugin.tool.call",
                "params": {"name": tool, "arguments": arguments}
            }));
            let reply = recv(&rx);
            assert_eq!(reply["id"], json!(10 + index), "{example} {tool}: {reply}");
            assert_eq!(
                reply["error"]["code"], -32602,
                "{example} {tool} must reject unknown arguments: {reply}"
            );
            assert!(
                reply["error"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("unknown argument")),
                "{example} {tool}: {reply}"
            );
        }
        let _ = child.kill();
        let _ = child.wait();
    }
}

async fn set_settings(h: &Harness, example: &str, settings: Value) {
    h.manager.set_settings(example, settings).await.unwrap();
}

/// Wrong-typed settings fail closed with -32602 instead of
/// falling back to a permissive default: a string/empty/mixed
/// `allowedRoots` must not mean "any cwd", `"false"` must not
/// be truthy, a string event filter must not deliver all.
#[tokio::test]
async fn wrong_typed_settings_fail_closed() {
    // git-tools allowedRoots: string, empty, mixed, blank entry.
    let h = start("git-tools", None).await;
    for roots in [
        json!("/tmp"),
        json!([]),
        json!(["/tmp", 42]),
        json!([""]),
        json!(null),
    ] {
        set_settings(&h, "git-tools", json!({"allowedRoots": roots})).await;
        let err = h
            .manager
            .call_tool("git-tools", "status", json!({"cwd": "/tmp"}), &all_caller())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("allowedRoots"), "{err}");
    }
    set_settings(&h, "git-tools", json!({"maxOutputChars": "20000"})).await;
    let err = h
        .manager
        .call_tool("git-tools", "status", json!({"cwd": "/tmp"}), &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("maxOutputChars"), "{err}");
    h.manager.shutdown_all().await;

    // webhook-notify events / includeAgent / allowInsecureHttp /
    // timeoutSeconds.
    let h = start("webhook-notify", None).await;
    set_settings(
        &h,
        "webhook-notify",
        json!({"webhookUrl": "https://example.invalid/hook",
               "events": "agent.attention"}),
    )
    .await;
    let hooks = h
        .manager
        .emit_hook("agent.attention", json!({"agentId": "agent-1"}))
        .await;
    let err = hooks[0].1.as_ref().unwrap_err();
    assert!(err.to_string().contains("events"), "{err}");
    set_settings(
        &h,
        "webhook-notify",
        json!({"webhookUrl": "https://example.invalid/hook",
               "includeAgent": "false"}),
    )
    .await;
    let hooks = h
        .manager
        .emit_hook("agent.attention", json!({"agentId": "agent-1"}))
        .await;
    let err = hooks[0].1.as_ref().unwrap_err();
    assert!(err.to_string().contains("includeAgent"), "{err}");
    set_settings(
        &h,
        "webhook-notify",
        json!({"webhookUrl": "http://127.0.0.1:9/hook",
               "allowInsecureHttp": "true"}),
    )
    .await;
    let err = h
        .manager
        .call_tool("webhook-notify", "send-test", json!({}), &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("allowInsecureHttp"), "{err}");
    set_settings(
        &h,
        "webhook-notify",
        json!({"webhookUrl": "https://example.invalid/hook",
               "timeoutSeconds": "5"}),
    )
    .await;
    let err = h
        .manager
        .call_tool("webhook-notify", "send-test", json!({}), &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("timeoutSeconds"), "{err}");
    h.manager.shutdown_all().await;

    // auto-check triggerStatuses / notifyOnFailure /
    // allowedRoots / timeoutSeconds.
    let work = tempfile::tempdir().unwrap();
    let root = work.path().to_string_lossy().into_owned();
    let h = start(
        "auto-check",
        Some(json!({
            "command": ["python3", "-c", "print('ok')"],
            "allowedRoots": [root],
            "triggerStatuses": "idle",
        })),
    )
    .await;
    h.host.agent.lock().unwrap()["cwd"] = json!(root);
    let hooks = h
        .manager
        .emit_hook("agent.state", json!({"agentId": "agent-1"}))
        .await;
    let err = hooks[0].1.as_ref().unwrap_err();
    assert!(err.to_string().contains("triggerStatuses"), "{err}");
    set_settings(
        &h,
        "auto-check",
        json!({
            "command": ["python3", "-c", "print('ok')"],
            "allowedRoots": [root],
            "notifyOnFailure": "false",
        }),
    )
    .await;
    let hooks = h
        .manager
        .emit_hook("agent.state", json!({"agentId": "agent-1"}))
        .await;
    let err = hooks[0].1.as_ref().unwrap_err();
    assert!(err.to_string().contains("notifyOnFailure"), "{err}");
    set_settings(
        &h,
        "auto-check",
        json!({
            "command": ["python3", "-c", "print('ok')"],
            "allowedRoots": [root, 42],
        }),
    )
    .await;
    let err = h
        .manager
        .call_tool(
            "auto-check",
            "run-check",
            json!({"cwd": root}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("allowedRoots"), "{err}");
    set_settings(
        &h,
        "auto-check",
        json!({
            "command": ["python3", "-c", "print('ok')"],
            "allowedRoots": [root],
            "timeoutSeconds": "20",
        }),
    )
    .await;
    let err = h
        .manager
        .call_tool(
            "auto-check",
            "run-check",
            json!({"cwd": root}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("timeoutSeconds"), "{err}");
    h.manager.shutdown_all().await;

    // reference-python notifyOnAttention "false" must not notify.
    let h = start(
        "reference-python",
        Some(json!({"notifyOnAttention": "false"})),
    )
    .await;
    let hooks = h
        .manager
        .emit_hook(
            "agent.attention",
            json!({"agentId": "agent-1", "reason": "Finished"}),
        )
        .await;
    let err = hooks[0].1.as_ref().unwrap_err();
    assert!(err.to_string().contains("notifyOnAttention"), "{err}");
    assert!(h.host.notifications.lock().unwrap().is_empty());
    h.manager.shutdown_all().await;

    // usage-quota: negative amount/used rejected; wrong-typed
    // persisted counters surface instead of reading as 0.
    let h = start("usage-quota", Some(json!({"used": 10, "limit": 100}))).await;
    let err = h
        .manager
        .call_tool(
            "usage-quota",
            "record-usage",
            json!({"amount": -1}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("amount"), "{err}");
    let err = h
        .manager
        .call_tool(
            "usage-quota",
            "reset-usage",
            json!({"used": -5}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("used"), "{err}");
    // The rejected writes persisted nothing.
    let report = h
        .manager
        .check_usage("usage-quota", "quota", &all_caller())
        .await
        .unwrap();
    assert_eq!(report["used"], 10);
    set_settings(&h, "usage-quota", json!({"used": "10", "limit": 100})).await;
    let err = h
        .manager
        .check_usage("usage-quota", "quota", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("used"), "{err}");
    set_settings(&h, "usage-quota", json!({"used": 10, "limit": -1})).await;
    let err = h
        .manager
        .check_usage("usage-quota", "quota", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("limit"), "{err}");
    h.manager.shutdown_all().await;

    // provider-template models/modes/label/replyPrefix.
    let h = start("provider-template", None).await;
    set_settings(&h, "provider-template", json!({"models": "acme-1"})).await;
    let err = h
        .manager
        .provider_status("provider-template", "template", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("models"), "{err}");
    set_settings(&h, "provider-template", json!({"modes": [{}]})).await;
    let err = h
        .manager
        .provider_catalog("provider-template", "template", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("modes"), "{err}");
    set_settings(&h, "provider-template", json!({"label": 42})).await;
    let err = h
        .manager
        .provider_status("provider-template", "template", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("label"), "{err}");
    set_settings(&h, "provider-template", json!({"replyPrefix": 42})).await;
    let err = h
        .manager
        .provider_session_run(
            "provider-template",
            "template",
            json!({"prompt": "hello"}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("replyPrefix"), "{err}");
    h.manager.shutdown_all().await;

    // worktree-git root: wrong type or relative must not fall
    // back to the default managed segment.
    let repo = init_repo();
    let cwd = repo.path().to_string_lossy().into_owned();
    let h = start("worktree-git", Some(json!({"root": 42}))).await;
    for root in [json!(42), json!("relative/path"), json!("")] {
        set_settings(&h, "worktree-git", json!({"root": root})).await;
        let err = h
            .manager
            .worktree_create(
                "worktree-git",
                json!({"cwd": cwd, "action": "branch-off",
                       "worktreeSlug": "feat/x"}),
                &all_caller(),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("settings.root"), "{err}");
    }
    h.manager.shutdown_all().await;

    // tunnel-ssh mode/listenPort/allowedTargetHosts/sshHost/
    // sshPort: falsy or wrong-typed must not fall back to the
    // local/loopback defaults.
    let h = start("tunnel-ssh", None).await;
    for (settings, needle) in [
        (json!({"mode": ""}), "mode"),
        (json!({"mode": null}), "mode"),
        (json!({"listenPort": "8080"}), "listenPort"),
        (json!({"listenPort": false}), "listenPort"),
        (json!({"allowedTargetHosts": null}), "allowedTargetHosts"),
        (
            json!({"allowedTargetHosts": "localhost"}),
            "allowedTargetHosts",
        ),
        (json!({"sshHost": 42}), "sshHost"),
        (json!({"sshPort": "22"}), "sshPort"),
    ] {
        set_settings(&h, "tunnel-ssh", settings).await;
        let err = h
            .manager
            .tunnel_status("tunnel-ssh", "ssh", &all_caller())
            .await
            .unwrap_err();
        assert!(err.to_string().contains(needle), "{needle}: {err}");
    }
    h.manager.shutdown_all().await;
}

/// Unknown settings keys fail closed in every example that
/// reads settings: a typo (`allowedRoot` for `allowedRoots`)
/// must not silently fall back to a default or an
/// unrestricted allowlist. The error names the unknown key
/// and the known set, and fixing the settings object makes
/// the next call work without a restart. Reference-python is
/// the documented exemption: arbitrary stored keys are its
/// feature.
#[tokio::test]
async fn unknown_settings_keys_fail_closed() {
    // git-tools: the allowlist typo must not mean "any cwd".
    let repo = init_repo();
    let cwd = repo.path().to_string_lossy().into_owned();
    let h = start("git-tools", Some(json!({"allowedRoot": [cwd]}))).await;
    let err = h
        .manager
        .call_tool("git-tools", "status", json!({"cwd": cwd}), &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unknown settings key"), "{err}");
    assert!(err.to_string().contains("allowedRoot"), "{err}");
    assert!(err.to_string().contains("allowedRoots"), "{err}");
    // Corrected settings apply on the next call, no restart.
    set_settings(&h, "git-tools", json!({"allowedRoots": [cwd]})).await;
    let status = h
        .manager
        .call_tool("git-tools", "status", json!({"cwd": cwd}), &all_caller())
        .await
        .unwrap();
    assert_eq!(status["branch"], "main");
    h.manager.shutdown_all().await;

    // auto-check: typo alongside otherwise-valid settings.
    let work = tempfile::tempdir().unwrap();
    let root = work.path().to_string_lossy().into_owned();
    let h = start(
        "auto-check",
        Some(json!({
            "command": ["python3", "-c", "print('ok')"],
            "allowedRoots": [root],
            "timeoutSecond": 5,
        })),
    )
    .await;
    let err = h
        .manager
        .call_tool(
            "auto-check",
            "run-check",
            json!({"cwd": root}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("timeoutSecond"), "{err}");
    h.manager.shutdown_all().await;

    // webhook-notify: a second, typo'd URL key must not be
    // ignored while the real one delivers.
    let h = start(
        "webhook-notify",
        Some(json!({
            "webhookUrl": "https://example.invalid/hook",
            "webhookURL": "https://example.invalid/other",
        })),
    )
    .await;
    let err = h
        .manager
        .call_tool("webhook-notify", "send-test", json!({}), &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("webhookURL"), "{err}");
    h.manager.shutdown_all().await;

    // provider-template.
    let h = start(
        "provider-template",
        Some(json!({"label": "Acme", "labe": "Acme"})),
    )
    .await;
    let err = h
        .manager
        .provider_status("provider-template", "template", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("labe"), "{err}");
    h.manager.shutdown_all().await;

    // usage-quota: check and record both refuse, and the
    // refused record persists nothing.
    let h = start(
        "usage-quota",
        Some(json!({"used": 10, "limit": 100, "limits": 100})),
    )
    .await;
    let err = h
        .manager
        .check_usage("usage-quota", "quota", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("limits"), "{err}");
    let err = h
        .manager
        .call_tool(
            "usage-quota",
            "record-usage",
            json!({"amount": 5}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("limits"), "{err}");
    set_settings(&h, "usage-quota", json!({"used": 10, "limit": 100})).await;
    let report = h
        .manager
        .check_usage("usage-quota", "quota", &all_caller())
        .await
        .unwrap();
    assert_eq!(report["used"], 10, "refused record must not persist");
    h.manager.shutdown_all().await;

    // worktree-git: `roots` typo must not fall back to the
    // default managed segment.
    let repo = init_repo();
    let cwd = repo.path().to_string_lossy().into_owned();
    let root = tempfile::tempdir().unwrap();
    let h = start(
        "worktree-git",
        Some(json!({"roots": root.path().to_string_lossy()})),
    )
    .await;
    let err = h
        .manager
        .worktree_create(
            "worktree-git",
            json!({"cwd": cwd, "action": "branch-off",
                   "worktreeSlug": "feat/x"}),
            &all_caller(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("roots"), "{err}");
    h.manager.shutdown_all().await;

    // tunnel-ssh: status/open refuse; close stays available
    // so an exposure can always be torn down.
    let h = start("tunnel-ssh", Some(json!({"mode": "local", "modes": "ssh"}))).await;
    let err = h
        .manager
        .tunnel_status("tunnel-ssh", "ssh", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("modes"), "{err}");
    let err = h
        .manager
        .tunnel_close("tunnel-ssh", "ssh", "no-such-exposure", &all_caller())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unknown tunnel exposure"), "{err}");
    assert!(!err.to_string().contains("unknown settings"), "{err}");
    h.manager.shutdown_all().await;

    // reference-python exempt: arbitrary keys round-trip.
    let h = start(
        "reference-python",
        Some(json!({"notifyOnAttention": true, "theme": "dark", "anything": 1})),
    )
    .await;
    let settings = h
        .manager
        .call_tool("reference-python", "settings-get", json!({}), &all_caller())
        .await
        .unwrap();
    assert_eq!(settings["settings"]["theme"], "dark");
    assert_eq!(settings["settings"]["anything"], 1);
    h.manager.shutdown_all().await;
}

/// README config snippets must not drift from the manifests:
/// the snippet's permissions equal the manifest's requested
/// permissions, and its settings seed actually starts the
/// plugin (a renamed settings key or a permission the
/// manifest dropped fails here, not for a reader copying it).
#[tokio::test]
async fn readme_config_snippets_match_manifest_and_start() {
    for example in EXAMPLES {
        let dir = examples_dir().join(example);
        let readme = std::fs::read_to_string(dir.join("README.md")).unwrap();
        let snippet = readme
            .split("```json")
            .skip(1)
            .filter_map(|block| block.split("```").next())
            .filter_map(|block| serde_json::from_str::<Value>(block.trim()).ok())
            .find(|value| value.get("plugins").is_some())
            .unwrap_or_else(|| panic!("{example} README has no config snippet"));
        let entry = &snippet["plugins"][example];
        assert_eq!(entry["enabled"], true, "{example} snippet enabled");
        let manifest: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("agents-plugin.json")).unwrap())
                .unwrap();
        assert_eq!(
            entry["permissions"], manifest["permissions"],
            "{example} snippet permissions drifted from manifest"
        );
        let settings = entry.get("settings").cloned();
        let h = start(example, settings).await;
        h.manager.shutdown_all().await;
    }
}
