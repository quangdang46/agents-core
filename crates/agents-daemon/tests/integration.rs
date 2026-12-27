//! Integration tests for the WebSocket daemon: real TCP listener on an
//! ephemeral port, real WebSocket client, mock provider.
//!
//! Auth is required by default (issue #8): tests authenticate with the
//! local-credential file from the temp home unless they exercise a
//! specific admission path. All secrets here are test-only, in temp dirs.

use agents_core::{AgentsCore, CoreConfig};
use agents_daemon::auth::AuthManager;
use agents_daemon::{Daemon, DaemonConfig};
use agents_providers::{MockClient, MockRunGate};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

/// Positive-wait bound for every frame/file/process wait in
/// this suite. Generous on purpose: under CI's parallel
/// workspace load a healthy daemon can be starved well past
/// a short bound, and a wait that expires only reports the
/// load, not a defect. Negative/promptness assertions keep
/// their own tighter bounds where the bound itself is the
/// proof (plugin gate windows, backoff).
const TIMEOUT: Duration = Duration::from_secs(120);

struct Client {
    ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
}

impl Client {
    async fn connect(url: &str) -> Self {
        let (ws, _) = tokio_tungstenite::connect_async(url)
            .await
            .expect("connect to daemon");
        Client { ws }
    }

    async fn connect_with_headers(url: &str, headers: &[(&str, String)]) -> Self {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut request = url.into_client_request().expect("client request");
        for (name, value) in headers {
            request.headers_mut().insert(
                tokio_tungstenite::tungstenite::http::header::HeaderName::from_bytes(
                    name.as_bytes(),
                )
                .unwrap(),
                value.parse().unwrap(),
            );
        }
        let (ws, _) = tokio_tungstenite::connect_async(request)
            .await
            .expect("connect to daemon with headers");
        Client { ws }
    }

    /// Upgrade attempt that reports the HTTP status on rejection
    /// instead of panicking (Host/Origin gate tests).
    async fn try_connect_with_headers(url: &str, headers: &[(&str, String)]) -> Result<Self, u16> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut request = url.into_client_request().expect("client request");
        for (name, value) in headers {
            request.headers_mut().insert(
                tokio_tungstenite::tungstenite::http::header::HeaderName::from_bytes(
                    name.as_bytes(),
                )
                .unwrap(),
                value.parse().unwrap(),
            );
        }
        match tokio_tungstenite::connect_async(request).await {
            Ok((ws, _)) => Ok(Client { ws }),
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                Err(response.status().as_u16())
            }
            Err(other) => panic!("unexpected connect error: {other}"),
        }
    }

    async fn send(&mut self, value: Value) {
        let text = serde_json::to_string(&value).unwrap();
        self.ws
            .send(Message::Text(text.into()))
            .await
            .expect("send frame");
    }

    /// Next frame as JSON; close frames become
    /// `{"type":"__close","code":N}`. WebSocket Ping/Pong
    /// control frames are skipped (the daemon pings idle
    /// sockets; tungstenite answers automatically): they are
    /// transport liveness, never a test-visible frame, and
    /// surfacing one here made any wait that crossed a ping
    /// interval panic on a healthy connection. The TIMEOUT
    /// bound covers the whole wait, pings included.
    async fn next(&mut self) -> Value {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            let msg = tokio::time::timeout_at(deadline, self.ws.next())
                .await
                .expect("timed out waiting for a frame")
                .expect("stream ended")
                .expect("frame error");
            match msg {
                Message::Text(text) => {
                    return serde_json::from_str(&text).expect("valid JSON frame")
                }
                Message::Close(Some(frame)) => {
                    return json!({ "type": "__close", "code": u16::from(frame.code) })
                }
                Message::Close(None) => return json!({ "type": "__close", "code": Value::Null }),
                Message::Ping(_) | Message::Pong(_) => continue,
                other => panic!("expected text/close frame, got {other:?}"),
            }
        }
    }

    /// Read frames until one with the given `type` arrives.
    async fn next_of_type(&mut self, msg_type: &str) -> Value {
        loop {
            let v = self.next().await;
            if v.get("type").and_then(|t| t.as_str()) == Some(msg_type) {
                return v;
            }
        }
    }

    async fn expect_close(&mut self, code: u16) {
        let frame = self.next().await;
        assert_eq!(frame["type"], "__close", "expected close, got {frame}");
        assert_eq!(frame["code"], code, "close code in {frame}");
    }

    async fn close(&mut self) {
        let _ = self.ws.send(Message::Close(None)).await;
        let _ = self.ws.close(None).await;
    }
}

struct TestDaemon {
    url: String,
    shutdown: oneshot::Sender<()>,
    home: tempfile::TempDir,
    serve: JoinHandle<()>,
}

async fn start_daemon() -> TestDaemon {
    start_daemon_with(|_| {}).await
}

async fn start_daemon_with(configure: impl FnOnce(&mut DaemonConfig)) -> TestDaemon {
    start_daemon_seeded(None, configure).await
}

/// Daemon whose home already holds `config_json` before the
/// core is constructed, so the config store's launch snapshot
/// matches a real daemon launch over that file.
async fn start_daemon_seeded(
    config_json: Option<&str>,
    configure: impl FnOnce(&mut DaemonConfig),
) -> TestDaemon {
    let home = tempfile::tempdir().expect("temp home");
    if let Some(config_json) = config_json {
        std::fs::write(home.path().join("config.json"), config_json).expect("seed config.json");
    }
    start_daemon_in_existing_home(home, configure).await
}

/// Daemon over an existing home (restart tests: auth store and
/// config persist, the local credential is rewritten per run).
async fn start_daemon_in_existing_home(
    home: tempfile::TempDir,
    configure: impl FnOnce(&mut DaemonConfig),
) -> TestDaemon {
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let mut config = DaemonConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        server_id: "test-server".to_string(),
        ..Default::default()
    };
    configure(&mut config);
    let daemon = Daemon::new(core, config);
    let listener = daemon.bind().await.expect("bind ephemeral port");
    let addr = listener.local_addr().expect("bound addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    TestDaemon {
        url: format!("ws://{addr}"),
        shutdown: shutdown_tx,
        home,
        serve,
    }
}

fn local_credential(home: &tempfile::TempDir) -> String {
    std::fs::read_to_string(home.path().join("local-credential"))
        .expect("local-credential file")
        .trim()
        .to_string()
}

/// Hello with the local credential; returns the server_info payload.
async fn hello_local(client: &mut Client, home: &tempfile::TempDir) -> Value {
    client
        .send(json!({
            "type": "hello",
            "clientId": "test-client",
            "clientType": "cli",
            "protocolVersion": 1,
            "auth": { "kind": "localCredential", "token": local_credential(home) },
        }))
        .await;
    let resp = client.next().await;
    assert_eq!(resp["type"], "session", "hello response: {resp}");
    assert_eq!(resp["message"]["payload"]["status"], "server_info");
    resp["message"]["payload"].clone()
}

/// Pair a new principal through the owner client; returns its token.
async fn pair_via_rpc(
    owner: &mut Client,
    url: &str,
    permissions: Value,
) -> (String, String, String) {
    owner
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-pair-create",
            "permissions": permissions,
        }))
        .await;
    let created = owner
        .next_of_type("daemon.auth.pairing.create.response")
        .await;
    let code = created["payload"]["code"]
        .as_str()
        .expect("code")
        .to_string();

    let mut guest = Client::connect(url).await;
    guest
        .send(json!({
            "type": "daemon.auth.pairing.redeem.request",
            "requestId": "r-redeem",
            "code": code,
        }))
        .await;
    let redeemed = guest
        .next_of_type("daemon.auth.pairing.redeem.response")
        .await;
    let token = redeemed["payload"]["credential"]["token"]
        .as_str()
        .expect("credential token")
        .to_string();
    let principal_id = redeemed["payload"]["principalId"]
        .as_str()
        .unwrap()
        .to_string();
    let credential_id = redeemed["payload"]["credentialId"]
        .as_str()
        .unwrap()
        .to_string();
    guest.close().await;
    (token, principal_id, credential_id)
}

async fn hello_credential(client: &mut Client, token: &str) -> Value {
    client
        .send(json!({
            "type": "hello",
            "clientId": "paired-client",
            "auth": { "kind": "credential", "token": token },
        }))
        .await;
    let resp = client.next().await;
    assert_eq!(
        resp["message"]["payload"]["status"], "server_info",
        "{resp}"
    );
    resp["message"]["payload"].clone()
}

#[tokio::test]
async fn hello_returns_server_info_and_list_is_empty() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    let payload = hello_local(&mut client, &daemon.home).await;
    assert_eq!(payload["serverId"], "test-server");
    assert_eq!(payload["protocolVersion"], 1);
    assert_eq!(payload["features"]["daemonPairing"], true);
    assert_eq!(payload["features"]["daemonCredentials"], true);
    assert_eq!(payload["features"]["daemonPasswordManagement"], true);
    assert_eq!(payload["passwordConfigured"], false);
    assert_eq!(payload["passwordManagedByEnv"], false);
    assert_eq!(payload["localCredentialAuth"], true);
    let permissions = payload["permissions"].as_array().unwrap();
    assert!(permissions.iter().any(|p| p == "access.manage"));

    client
        .send(json!({ "type": "server.info.request", "requestId": "r-info" }))
        .await;
    let info = client.next_of_type("server.info.response").await;
    assert_eq!(info["payload"]["requestId"], "r-info");
    assert_eq!(info["payload"]["status"], "server_info");

    client
        .send(json!({ "type": "agent.list.request", "requestId": "r-list" }))
        .await;
    let list = client.next_of_type("agent.list.response").await;
    assert_eq!(list["payload"]["requestId"], "r-list");
    assert_eq!(list["payload"]["agents"], json!([]));

    // Unknown RPC -> rpc_error, connection stays alive.
    client
        .send(json!({ "type": "bogus.thing.request", "requestId": "r-bad" }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "unknown_rpc");
    assert_eq!(err["requestId"], "r-bad");
    assert_eq!(
        err["error"]["message"],
        "unknown message type 'bogus.thing.request'"
    );

    // Hostile unknown type: refused at ingress (type cap)
    // without echoing the frame-sized value back.
    client
        .send(json!({ "type": "t".repeat(100_000), "requestId": "r-huge" }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["requestId"], "r-huge");
    let message = err["error"]["message"].as_str().unwrap();
    assert!(message.len() < 320, "echo unbounded: {}", message.len());
    assert!(!message.contains(&"t".repeat(257)));

    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn pre_auth_declared_huge_frame_is_rejected_at_framing_layer() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let daemon = start_daemon().await;
    let addr = daemon.url.strip_prefix("ws://").unwrap().to_string();
    let mut raw = tokio::net::TcpStream::connect(&addr).await.unwrap();
    raw.write_all(
        format!(
            "GET / HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\r\n"
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    // Read the upgrade response headers.
    let mut response = Vec::new();
    let mut byte = [0u8; 1];
    while !response.ends_with(b"\r\n\r\n") {
        let n = tokio::time::timeout(TIMEOUT, raw.read(&mut byte))
            .await
            .expect("handshake response within timeout")
            .unwrap();
        assert_eq!(n, 1, "handshake closed early: {response:?}");
        response.push(byte[0]);
    }
    assert!(
        String::from_utf8_lossy(&response).contains("101"),
        "upgrade accepted: {}",
        String::from_utf8_lossy(&response)
    );
    // Masked text frame header declaring a 100 MiB payload, with no
    // payload following. Pre-admission the framing cap is 64 KiB, so
    // the server must reject/close on the header alone instead of
    // reserving or awaiting 100 MiB from an unauthenticated peer.
    let mut header = vec![0x81u8, 0xff];
    header.extend_from_slice(&(100u64 * 1024 * 1024).to_be_bytes());
    header.extend_from_slice(&[0x12, 0x34, 0x56, 0x78]); // masking key
    raw.write_all(&header).await.unwrap();
    let mut buf = [0u8; 64];
    let read = tokio::time::timeout(TIMEOUT, raw.read(&mut buf)).await;
    match read {
        Ok(Ok(0)) => {} // EOF: closed
        Ok(Ok(n)) => {
            assert_eq!(
                buf[0] & 0x0f,
                0x8,
                "expected close frame, got {n} bytes: {buf:?}"
            );
        }
        Ok(Err(_)) => {} // reset: closed
        Err(_) => panic!("server waited for the declared 100 MiB payload pre-auth"),
    }
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn admitted_frame_over_pre_auth_cap_still_works() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    // Admission raised the framing cap to 100 MiB: a >64 KiB request
    // frame is processed normally (unknown fields are ignored).
    client
        .send(json!({
            "type": "server.info.request",
            "requestId": "r-big",
            "pad": "x".repeat(200 * 1024),
        }))
        .await;
    let info = client.next_of_type("server.info.response").await;
    assert_eq!(info["payload"]["requestId"], "r-big");
    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn create_run_stream_and_logs_with_mock_provider() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;

    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "r-create",
            "provider": "mock",
            "cwd": daemon.home.path().to_string_lossy(),
            "title": "integration agent",
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();
    assert_eq!(created["payload"]["agent"]["status"], "initializing");

    // agent.metadata.update: replace-whole-object, exposed back on
    // the agent JSON; a non-object payload is malformed.
    client
        .send(json!({
            "type": "agent.metadata.update.request",
            "requestId": "r-meta",
            "agentId": agent_id,
            "metadata": { "plugin": { "tab": true } },
        }))
        .await;
    let updated = client.next_of_type("agent.metadata.update.response").await;
    assert_eq!(
        updated["payload"]["agent"]["metadata"],
        json!({ "plugin": { "tab": true } })
    );
    client
        .send(json!({
            "type": "agent.metadata.update.request",
            "requestId": "r-meta-bad",
            "agentId": agent_id,
            "metadata": [1, 2],
        }))
        .await;
    let bad = client.next_of_type("rpc_error").await;
    assert_eq!(bad["error"]["code"], "invalid_request");
    client
        .send(json!({
            "type": "agent.metadata.update.request",
            "requestId": "r-meta-ghost",
            "agentId": "no-such-agent",
            "metadata": {},
        }))
        .await;
    let bad = client.next_of_type("rpc_error").await;
    assert_eq!(bad["error"]["code"], "agent_not_found");

    client
        .send(json!({
            "type": "agent.subscribe.request",
            "requestId": "r-sub",
            "agentId": agent_id,
        }))
        .await;
    let sub = client.next_of_type("agent.subscribe.response").await;
    assert_eq!(sub["payload"]["subscribed"], true);

    client
        .send(json!({
            "type": "agent.run.request",
            "requestId": "r-run",
            "agentId": agent_id,
            "prompt": "hello world",
        }))
        .await;
    let mut saw_stream = false;
    let mut run_resp = None;
    for _ in 0..50 {
        let v = client.next().await;
        match v.get("type").and_then(|t| t.as_str()) {
            Some("agent.stream.update") => {
                assert_eq!(v["payload"]["agentId"], agent_id);
                saw_stream = true;
            }
            Some("agent.run.response") => {
                run_resp = Some(v);
                break;
            }
            Some("agent.update") => {}
            other => panic!("unexpected frame: {other:?} in {v}"),
        }
    }
    assert!(saw_stream, "expected at least one agent.stream.update");
    let run_resp = run_resp.expect("agent.run.response");
    assert_eq!(run_resp["payload"]["requestId"], "r-run");
    assert!(
        run_resp["payload"]["finalText"]
            .as_str()
            .unwrap_or("")
            .contains("hello world"),
        "mock echoes the prompt: {}",
        run_resp["payload"]
    );

    client
        .send(json!({
            "type": "agent.logs.request",
            "requestId": "r-logs",
            "agentId": agent_id,
        }))
        .await;
    let logs = client.next_of_type("agent.logs.response").await;
    let items = logs["payload"]["items"].as_array().unwrap();
    assert!(!items.is_empty(), "timeline has the turn");
    assert!(items.iter().any(|i| i.to_string().contains("hello world")));

    client
        .send(json!({
            "type": "agent.stop.request",
            "requestId": "r-stop",
            "agentId": agent_id,
        }))
        .await;
    let stopped = client.next_of_type("agent.stop.response").await;
    assert_eq!(stopped["payload"]["interrupted"], false);

    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn auto_archive_archives_after_first_terminal_turn() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "aa-create",
            "provider": "mock",
            "cwd": daemon.home.path().to_string_lossy(),
            "autoArchive": true,
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    assert_eq!(created["payload"]["agent"]["autoArchive"], true);
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    client
        .send(json!({
            "type": "agent.run.request",
            "requestId": "aa-run",
            "agentId": agent_id,
            "prompt": "one and done",
        }))
        .await;
    // Drain stream frames until the run response; auto-archive
    // settles inside run_agent before it returns.
    loop {
        let v = client.next().await;
        if v.get("type").and_then(|t| t.as_str()) == Some("agent.run.response") {
            break;
        }
    }
    client
        .send(json!({
            "type": "agent.list.request",
            "requestId": "aa-list",
            "includeArchived": true,
        }))
        .await;
    let list = client.next_of_type("agent.list.response").await;
    let agent = &list["payload"]["agents"][0];
    assert_eq!(agent["id"], agent_id);
    assert!(
        agent["archivedAt"].is_string(),
        "auto-archived after terminal turn: {agent}"
    );
    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn ping_and_rpc_before_hello_close_4002() {
    let daemon = start_daemon().await;

    // Ping is not exempt pre-admission.
    let mut client = Client::connect(&daemon.url).await;
    client.send(json!({ "type": "ping" })).await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "unauthorized");
    client.expect_close(4002).await;

    // Same for an RPC, wrapped or not.
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({
            "type": "session",
            "message": { "type": "agent.list.request", "requestId": "r-wrapped" },
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "unauthorized");
    client.expect_close(4002).await;

    // After admission, ping/pong and the session envelope work.
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    client.send(json!({ "type": "ping" })).await;
    let pong = client.next_of_type("pong").await;
    assert_eq!(pong["type"], "pong");
    client
        .send(json!({
            "type": "session",
            "message": { "type": "agent.list.request", "requestId": "r-wrapped" },
        }))
        .await;
    let list = client.next_of_type("agent.list.response").await;
    assert_eq!(list["payload"]["agents"], json!([]));

    // Oversize requestId/type refuse without echoing the
    // value, and the connection stays usable.
    let huge = "x".repeat(4096);
    client
        .send(json!({ "type": "agent.list.request", "requestId": huge }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    assert!(err["requestId"].is_null(), "{err}");
    assert!(!err.to_string().contains(&huge), "oversize id echoed");
    client
        .send(json!({ "type": huge, "requestId": "r-huge-type" }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    assert_eq!(err["requestId"], "r-huge-type");
    assert!(!err.to_string().contains(&huge), "oversize type echoed");
    client.send(json!({ "type": "ping" })).await;
    assert_eq!(client.next_of_type("pong").await["type"], "pong");

    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn session_envelope_depth_is_limited() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;

    // One and two envelopes around an RPC both dispatch.
    for (depth, request_id) in [(1, "r-depth-1"), (2, "r-depth-2")] {
        let mut message = json!({ "type": "agent.list.request", "requestId": request_id });
        for _ in 0..depth {
            message = json!({ "type": "session", "message": message });
        }
        client.send(message).await;
        let list = client.next_of_type("agent.list.response").await;
        assert_eq!(list["requestId"], request_id);
    }

    // Three or more envelopes are rejected, however deep, and the
    // connection stays usable afterwards.
    for depth in [3, 50] {
        let mut message = json!({ "type": "agent.list.request", "requestId": "r-too-deep" });
        for _ in 0..depth {
            message = json!({ "type": "session", "message": message });
        }
        client.send(message).await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "invalid_json", "depth {depth}: {err}");
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("nested too deeply"),
            "depth {depth}: {err}"
        );
    }
    client.send(json!({ "type": "ping" })).await;
    assert_eq!(client.next_of_type("pong").await["type"], "pong");

    client.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn unauthenticated_hello_rejected_no_session_data() {
    let daemon = start_daemon().await;

    // No auth, no capability: close 4401 only, no server_info.
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({ "type": "hello", "clientId": "anon" }))
        .await;
    client.expect_close(4401).await;

    // Evolvable capability: full hello.rejected.
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({
            "type": "hello",
            "clientId": "anon",
            "capabilities": ["evolvable_hello_rejection"],
        }))
        .await;
    let rejected = client.next_of_type("hello.rejected").await;
    assert_eq!(rejected["reason"], "credential_required");
    let accepts = rejected["accepts"].as_array().unwrap();
    assert!(accepts.iter().any(|a| a == "localCredential"));
    assert!(accepts.iter().any(|a| a == "credential"));
    assert!(!accepts.iter().any(|a| a == "password"));
    client.expect_close(4401).await;

    // Wrong local credential with legacy capability: downgraded frame
    // (no password configured -> incompatible_protocol, empty accepts).
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({
            "type": "hello",
            "capabilities": ["hello_rejection"],
            "auth": { "kind": "localCredential", "token": "wrong-token" },
        }))
        .await;
    let rejected = client.next_of_type("hello.rejected").await;
    assert_eq!(rejected["reason"], "incompatible_protocol");
    assert_eq!(rejected["accepts"], json!([]));
    assert!(rejected.get("message").is_none());
    client.expect_close(4401).await;

    // Unknown auth kind is an invalid hello.
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({ "type": "hello", "auth": { "kind": "pairing", "code": "x" } }))
        .await;
    client.expect_close(4002).await;

    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn password_hello_and_backoff() {
    let daemon = start_daemon_with(|config| {
        config.password = Some("test-password-123".to_string());
    })
    .await;

    // No auth: password_required, accepts includes password.
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({
            "type": "hello",
            "capabilities": { "evolvable_hello_rejection": true },
        }))
        .await;
    let rejected = client.next_of_type("hello.rejected").await;
    assert_eq!(rejected["reason"], "password_required");
    assert!(rejected["accepts"]
        .as_array()
        .unwrap()
        .iter()
        .any(|a| a == "password"));
    client.expect_close(4401).await;

    // Wrong password: incorrect_password. Three free failures, then the
    // next attempt is delayed by backoff (>= ~500ms).
    for attempt in 0..3 {
        let mut client = Client::connect(&daemon.url).await;
        client
            .send(json!({
                "type": "hello",
                "capabilities": ["evolvable_hello_rejection"],
                "auth": { "kind": "password", "password": "wrong" },
            }))
            .await;
        let rejected = client.next_of_type("hello.rejected").await;
        assert_eq!(
            rejected["reason"], "incorrect_password",
            "attempt {attempt}"
        );
        client.expect_close(4401).await;
    }
    let started = Instant::now();
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({
            "type": "hello",
            "auth": { "kind": "password", "password": "test-password-123" },
        }))
        .await;
    let resp = client.next().await;
    assert!(
        started.elapsed() >= Duration::from_millis(400),
        "backoff delay applied: {:?}",
        started.elapsed()
    );
    let payload = &resp["message"]["payload"];
    assert_eq!(payload["status"], "server_info");
    assert_eq!(payload["passwordConfigured"], true);
    assert_eq!(payload["passwordManagedByEnv"], true);
    assert_eq!(payload["localCredentialAuth"], false);

    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn pairing_issues_working_credential_and_enforces_permissions() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;

    let (token, principal_id, _credential_id) = pair_via_rpc(
        &mut owner,
        &daemon.url,
        json!(["daemon.read", "workspace.read"]),
    )
    .await;

    let mut viewer = Client::connect(&daemon.url).await;
    let payload = hello_credential(&mut viewer, &token).await;
    assert_eq!(payload["principalId"], principal_id);
    assert_eq!(
        payload["permissions"],
        json!(["daemon.read", "workspace.read"])
    );

    // Viewer can list and ping...
    viewer
        .send(json!({ "type": "agent.list.request", "requestId": "r1" }))
        .await;
    viewer.next_of_type("agent.list.response").await;
    viewer.send(json!({ "type": "ping" })).await;
    viewer.next_of_type("pong").await;

    // ...but cannot run agents or create pairings.
    viewer
        .send(json!({
            "type": "agent.run.request",
            "requestId": "r2",
            "agentId": "whatever",
            "prompt": "hi",
        }))
        .await;
    let err = viewer.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied");
    viewer
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r3",
        }))
        .await;
    let err = viewer.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied");
    viewer
        .send(json!({
            "type": "daemon.auth.principal.list.request",
            "requestId": "r4",
        }))
        .await;
    let err = viewer.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied");

    // Principal list for the owner shows the principal, no hashes.
    owner
        .send(json!({
            "type": "daemon.auth.principal.list.request",
            "requestId": "r5",
        }))
        .await;
    let list = owner
        .next_of_type("daemon.auth.principal.list.response")
        .await;
    let principals = list["payload"]["principals"].as_array().unwrap();
    assert_eq!(principals.len(), 1);
    assert_eq!(principals[0]["id"], principal_id);
    assert!(!list.to_string().contains("tokenHash"));
    assert!(!list.to_string().contains("codeHash"));

    viewer.close().await;
    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn service_principal_cannot_manage_its_own_access() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    let payload = hello_local(&mut owner, &daemon.home).await;
    assert_eq!(payload["features"]["daemonServicePrincipals"], true);

    // Invalid kind rejects instead of silently defaulting to device.
    owner
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-bad-kind",
            "principalKind": "robot",
        }))
        .await;
    let err = owner.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request");

    // Owner mints a service principal holding access.manage+hub.execute.
    owner
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-svc-create",
            "permissions": ["access.manage", "daemon.manage", "hub.execute", "daemon.read", "workspace.read"],
            "principalKind": "service",
            "externalSubject": "org_123",
            "label": "hub",
        }))
        .await;
    let created = owner
        .next_of_type("daemon.auth.pairing.create.response")
        .await;
    let code = created["payload"]["code"].as_str().unwrap().to_string();
    let mut guest = Client::connect(&daemon.url).await;
    guest
        .send(json!({
            "type": "daemon.auth.pairing.redeem.request",
            "requestId": "r-svc-redeem",
            "code": code,
        }))
        .await;
    let redeemed = guest
        .next_of_type("daemon.auth.pairing.redeem.response")
        .await;
    let token = redeemed["payload"]["credential"]["token"]
        .as_str()
        .unwrap()
        .to_string();
    let principal_id = redeemed["payload"]["principalId"]
        .as_str()
        .unwrap()
        .to_string();
    let credential_id = redeemed["payload"]["credentialId"]
        .as_str()
        .unwrap()
        .to_string();
    guest.close().await;

    // Principal list exposes kind + subject, no hashes.
    owner
        .send(json!({
            "type": "daemon.auth.principal.list.request",
            "requestId": "r-list",
        }))
        .await;
    let list = owner
        .next_of_type("daemon.auth.principal.list.response")
        .await;
    let principals = list["payload"]["principals"].as_array().unwrap();
    assert_eq!(principals.len(), 1);
    assert_eq!(principals[0]["kind"], "service");
    assert_eq!(principals[0]["externalSubject"], "org_123");
    assert!(!list.to_string().contains("tokenHash"));

    let mut service = Client::connect(&daemon.url).await;
    hello_credential(&mut service, &token).await;

    // Self-management is denied despite access.manage: own principal,
    // own credential, and minting a replacement service principal.
    service
        .send(json!({
            "type": "daemon.auth.principal.revoke.request",
            "requestId": "r-self-principal",
            "principalId": principal_id,
        }))
        .await;
    let err = service.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied");
    service
        .send(json!({
            "type": "daemon.auth.credential.revoke.request",
            "requestId": "r-self-credential",
            "credentialId": credential_id,
        }))
        .await;
    let err = service.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied");
    service
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-mint-service",
            "permissions": ["daemon.read"],
            "principalKind": "service",
        }))
        .await;
    let err = service.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied");

    // Mint-and-self-redeem escape and password escalation denied.
    for req in [
        json!({"type":"daemon.auth.pairing.create.request","requestId":"r-mint-device-admin","permissions":["access.manage"]}),
        json!({"type":"daemon.auth.pairing.create.request","requestId":"r-mint-owner","preset":"owner"}),
        json!({"type":"daemon.auth.password.set.request","requestId":"r-password","password":"hunter2hunter2"}),
    ] {
        service.send(req).await;
        let err = service.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "permission_denied", "{err}");
    }

    // Linked device principals are the allowed path: create + revoke.
    let (_device_token, device_principal_id, _device_credential_id) = pair_via_rpc(
        &mut service,
        &daemon.url,
        json!(["daemon.read", "workspace.read"]),
    )
    .await;
    service
        .send(json!({
            "type": "daemon.auth.principal.revoke.request",
            "requestId": "r-revoke-device",
            "principalId": device_principal_id,
        }))
        .await;
    let revoked = service
        .next_of_type("daemon.auth.principal.revoke.response")
        .await;
    assert_eq!(revoked["payload"]["revoked"], true);

    // A normal (owner) session can still revoke the service principal.
    owner
        .send(json!({
            "type": "daemon.auth.principal.revoke.request",
            "requestId": "r-owner-revoke",
            "principalId": principal_id,
        }))
        .await;
    let revoked = owner
        .next_of_type("daemon.auth.principal.revoke.response")
        .await;
    assert_eq!(revoked["payload"]["revoked"], true);

    service.close().await;
    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn pairing_code_single_use_expiry_and_subset() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;

    // Create + redeem once, then reuse fails.
    owner
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-create",
            "permissions": ["workspace.read"],
        }))
        .await;
    let created = owner
        .next_of_type("daemon.auth.pairing.create.response")
        .await;
    let code = created["payload"]["code"].as_str().unwrap().to_string();
    for attempt in 0..2 {
        let mut guest = Client::connect(&daemon.url).await;
        guest
            .send(json!({
                "type": "daemon.auth.pairing.redeem.request",
                "requestId": "r-redeem",
                "code": code,
            }))
            .await;
        if attempt == 0 {
            guest
                .next_of_type("daemon.auth.pairing.redeem.response")
                .await;
        } else {
            let err = guest.next_of_type("rpc_error").await;
            assert_eq!(err["error"]["code"], "invitation_used");
        }
        guest.close().await;
    }

    // Expired invitation (created directly in the store, as the CLI
    // would while the daemon runs — also proves reload-from-disk).
    let auth = AuthManager::new(daemon.home.path().to_path_buf(), None);
    let expired = auth
        .create_invitation(&agents_daemon::auth::owner_permissions(), None, -1, None)
        .unwrap();
    let mut guest = Client::connect(&daemon.url).await;
    guest
        .send(json!({
            "type": "daemon.auth.pairing.redeem.request",
            "requestId": "r-expired",
            "code": expired.code,
        }))
        .await;
    let err = guest.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invitation_expired");
    guest.close().await;

    // Issuer cannot grant beyond its own authority: attenuate the owner
    // session to access.manage only, then try to grant workspace.write.
    let mut attenuated = Client::connect(&daemon.url).await;
    attenuated
        .send(json!({
            "type": "hello",
            "auth": { "kind": "localCredential", "token": local_credential(&daemon.home) },
            "sessionPermissions": ["access.manage"],
        }))
        .await;
    attenuated.next().await;
    attenuated
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-widen",
            "permissions": ["workspace.write"],
        }))
        .await;
    let err = attenuated.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied");
    // The subset error names what the issuer lacks.
    let message = err["error"]["message"].as_str().unwrap();
    assert!(message.contains("workspace.write"), "{message}");
    assert!(message.contains("subset"), "{message}");

    attenuated.close().await;
    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn pairing_create_defaults_and_strict_grant_parsing() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;

    // RPC default (neither preset nor permissions) is viewer — not
    // the CLI's owner default (docs/permissions.md).
    owner
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-default",
        }))
        .await;
    let created = owner
        .next_of_type("daemon.auth.pairing.create.response")
        .await;
    assert_eq!(
        created["payload"]["permissions"],
        json!(["daemon.read", "workspace.read"])
    );

    // A named preset expands to its explicit permissions.
    owner
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-operator",
            "preset": "operator",
            "label": "laptop",
            "ttlSecs": 120,
        }))
        .await;
    let created = owner
        .next_of_type("daemon.auth.pairing.create.response")
        .await;
    assert_eq!(
        created["payload"]["permissions"],
        json!([
            "daemon.read",
            "workspace.read",
            "workspace.write",
            "workspace.manage",
            "automation.manage"
        ])
    );

    // Strict parsing: present-but-wrong-typed fields (including
    // null) reject instead of silently defaulting; preset and
    // permissions together reject instead of one silently winning.
    for (request_id, extra) in [
        (
            "r-both",
            json!({ "preset": "viewer", "permissions": ["daemon.read"] }),
        ),
        ("r-preset-type", json!({ "preset": 123 })),
        ("r-preset-null", json!({ "preset": null })),
        ("r-preset-bogus", json!({ "preset": "superuser" })),
        ("r-label-type", json!({ "label": 123 })),
        ("r-label-null", json!({ "label": null })),
        ("r-ttl-string", json!({ "ttlSecs": "600" })),
        ("r-ttl-float", json!({ "ttlSecs": 600.5 })),
        ("r-ttl-null", json!({ "ttlSecs": null })),
        ("r-ttl-range", json!({ "ttlSecs": 3601 })),
        ("r-perms-type", json!({ "permissions": "viewer" })),
        ("r-perms-item", json!({ "permissions": [123] })),
    ] {
        let mut request = json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": request_id,
        });
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        owner.send(request).await;
        let err = owner.next_of_type("rpc_error").await;
        let expected = if request_id == "s-missing-agent" {
            "agent_not_found"
        } else {
            "invalid_request"
        };
        assert_eq!(err["error"]["code"], expected, "{request_id}: {err}");
    }

    // Explicitly empty permissions reject by decision (omission is
    // the default; empty is a client bug, not a do-nothing grant).
    owner
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-empty",
            "permissions": [],
        }))
        .await;
    let err = owner.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_permission");
    assert!(
        err["error"]["message"].as_str().unwrap().contains("empty"),
        "{err}"
    );

    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn revoked_credential_evicts_and_is_rejected() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;
    let (token, _principal_id, credential_id) = pair_via_rpc(
        &mut owner,
        &daemon.url,
        json!(["daemon.read", "workspace.read"]),
    )
    .await;

    let mut paired = Client::connect(&daemon.url).await;
    hello_credential(&mut paired, &token).await;

    owner
        .send(json!({
            "type": "daemon.auth.credential.revoke.request",
            "requestId": "r-revoke",
            "credentialId": credential_id,
        }))
        .await;
    let revoked = owner
        .next_of_type("daemon.auth.credential.revoke.response")
        .await;
    assert_eq!(revoked["payload"]["revoked"], true);

    // Live session evicted.
    paired.expect_close(4401).await;

    // And the credential no longer admits.
    let mut retry = Client::connect(&daemon.url).await;
    retry
        .send(json!({
            "type": "hello",
            "capabilities": ["evolvable_hello_rejection"],
            "auth": { "kind": "credential", "token": token },
        }))
        .await;
    let rejected = retry.next_of_type("hello.rejected").await;
    assert_eq!(rejected["reason"], "invalid_credential");
    retry.expect_close(4401).await;

    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn external_cli_revoke_evicts_live_session() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;
    let (token, principal_id, _credential_id) = pair_via_rpc(
        &mut owner,
        &daemon.url,
        json!(["daemon.read", "workspace.read"]),
    )
    .await;
    let mut paired = Client::connect(&daemon.url).await;
    hello_credential(&mut paired, &token).await;

    // Simulate `agents daemon revoke`: separate process, direct store.
    let external = AuthManager::new(daemon.home.path().to_path_buf(), None);
    assert!(external.revoke_principal(&principal_id).unwrap());

    paired.expect_close(4401).await;
    // Owner session unaffected.
    owner
        .send(json!({ "type": "agent.list.request", "requestId": "r-owner" }))
        .await;
    owner.next_of_type("agent.list.response").await;
    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn session_permissions_attenuate_never_widen() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({
            "type": "hello",
            "auth": { "kind": "localCredential", "token": local_credential(&daemon.home) },
            "sessionPermissions": ["daemon.read", "workspace.read"],
        }))
        .await;
    let resp = client.next().await;
    assert_eq!(
        resp["message"]["payload"]["permissions"],
        json!(["daemon.read", "workspace.read"])
    );
    client
        .send(json!({ "type": "agent.list.request", "requestId": "r1" }))
        .await;
    client.next_of_type("agent.list.response").await;
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "r2",
            "provider": "mock",
            "cwd": ".",
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied");
    client.close().await;

    // Invalid permission strings reject the hello (4002), never dropped.
    let mut client = Client::connect(&daemon.url).await;
    client
        .send(json!({
            "type": "hello",
            "auth": { "kind": "localCredential", "token": local_credential(&daemon.home) },
            "sessionPermissions": ["bogus.perm"],
        }))
        .await;
    client.expect_close(4002).await;

    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn password_set_evicts_others_and_remove_broadcasts() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;
    let (token, _, _) = pair_via_rpc(
        &mut owner,
        &daemon.url,
        json!(["daemon.read", "workspace.read"]),
    )
    .await;
    let mut viewer = Client::connect(&daemon.url).await;
    hello_credential(&mut viewer, &token).await;

    // Set a password: other sessions evicted, TS response shape.
    owner
        .send(json!({
            "type": "daemon.auth.password.set.request",
            "requestId": "r-set",
            "password": "new-test-password",
        }))
        .await;
    let resp = owner
        .next_of_type("daemon.auth.password.set.response")
        .await;
    assert_eq!(resp["payload"]["requestId"], "r-set");
    assert_eq!(resp["payload"]["passwordConfigured"], true);
    assert_eq!(resp["payload"]["disconnectedSessionCount"], 1);
    viewer.expect_close(4401).await;

    // Password hello now works (bcrypt verify).
    let mut by_password = Client::connect(&daemon.url).await;
    by_password
        .send(json!({
            "type": "hello",
            "auth": { "kind": "password", "password": "new-test-password" },
        }))
        .await;
    let resp = by_password.next().await;
    assert_eq!(resp["message"]["payload"]["passwordConfigured"], true);
    assert_eq!(resp["message"]["payload"]["passwordManagedByEnv"], false);

    // Changing without currentPassword from a password session refuses.
    by_password
        .send(json!({
            "type": "daemon.auth.password.set.request",
            "requestId": "r-set2",
            "password": "another-password",
        }))
        .await;
    let err = by_password.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "current_password_required");
    by_password
        .send(json!({
            "type": "daemon.auth.password.set.request",
            "requestId": "r-set3",
            "password": "another-password",
            "currentPassword": "wrong",
        }))
        .await;
    let err = by_password.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "incorrect_password");

    // Remove from the local-credential session: the password
    // session is evicted (its authority came from the removed
    // password), remaining sessions get fresh server_info.
    owner
        .send(json!({
            "type": "daemon.auth.password.set.request",
            "requestId": "r-remove",
            "password": null,
        }))
        .await;
    let mut saw_broadcast = false;
    loop {
        let frame = owner.next().await;
        match frame["type"].as_str() {
            Some("session") => {
                assert_eq!(
                    frame["message"]["payload"]["passwordConfigured"], false,
                    "broadcast server_info: {frame}"
                );
                saw_broadcast = true;
            }
            Some("daemon.auth.password.set.response") => {
                assert_eq!(frame["payload"]["passwordConfigured"], false);
                assert_eq!(frame["payload"]["disconnectedSessionCount"], 1);
                break;
            }
            other => panic!("unexpected frame {other:?}: {frame}"),
        }
    }
    assert!(saw_broadcast, "fresh server_info broadcast on remove");
    by_password.expect_close(4401).await;

    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn password_set_evicts_others_with_corrupt_config() {
    // A corrupt config.json makes the post-commit legacy
    // cleanup fail; the rotation has still landed (hash +
    // tombstone in the store), so the handler must report
    // success and evict other sessions instead of returning
    // the cleanup error with the old sessions left admitted.
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;
    let (token, _, _) = pair_via_rpc(
        &mut owner,
        &daemon.url,
        json!(["daemon.read", "workspace.read"]),
    )
    .await;
    let mut viewer = Client::connect(&daemon.url).await;
    hello_credential(&mut viewer, &token).await;

    std::fs::write(daemon.home.path().join("config.json"), "{not json").unwrap();
    owner
        .send(json!({
            "type": "daemon.auth.password.set.request",
            "requestId": "r-set-corrupt",
            "password": "corrupt-config-password",
        }))
        .await;
    let resp = owner
        .next_of_type("daemon.auth.password.set.response")
        .await;
    assert_eq!(resp["payload"]["requestId"], "r-set-corrupt");
    assert_eq!(resp["payload"]["passwordConfigured"], true);
    assert_eq!(resp["payload"]["disconnectedSessionCount"], 1);
    viewer.expect_close(4401).await;

    // Caller stays admitted, and the new password admits.
    owner.send(json!({ "type": "ping" })).await;
    owner.next_of_type("pong").await;
    let mut by_password = Client::connect(&daemon.url).await;
    by_password
        .send(json!({
            "type": "hello",
            "auth": { "kind": "password", "password": "corrupt-config-password" },
        }))
        .await;
    let resp = by_password.next().await;
    assert_eq!(resp["message"]["payload"]["passwordConfigured"], true);

    by_password.close().await;
    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn bearer_header_and_subprotocol_admit() {
    let daemon = start_daemon().await;
    let token = local_credential(&daemon.home);

    // Authorization: Bearer <local credential>, hello without auth.
    let mut client =
        Client::connect_with_headers(&daemon.url, &[("authorization", format!("Bearer {token}"))])
            .await;
    client
        .send(json!({ "type": "hello", "clientId": "bearer" }))
        .await;
    let resp = client.next().await;
    assert_eq!(resp["message"]["payload"]["status"], "server_info");
    assert_eq!(resp["message"]["payload"]["localCredentialAuth"], true);
    client.close().await;

    // paseo.bearer.<token> subprotocol.
    let mut client = Client::connect_with_headers(
        &daemon.url,
        &[("sec-websocket-protocol", format!("paseo.bearer.{token}"))],
    )
    .await;
    client
        .send(json!({ "type": "hello", "clientId": "bearer2" }))
        .await;
    let resp = client.next().await;
    assert_eq!(resp["message"]["payload"]["status"], "server_info");
    client.close().await;

    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn malformed_hello_closes_invalid_hello_without_bearer_fallback() {
    let daemon = start_daemon().await;
    let token = local_credential(&daemon.home);

    // A valid upgrade bearer must not admit a hello whose known
    // fields are wrong-typed: no default-hello fallback.
    for hello in [
        json!({ "type": "hello", "clientId": 123 }),
        json!({ "type": "hello", "protocolVersion": "1" }),
        json!({ "type": "hello", "sessionPermissions": "daemon.read" }),
        json!({ "type": "hello", "sessionPermissions": [123] }),
    ] {
        let mut client = Client::connect_with_headers(
            &daemon.url,
            &[("authorization", format!("Bearer {token}"))],
        )
        .await;
        client.send(hello).await;
        client.expect_close(4002).await;
    }

    // An evolvable client learns the reason before the close.
    let mut client =
        Client::connect_with_headers(&daemon.url, &[("authorization", format!("Bearer {token}"))])
            .await;
    client
        .send(json!({
            "type": "hello",
            "clientId": 123,
            "capabilities": ["evolvable_hello_rejection"],
        }))
        .await;
    let rejected = client.next().await;
    assert_eq!(rejected["type"], "hello.rejected", "{rejected}");
    assert_eq!(rejected["reason"], "invalid_hello", "{rejected}");
    client.expect_close(4002).await;

    // Unknown keys stay ignored: a well-typed hello with an
    // extra field still admits on the bearer.
    let mut client =
        Client::connect_with_headers(&daemon.url, &[("authorization", format!("Bearer {token}"))])
            .await;
    client
        .send(json!({
            "type": "hello",
            "clientId": "bearer-extra",
            "futureField": { "nested": true },
        }))
        .await;
    let resp = client.next().await;
    assert_eq!(resp["message"]["payload"]["status"], "server_info");
    client.close().await;

    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn daemon_array_bounds_reject_oversized_inputs() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;

    // timeline.set_subscription: 1025 entries (all duplicates of
    // one agent, so the session cap alone would not trip) is
    // invalid_request; 1024 entries answers one result per entry.
    client
        .send(json!({
            "type": "agent.timeline.set_subscription.request",
            "requestId": "bounds-subs-over",
            "subscriptions": (0..1025)
                .map(|_| json!({ "agentId": "bounds-agent", "cursor": null }))
                .collect::<Vec<_>>(),
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    client
        .send(json!({
            "type": "agent.timeline.set_subscription.request",
            "requestId": "bounds-subs-at",
            "subscriptions": (0..1024)
                .map(|_| json!({ "agentId": "bounds-agent", "cursor": null }))
                .collect::<Vec<_>>(),
        }))
        .await;
    let resp = client
        .next_of_type("agent.timeline.set_subscription.response")
        .await;
    assert_eq!(resp["payload"]["results"].as_array().unwrap().len(), 1024);

    // workspace.labels.set: 1025 names is invalid_request before
    // any catalog/workspace lookup; 1024 names reaches the core
    // (unknown workspace), proving the boundary.
    client
        .send(json!({
            "type": "workspace.labels.set.request",
            "requestId": "bounds-labels-over",
            "workspaceId": "no-such-workspace",
            "labels": (0..1025).map(|i| format!("label-{i}")).collect::<Vec<_>>(),
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    assert!(
        err["error"]["message"].as_str().unwrap().contains("1024"),
        "{err}"
    );
    client
        .send(json!({
            "type": "workspace.labels.set.request",
            "requestId": "bounds-labels-at",
            "workspaceId": "no-such-workspace",
            "labels": (0..1024).map(|i| format!("label-{i}")).collect::<Vec<_>>(),
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_ne!(err["error"]["code"], "invalid_request", "{err}");

    // pairing.create: 65 permission entries is invalid_request;
    // 64 entries (duplicates collapse) still mints.
    client
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "bounds-pairing-over",
            "permissions": (0..65).map(|_| "daemon.read").collect::<Vec<_>>(),
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    client
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "bounds-pairing-at",
            "permissions": (0..64).map(|_| "daemon.read").collect::<Vec<_>>(),
        }))
        .await;
    let created = client
        .next_of_type("daemon.auth.pairing.create.response")
        .await;
    assert_eq!(created["payload"]["permissions"], json!(["daemon.read"]));

    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn non_loopback_bind_policy() {
    async fn try_bind(
        configure: impl FnOnce(&mut DaemonConfig),
    ) -> Result<(), agents_daemon::DaemonStartupError> {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let mut config = DaemonConfig {
            host: "0.0.0.0".to_string(),
            port: 0,
            ..Default::default()
        };
        configure(&mut config);
        let daemon = Daemon::new(core, config);
        daemon.bind().await.map(|_| ())
    }

    // Auth disabled + non-loopback: refused.
    assert!(try_bind(|c| c.auth_required = false).await.is_err());
    // Auth enabled but nothing a remote client could authenticate with.
    assert!(try_bind(|_| {}).await.is_err());
    // Password configured: allowed.
    assert!(try_bind(|c| c.password = Some("test-password".into()))
        .await
        .is_ok());
}

#[tokio::test]
async fn local_credential_file_mode_and_removed_on_shutdown() {
    let daemon = start_daemon().await;
    let path = daemon.home.path().join("local-credential");
    assert!(path.exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
    assert!(!path.exists(), "local-credential removed on shutdown");
}

#[tokio::test]
async fn unsafe_disable_auth_admits_owner_on_loopback() {
    let daemon = start_daemon_with(|config| config.auth_required = false).await;
    let mut client = Client::connect(&daemon.url).await;
    // No hello needed in the unsafe legacy mode.
    client
        .send(json!({ "type": "agent.list.request", "requestId": "r1" }))
        .await;
    let list = client.next_of_type("agent.list.response").await;
    assert_eq!(list["payload"]["agents"], json!([]));
    client.close().await;
    let _ = daemon.shutdown.send(());
}

async fn mint_pairing_code(client: &mut Client) -> String {
    client
        .send(json!({
            "type": "daemon.auth.pairing.create.request",
            "requestId": "r-mint-bound",
        }))
        .await;
    let created = client
        .next_of_type("daemon.auth.pairing.create.response")
        .await;
    created["payload"]["code"].as_str().unwrap().to_string()
}

async fn redeem_pairing_code(url: &str, code: &str) -> Value {
    let mut guest = Client::connect(url).await;
    guest
        .send(json!({
            "type": "daemon.auth.pairing.redeem.request",
            "requestId": "r-redeem-bound",
            "code": code,
        }))
        .await;
    let frame = guest.next().await;
    guest.close().await;
    frame
}

#[tokio::test]
async fn rpc_invitation_binding_dies_on_auth_enable_and_restart_cli_survives() {
    // Mint in the unsafe auth-disabled mode (no hello: the
    // socket starts admitted as owner), plus a CLI code.
    let daemon = start_daemon_with(|config| config.auth_required = false).await;
    let mut client = Client::connect(&daemon.url).await;
    let none_code = mint_pairing_code(&mut client).await;
    client.close().await;
    let cli_code = AuthManager::new(daemon.home.path().to_path_buf(), None)
        .create_invitation(&agents_daemon::auth::owner_permissions(), None, 600, None)
        .unwrap()
        .code;
    let TestDaemon {
        shutdown,
        home,
        serve,
        ..
    } = daemon;
    let _ = shutdown.send(());
    serve.await.expect("serve task");

    // Restart with auth enabled over the same home: the
    // none-bound code refuses, the CLI code still redeems.
    let daemon = start_daemon_in_existing_home(home, |_| {}).await;
    let frame = redeem_pairing_code(&daemon.url, &none_code).await;
    assert_eq!(frame["type"], "rpc_error", "{frame}");
    assert_eq!(frame["error"]["code"], "invalid_credential", "{frame}");
    let frame = redeem_pairing_code(&daemon.url, &cli_code).await;
    assert_eq!(
        frame["type"], "daemon.auth.pairing.redeem.response",
        "{frame}"
    );
    // A local-credential session mints a code bound to this
    // run's token.
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;
    let local_code = mint_pairing_code(&mut owner).await;
    owner.close().await;
    let TestDaemon {
        shutdown,
        home,
        serve,
        ..
    } = daemon;
    let _ = shutdown.send(());
    serve.await.expect("serve task");

    // Restart rewrites the local credential: the code dies.
    let daemon = start_daemon_in_existing_home(home, |_| {}).await;
    let frame = redeem_pairing_code(&daemon.url, &local_code).await;
    assert_eq!(frame["type"], "rpc_error", "{frame}");
    assert_eq!(frame["error"]["code"], "invalid_credential", "{frame}");
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn password_bound_invitation_dies_on_external_rotation() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;
    owner
        .send(json!({
            "type": "daemon.auth.password.set.request",
            "requestId": "r-set-bound",
            "password": "first-test-password",
        }))
        .await;
    owner
        .next_of_type("daemon.auth.password.set.response")
        .await;
    // Password session mints; an external (CLI) rotation then
    // moves the epoch under it.
    let mut by_password = Client::connect(&daemon.url).await;
    by_password
        .send(json!({
            "type": "hello",
            "auth": { "kind": "password", "password": "first-test-password" },
        }))
        .await;
    let resp = by_password.next().await;
    assert_eq!(resp["type"], "session", "{resp}");
    let stale_code = mint_pairing_code(&mut by_password).await;
    by_password.close().await;
    AuthManager::new(daemon.home.path().to_path_buf(), None)
        .set_password_hash(Some(
            AuthManager::hash_password("second-test-password").unwrap(),
        ))
        .unwrap();
    let frame = redeem_pairing_code(&daemon.url, &stale_code).await;
    assert_eq!(frame["type"], "rpc_error", "{frame}");
    assert_eq!(frame["error"]["code"], "invalid_credential", "{frame}");
    // A code minted under the new password redeems.
    let mut by_new_password = Client::connect(&daemon.url).await;
    by_new_password
        .send(json!({
            "type": "hello",
            "auth": { "kind": "password", "password": "second-test-password" },
        }))
        .await;
    let resp = by_new_password.next().await;
    assert_eq!(resp["type"], "session", "{resp}");
    let fresh_code = mint_pairing_code(&mut by_new_password).await;
    by_new_password.close().await;
    let frame = redeem_pairing_code(&daemon.url, &fresh_code).await;
    assert_eq!(
        frame["type"], "daemon.auth.pairing.redeem.response",
        "{frame}"
    );
    owner.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn host_origin_gate_blocks_rebinding_and_foreign_browser() {
    // Unsafe mode: a foreign page must not get an owner session,
    // neither via a rebound Host nor via direct-IP + foreign Origin
    // (the Host allowlist accepts IP literals by design).
    let daemon = start_daemon_with(|config| config.auth_required = false).await;
    for headers in [
        vec![
            ("host", "evil.example:6767".to_string()),
            ("origin", "http://evil.example".to_string()),
        ],
        vec![
            ("host", "127.0.0.1:6767".to_string()),
            ("origin", "https://evil.example".to_string()),
        ],
        vec![("host", "evil.example:6767".to_string())],
        vec![
            ("host", "127.0.0.1:6767".to_string()),
            ("origin", "null".to_string()),
        ],
    ] {
        let status = Client::try_connect_with_headers(&daemon.url, &headers)
            .await
            .err()
            .expect("upgrade rejected");
        assert_eq!(status, 403, "headers {headers:?}");
    }
    // Loopback origin and no-origin native clients still admitted.
    for headers in [
        vec![
            ("host", "127.0.0.1:6767".to_string()),
            ("origin", "http://localhost:5173".to_string()),
        ],
        vec![("host", "foo.localhost:6767".to_string())],
    ] {
        let mut client = Client::try_connect_with_headers(&daemon.url, &headers)
            .await
            .unwrap_or_else(|status| panic!("upgrade admitted, got {status}"));
        client
            .send(json!({ "type": "agent.list.request", "requestId": "r1" }))
            .await;
        let list = client.next_of_type("agent.list.response").await;
        assert_eq!(list["payload"]["agents"], json!([]));
        client.close().await;
    }
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");

    // Auth mode: Host gate applies; configured hostname patterns and
    // origin allowlist are honored.
    let daemon = start_daemon_with(|config| {
        config.hostnames = Some(json!([".example.com"]));
        config.allowed_origins = Some(vec!["https://app.example.com".to_string()]);
    })
    .await;
    let status =
        Client::try_connect_with_headers(&daemon.url, &[("host", "evil.other:6767".to_string())])
            .await
            .err()
            .expect("unknown host rejected in auth mode");
    assert_eq!(status, 403);
    let status = Client::try_connect_with_headers(
        &daemon.url,
        &[
            ("host", "127.0.0.1:6767".to_string()),
            ("origin", "https://evil.example".to_string()),
        ],
    )
    .await
    .err()
    .expect("unlisted origin rejected when allowlist configured");
    assert_eq!(status, 403);
    for headers in [
        vec![("host", "foo.example.com:6767".to_string())],
        vec![
            ("host", "127.0.0.1:6767".to_string()),
            ("origin", "https://app.example.com".to_string()),
        ],
        vec![
            ("host", "127.0.0.1:6767".to_string()),
            ("origin", "http://127.0.0.1:5173".to_string()),
        ],
    ] {
        let mut client = Client::try_connect_with_headers(&daemon.url, &headers)
            .await
            .unwrap_or_else(|status| panic!("upgrade admitted, got {status}"));
        client.close().await;
    }
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn plugin_runtime_rpc_list_call_and_permission_gate() {
    // Any-language plugin: Python stdlib echo, configured in config.json.
    let home = tempfile::tempdir().expect("temp home");
    let plugin_dir = home.path().join("echo-plugin");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::write(
        plugin_dir.join("paseo-plugin.json"),
        json!({
            "id": "echo-plugin",
            "command": ["python3", "plugin.py"],
            "permissions": ["workspace.read"]
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("plugin.py"),
        r#"
import json, sys
def send(o):
    sys.stdout.write(json.dumps(o) + "\n"); sys.stdout.flush()
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "shutdown":
        break
    if msg.get("method") == "initialize":
        send({"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":1,"capabilities":["tools"],"tools":[{"name":"echo","description":"echo","requiredPermissions":["workspace.read"]}],"hooks":[]}})
    elif msg.get("method") == "plugin.tool.call":
        send({"jsonrpc":"2.0","id":msg["id"],"result":{"echo":msg["params"]["arguments"]}})
"#,
    )
    .unwrap();
    std::fs::write(
        home.path().join("config.json"),
        json!({
            "version": 1,
            "pluginsEnabled": true,
            "plugins": {
                "echo-plugin": {
                    "source": "directory",
                    "path": plugin_dir.display().to_string(),
                    "enabled": true,
                    "permissions": ["workspace.read"]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core,
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");

    let mut owner = Client::connect(&url).await;
    let info = hello_local(&mut owner, &home).await;
    assert_eq!(info["features"]["pluginRuntime"], true);
    owner
        .send(json!({ "type": "plugin.list.request", "requestId": "p1" }))
        .await;
    let list = owner.next_of_type("plugin.list.response").await;
    assert_eq!(list["payload"]["plugins"][0]["id"], "echo-plugin");
    assert_eq!(list["payload"]["plugins"][0]["status"], "running");
    owner
        .send(json!({
            "type": "plugin.tool.call.request",
            "requestId": "p2",
            "pluginId": "echo-plugin",
            "tool": "echo",
            "arguments": { "hello": "world" }
        }))
        .await;
    let called = owner.next_of_type("plugin.tool.call.response").await;
    assert_eq!(called["payload"]["result"]["echo"]["hello"], "world");

    // Viewer (daemon.read + workspace.read) may list but not call:
    // tool execution requires daemon.manage.
    let (token, _, _) =
        pair_via_rpc(&mut owner, &url, json!(["daemon.read", "workspace.read"])).await;
    let mut viewer = Client::connect(&url).await;
    hello_credential(&mut viewer, &token).await;
    viewer
        .send(json!({
            "type": "plugin.tool.call.request",
            "requestId": "p3",
            "pluginId": "echo-plugin",
            "tool": "echo",
            "arguments": {}
        }))
        .await;
    let denied = viewer.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    viewer.close().await;
    owner.close().await;
    let _ = shutdown_tx.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn slow_plugin_hook_does_not_delay_client_fanout() {
    // Plugin declares agent.state and blocks inside the hook
    // on a gate file. Client event fan-out must not await
    // it: the agent.update / stream frames for a run arrive
    // while the hook is provably still blocked on the
    // bounded hook worker (started marker present, finished
    // marker absent, release file not yet created). A fixed
    // hook sleep raced CI load both ways: fan-out slower
    // than the assertion bound on a healthy daemon, or the
    // hook finishing before the frames were read. The gate
    // auto-releases after 25s, below the 30s plugin request
    // timeout, so a fan-out that did await the hook still
    // cannot produce a frame before the finished marker.
    let home = tempfile::tempdir().expect("temp home");
    let plugin_dir = home.path().join("slow-hook-plugin");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::write(
        plugin_dir.join("paseo-plugin.json"),
        json!({
            "id": "slow-hook-plugin",
            "command": ["python3", "plugin.py"],
            "permissions": ["workspace.read"]
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("plugin.py"),
        r#"
import json, os, sys, time
def send(o):
    sys.stdout.write(json.dumps(o) + "\n"); sys.stdout.flush()
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "shutdown":
        break
    if msg.get("method") == "initialize":
        send({"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":1,"capabilities":["hooks"],"tools":[],"hooks":["agent.state"]}})
    elif msg.get("method") == "plugin.hook.invoke":
        open("hook-started", "w").write("1")
        deadline = time.time() + 25
        while not os.path.exists("hook-release") and time.time() < deadline:
            time.sleep(0.025)
        open("hook-finished", "w").write("1")
        send({"jsonrpc":"2.0","id":msg["id"],"result":{}})
"#,
    )
    .unwrap();
    std::fs::write(
        home.path().join("config.json"),
        json!({
            "version": 1,
            "pluginsEnabled": true,
            "plugins": {
                "slow-hook-plugin": {
                    "source": "directory",
                    "path": plugin_dir.display().to_string(),
                    "enabled": true,
                    "permissions": ["workspace.read"]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core,
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");

    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "r-create",
            "provider": "mock",
            "cwd": home.path().to_string_lossy(),
            "title": "slow hook agent",
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();
    client
        .send(json!({
            "type": "agent.subscribe.request",
            "requestId": "r-sub",
            "agentId": agent_id,
        }))
        .await;
    client.next_of_type("agent.subscribe.response").await;

    // The create's agent.state hook is in flight and
    // gate-blocked before the run is even sent.
    wait_for_file(&plugin_dir.join("hook-started"), "plugin hook invoked").await;
    assert!(
        !plugin_dir.join("hook-finished").exists(),
        "hook finished before the run; gate did not hold"
    );
    client
        .send(json!({
            "type": "agent.run.request",
            "requestId": "r-run",
            "agentId": agent_id,
            "prompt": "hello",
        }))
        .await;
    // First fan-out frame for the run arrives while the
    // hook is still gate-blocked: fan-out did not await it.
    loop {
        let v = client.next().await;
        match v.get("type").and_then(|t| t.as_str()) {
            Some("agent.update") | Some("agent.stream.update") => break,
            _ => continue,
        }
    }
    assert!(
        !plugin_dir.join("hook-finished").exists(),
        "client fan-out awaited the gate-held hook"
    );
    // Release the gate: the hook completes, proving it was
    // the gate (not a skipped/dead hook) holding it.
    std::fs::write(plugin_dir.join("hook-release"), "1").unwrap();
    wait_for_file(&plugin_dir.join("hook-finished"), "plugin hook released").await;
    client.close().await;
    let _ = shutdown_tx.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn skills_rpc_status_save_and_permission_gate() {
    let home = tempfile::tempdir().expect("temp home");
    let user = tempfile::tempdir().expect("temp user home");
    let source = tempfile::tempdir().expect("temp skills source");
    for name in ["alpha", "beta"] {
        let dir = source.path().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("SKILL.md"), format!("# {name}\n")).unwrap();
    }
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core,
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            skills_source: Some(source.path().to_path_buf()),
            skills_user_home: Some(user.path().to_path_buf()),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");
    let mut owner = Client::connect(&url).await;
    let info = hello_local(&mut owner, &home).await;
    assert_eq!(info["features"]["skills"], true);
    owner
        .send(json!({ "type": "agent.skills.get_status.request", "requestId": "s1" }))
        .await;
    let status = owner.next_of_type("agent.skills.get_status.response").await;
    assert_eq!(status["payload"]["available"], json!(["alpha", "beta"]));
    owner
        .send(json!({
            "type": "agent.skills.save_selection.request",
            "requestId": "s2",
            "selection": { "mode": "custom", "skills": ["alpha"] },
            "confirm": true
        }))
        .await;
    let saved = owner
        .next_of_type("agent.skills.save_selection.response")
        .await;
    assert_eq!(saved["payload"]["installed"], json!(["alpha"]));
    assert!(user.path().join(".agents/skills/alpha/SKILL.md").exists());

    let (token, _, _) =
        pair_via_rpc(&mut owner, &url, json!(["daemon.read", "workspace.read"])).await;
    let mut viewer = Client::connect(&url).await;
    hello_credential(&mut viewer, &token).await;
    viewer
        .send(json!({ "type": "agent.skills.get_status.request", "requestId": "s3" }))
        .await;
    viewer
        .next_of_type("agent.skills.get_status.response")
        .await;
    viewer
        .send(json!({
            "type": "agent.skills.save_selection.request",
            "requestId": "s4",
            "selection": { "mode": "all" },
            "confirm": true
        }))
        .await;
    let denied = viewer.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    viewer.close().await;
    owner.close().await;
    let _ = shutdown_tx.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn host_registry_rpc_and_persistent_identity() {
    let daemon = start_daemon_with(|config| config.server_id = String::new()).await;
    let mut owner = Client::connect(&daemon.url).await;
    let info = hello_local(&mut owner, &daemon.home).await;
    assert_eq!(info["features"]["hostRegistry"], true);
    let server_id = info["serverId"].as_str().unwrap().to_string();
    assert!(!server_id.is_empty());
    owner
        .send(json!({
            "type": "host.add.request",
            "requestId": "h1",
            "sourceKey": "desk",
            "label": "Desk",
            "url": "ws://127.0.0.1:6767",
            "credential": "test-credential"
        }))
        .await;
    let added = owner.next_of_type("host.add.response").await;
    assert_eq!(added["payload"]["host"]["status"], "registered");
    assert_eq!(added["payload"]["host"]["hasCredential"], true);
    assert!(
        !added.to_string().contains("test-credential"),
        "credential leaked in RPC response"
    );
    owner
        .send(json!({ "type": "host.list.request", "requestId": "h2" }))
        .await;
    let list = owner.next_of_type("host.list.response").await;
    assert_eq!(list["payload"]["hosts"].as_array().unwrap().len(), 1);
    assert_eq!(list["payload"]["selfServerId"], server_id);
    owner.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
    // Identity persists in the core home across restarts.
    let persisted = std::fs::read_to_string(daemon.home.path().join("server-id")).unwrap();
    assert_eq!(persisted.trim(), server_id);
    assert!(daemon.home.path().join("hosts.json").exists());
}

/// A label and a schedule a secondary process creates list
/// on the daemon's next `workspace.labels.list` /
/// `schedule.list` — no agent/workspace list (the old
/// refresh trigger) and no schedule tick in between.
#[tokio::test]
async fn secondary_label_and_schedule_visible_on_list_rpcs() {
    use agents_core::{ScheduleCadence, ScheduleTarget, StartMode};
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;
    // Prime both fingerprints on the empty state.
    owner
        .send(json!({ "type": "workspace.labels.list.request", "requestId": "sl1" }))
        .await;
    let listed = owner.next_of_type("workspace.labels.list.response").await;
    assert_eq!(listed["payload"]["labels"], json!([]), "{listed}");
    owner
        .send(json!({ "type": "schedule.list.request", "requestId": "sl2" }))
        .await;
    let listed = owner.next_of_type("schedule.list.response").await;
    assert_eq!(listed["payload"]["schedules"], json!([]), "{listed}");

    // Secondary core over the same home, like the CLI/MCP.
    let secondary = AgentsCore::new(CoreConfig::new(daemon.home.path().to_path_buf()));
    secondary
        .start_with_mode(StartMode::Secondary)
        .await
        .unwrap();
    secondary
        .create_workspace_label("Secondary", "violet")
        .await
        .unwrap();
    let schedule = secondary
        .create_schedule(
            "secondary schedule".to_string(),
            ScheduleCadence::Every {
                every_ms: 3_600_000,
            },
            ScheduleTarget::NewAgent {
                provider: "mock".to_string(),
                cwd: daemon.home.path().to_string_lossy().into_owned(),
                model: None,
                mode_id: None,
                provider_options: None,
                thinking_option_id: None,
                title: None,
                feature_values: None,
                system_prompt: None,
                mcp_servers: None,
            },
        )
        .await
        .unwrap();
    secondary.stop().await.unwrap();

    owner
        .send(json!({ "type": "workspace.labels.list.request", "requestId": "sl3" }))
        .await;
    let listed = owner.next_of_type("workspace.labels.list.response").await;
    assert_eq!(
        listed["payload"]["labels"][0]["name"], "Secondary",
        "secondary label must list without an agent/workspace list first: {listed}"
    );
    owner
        .send(json!({ "type": "schedule.list.request", "requestId": "sl4" }))
        .await;
    let listed = owner.next_of_type("schedule.list.response").await;
    assert_eq!(
        listed["payload"]["schedules"][0]["id"], schedule.id,
        "secondary schedule must list without waiting for a tick: {listed}"
    );
    owner.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn host_link_probe_and_forwarded_agent_list() {
    // Destination daemon B.
    let dest = start_daemon_with(|c| c.server_id = "dest-server".to_string()).await;
    let dest_credential = local_credential(&dest.home);
    // Caller daemon A registers B with B's local credential.
    let caller = start_daemon_with(|c| c.server_id = "caller-server".to_string()).await;
    let mut owner = Client::connect(&caller.url).await;
    hello_local(&mut owner, &caller.home).await;
    owner
        .send(json!({
            "type": "host.add.request",
            "requestId": "hl1",
            "sourceKey": "dest",
            "url": dest.url,
            "credential": dest_credential,
            "authKind": "localCredential"
        }))
        .await;
    let added = owner.next_of_type("host.add.response").await;
    let registration_id = added["payload"]["host"]["registrationId"]
        .as_str()
        .unwrap()
        .to_string();
    owner
        .send(json!({
            "type": "host.probe.request",
            "requestId": "hl2",
            "registrationId": registration_id
        }))
        .await;
    let probe = owner.next_of_type("host.probe.response").await;
    assert_eq!(probe["payload"]["status"], "connected");
    assert_eq!(probe["payload"]["serverId"], "dest-server");
    owner
        .send(json!({
            "type": "host.call.request",
            "requestId": "hl3",
            "registrationId": registration_id,
            "rpc": "agent.list",
            "params": {}
        }))
        .await;
    let called = owner.next_of_type("host.call.response").await;
    assert_eq!(called["payload"]["result"]["agents"], json!([]));
    // Non-allowlisted RPCs (second hop) are refused locally.
    owner
        .send(json!({
            "type": "host.call.request",
            "requestId": "hl4",
            "registrationId": registration_id,
            "rpc": "host.list",
            "params": {}
        }))
        .await;
    let denied = owner.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "host_error");
    // Non-object params are malformed, never dropped with
    // the bare RPC forwarded.
    owner
        .send(json!({
            "type": "host.call.request",
            "requestId": "hl5",
            "registrationId": registration_id,
            "rpc": "agent.list",
            "params": "not-an-object"
        }))
        .await;
    let denied = owner.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "invalid_request", "{denied}");
    owner.close().await;
    let _ = caller.shutdown.send(());
    let _ = dest.shutdown.send(());
}

#[tokio::test]
async fn provider_list_catalog_rpc() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    let info = hello_local(&mut client, &daemon.home).await;
    assert_eq!(info["features"]["providerCatalog"], true);
    client
        .send(json!({ "type": "provider.list.request", "requestId": "p1" }))
        .await;
    let list = client.next_of_type("provider.list.response").await;
    let providers = list["payload"]["providers"].as_array().unwrap();
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0]["provider"], "mock");
    assert_eq!(providers[0]["available"], true);
    assert_eq!(providers[0]["runnable"], true);
    assert_eq!(providers[0]["models"][0]["id"], "mock-1");
    assert!(providers[0]["modes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["id"] == "plan"));
    // Single-provider narrowing + unknown/disabled id.
    client
        .send(json!({
            "type": "provider.list.request",
            "requestId": "p2",
            "providerId": "mock",
        }))
        .await;
    let one = client.next_of_type("provider.list.response").await;
    assert_eq!(one["payload"]["providers"].as_array().unwrap().len(), 1);
    client
        .send(json!({
            "type": "provider.list.request",
            "requestId": "p3",
            "providerId": "no-such-provider",
        }))
        .await;
    let denied = client.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "provider_unavailable");
    client.close().await;
}

#[tokio::test]
async fn workspace_list_and_create_rpc() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    client
        .send(json!({ "type": "workspace.list.request", "requestId": "w1" }))
        .await;
    let list = client.next_of_type("workspace.list.response").await;
    assert_eq!(list["payload"]["workspaces"], json!([]));
    // No projectId: the daemon opens the project rooted at cwd,
    // which is the shape a routed caller from another host sends.
    let cwd = daemon.home.path().to_string_lossy().into_owned();
    client
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "w2",
            "cwd": cwd,
        }))
        .await;
    let created = client.next_of_type("workspace.create.response").await;
    assert!(!created["payload"]["workspace"]["workspaceId"]
        .as_str()
        .unwrap()
        .is_empty());
    assert_eq!(created["payload"]["workspace"]["cwd"], cwd);
    // Relative cwd (dogfood39 `workspace create .` shape) is
    // stored canonical absolute, never ".".
    client
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "w2rel",
            "cwd": ".",
        }))
        .await;
    let rel = client.next_of_type("workspace.create.response").await;
    let rel_cwd = rel["payload"]["workspace"]["cwd"].as_str().unwrap();
    assert_ne!(rel_cwd, ".");
    assert!(std::path::Path::new(rel_cwd).is_absolute(), "{rel_cwd}");
    client
        .send(json!({ "type": "workspace.list.request", "requestId": "w3" }))
        .await;
    let list = client.next_of_type("workspace.list.response").await;
    assert_eq!(list["payload"]["workspaces"].as_array().unwrap().len(), 2);
    // background workspace: persisted, hidden by default,
    // visible with includeBackground; non-bool is rejected.
    client
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "wbg1",
            "cwd": cwd,
            "background": true,
        }))
        .await;
    let bg = client.next_of_type("workspace.create.response").await;
    assert_eq!(bg["payload"]["workspace"]["background"], true);
    client
        .send(json!({ "type": "workspace.list.request", "requestId": "wbg2" }))
        .await;
    let list = client.next_of_type("workspace.list.response").await;
    assert_eq!(list["payload"]["workspaces"].as_array().unwrap().len(), 2);
    client
        .send(json!({
            "type": "workspace.list.request",
            "requestId": "wbg3",
            "includeBackground": true,
        }))
        .await;
    let list = client.next_of_type("workspace.list.response").await;
    assert_eq!(list["payload"]["workspaces"].as_array().unwrap().len(), 3);
    client
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "wbg4",
            "cwd": cwd,
            "background": "yes",
        }))
        .await;
    let denied = client.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "invalid_request");
    // workspace.title.set: owner (workspace.manage) titles, a
    // hub.execute-only principal titles without workspace.manage
    // (docs/hub.md), a read-only principal is denied, and
    // title:null clears back to displayName.
    let wid = created["payload"]["workspace"]["workspaceId"]
        .as_str()
        .unwrap()
        .to_string();
    client
        .send(json!({
            "type": "workspace.title.set.request",
            "requestId": "wt1",
            "workspaceId": wid,
            "title": "  Release work  ",
        }))
        .await;
    let titled = client.next_of_type("workspace.title.set.response").await;
    assert_eq!(titled["payload"]["workspace"]["title"], "Release work");
    let (hub_token, _, _) = pair_via_rpc(&mut client, &daemon.url, json!(["hub.execute"])).await;
    let mut hub = Client::connect(&daemon.url).await;
    let info = hello_credential(&mut hub, &hub_token).await;
    assert_eq!(info["features"]["workspaceTitleSet"], true);
    hub.send(json!({
        "type": "workspace.title.set.request",
        "requestId": "wt2",
        "workspaceId": wid,
        "title": "Hub titled",
    }))
    .await;
    let titled = hub.next_of_type("workspace.title.set.response").await;
    assert_eq!(titled["payload"]["workspace"]["title"], "Hub titled");
    hub.close().await;
    let (ro_token, _, _) = pair_via_rpc(&mut client, &daemon.url, json!(["workspace.read"])).await;
    let mut ro = Client::connect(&daemon.url).await;
    hello_credential(&mut ro, &ro_token).await;
    ro.send(json!({
        "type": "workspace.title.set.request",
        "requestId": "wt3",
        "workspaceId": wid,
        "title": "Nope",
    }))
    .await;
    let denied = ro.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    ro.close().await;
    client
        .send(json!({
            "type": "workspace.title.set.request",
            "requestId": "wt4",
            "workspaceId": wid,
            "title": null,
        }))
        .await;
    let cleared = client.next_of_type("workspace.title.set.response").await;
    assert!(
        cleared["payload"]["workspace"].get("title").is_none()
            || cleared["payload"]["workspace"]["title"].is_null()
    );
    // Missing title field is malformed, not a silent clear.
    client
        .send(json!({
            "type": "workspace.title.set.request",
            "requestId": "wt5",
            "workspaceId": wid,
        }))
        .await;
    let bad = client.next_of_type("rpc_error").await;
    assert_eq!(bad["error"]["code"], "invalid_request");
    // Blank title is malformed too; only null clears.
    client
        .send(json!({
            "type": "workspace.title.set.request",
            "requestId": "wt6",
            "workspaceId": wid,
            "title": "   ",
        }))
        .await;
    let bad = client.next_of_type("rpc_error").await;
    assert_eq!(bad["error"]["code"], "invalid_request");
    client
        .send(json!({
            "type": "workspace.title.set.request",
            "requestId": "wt7",
            "workspaceId": "no-such-workspace",
            "title": "Ghost",
        }))
        .await;
    let bad = client.next_of_type("rpc_error").await;
    assert_eq!(bad["error"]["code"], "workspace_not_found");
    // workspace.metadata.update: replace-whole-object under
    // workspace.manage; non-object and unknown id are errors.
    client
        .send(json!({
            "type": "workspace.metadata.update.request",
            "requestId": "wm1",
            "workspaceId": wid,
            "metadata": { "owner": "plugin-x" },
        }))
        .await;
    let updated = client
        .next_of_type("workspace.metadata.update.response")
        .await;
    assert_eq!(
        updated["payload"]["workspace"]["metadata"],
        json!({ "owner": "plugin-x" })
    );
    client
        .send(json!({
            "type": "workspace.metadata.update.request",
            "requestId": "wm2",
            "workspaceId": wid,
            "metadata": "nope",
        }))
        .await;
    let bad = client.next_of_type("rpc_error").await;
    assert_eq!(bad["error"]["code"], "invalid_request");
    // workspace.pin.set: workspace.manage only — the hub.execute
    // principal that could title is denied, as is read-only.
    // Feature flags advertise pin + labels.
    let (manage_token, _, _) =
        pair_via_rpc(&mut client, &daemon.url, json!(["workspace.manage"])).await;
    let mut manager = Client::connect(&daemon.url).await;
    let info = hello_credential(&mut manager, &manage_token).await;
    assert_eq!(info["features"]["workspacePinSet"], true);
    assert_eq!(info["features"]["workspaceLabels"], true);
    manager
        .send(json!({
            "type": "workspace.pin.set.request",
            "requestId": "wp1",
            "workspaceId": wid,
            "pinned": true,
        }))
        .await;
    let pinned = manager.next_of_type("workspace.pin.set.response").await;
    assert!(pinned["payload"]["workspace"]["pinnedAt"].is_string());
    let mut hub2 = Client::connect(&daemon.url).await;
    hello_credential(&mut hub2, &hub_token).await;
    hub2.send(json!({
        "type": "workspace.pin.set.request",
        "requestId": "wp2",
        "workspaceId": wid,
        "pinned": false,
    }))
    .await;
    let denied = hub2.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    hub2.close().await;
    let mut ro2 = Client::connect(&daemon.url).await;
    hello_credential(&mut ro2, &ro_token).await;
    ro2.send(json!({
        "type": "workspace.pin.set.request",
        "requestId": "wp3",
        "workspaceId": wid,
        "pinned": false,
    }))
    .await;
    let denied = ro2.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    // Unpin restores the explicit null; a non-boolean is malformed.
    manager
        .send(json!({
            "type": "workspace.pin.set.request",
            "requestId": "wp4",
            "workspaceId": wid,
            "pinned": false,
        }))
        .await;
    let unpinned = manager.next_of_type("workspace.pin.set.response").await;
    assert!(unpinned["payload"]["workspace"]["pinnedAt"].is_null());
    manager
        .send(json!({
            "type": "workspace.pin.set.request",
            "requestId": "wp5",
            "workspaceId": wid,
            "pinned": "yes",
        }))
        .await;
    let bad = manager.next_of_type("rpc_error").await;
    assert_eq!(bad["error"]["code"], "invalid_request");
    // Label catalog: create normalizes, duplicate names are
    // case-insensitively refused, list is readable read-only,
    // mutations need workspace.manage.
    manager
        .send(json!({
            "type": "workspace.labels.create.request",
            "requestId": "wl1",
            "name": "  Needs   Review ",
            "color": "VIOLET",
        }))
        .await;
    let created_label = manager
        .next_of_type("workspace.labels.create.response")
        .await;
    assert_eq!(created_label["payload"]["label"]["name"], "Needs Review");
    assert_eq!(created_label["payload"]["label"]["color"], "violet");
    manager
        .send(json!({
            "type": "workspace.labels.create.request",
            "requestId": "wl2",
            "name": "needs review",
            "color": "sky",
        }))
        .await;
    let dup = manager.next_of_type("rpc_error").await;
    assert_eq!(dup["error"]["code"], "workspace_label_already_exists");
    ro2.send(json!({
        "type": "workspace.labels.list.request",
        "requestId": "wl3",
    }))
    .await;
    let listed = ro2.next_of_type("workspace.labels.list.response").await;
    assert_eq!(listed["payload"]["labels"][0]["name"], "Needs Review");
    assert_eq!(listed["payload"]["colors"].as_array().unwrap().len(), 10);
    ro2.send(json!({
        "type": "workspace.labels.create.request",
        "requestId": "wl4",
        "name": "Nope",
        "color": "red",
    }))
    .await;
    let denied = ro2.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    ro2.close().await;
    // Assignment stores catalog display names; unknown refused.
    manager
        .send(json!({
            "type": "workspace.labels.set.request",
            "requestId": "wl5",
            "workspaceId": wid,
            "labels": ["needs review"],
        }))
        .await;
    let assigned = manager.next_of_type("workspace.labels.set.response").await;
    assert_eq!(
        assigned["payload"]["workspace"]["labels"],
        json!(["Needs Review"])
    );
    manager
        .send(json!({
            "type": "workspace.labels.set.request",
            "requestId": "wl6",
            "workspaceId": wid,
            "labels": ["ghost"],
        }))
        .await;
    let bad = manager.next_of_type("rpc_error").await;
    assert_eq!(bad["error"]["code"], "workspace_label_not_found");
    // Rename rewrites the assignment in the same commit.
    manager
        .send(json!({
            "type": "workspace.labels.update.request",
            "requestId": "wl7",
            "name": "Needs Review",
            "newName": "Ready",
            "color": "emerald",
        }))
        .await;
    let renamed = manager
        .next_of_type("workspace.labels.update.response")
        .await;
    assert_eq!(renamed["payload"]["label"]["name"], "Ready");
    client
        .send(json!({ "type": "workspace.list.request", "requestId": "wl8" }))
        .await;
    let list = client.next_of_type("workspace.list.response").await;
    let row = list["payload"]["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["workspaceId"] == wid)
        .unwrap();
    assert_eq!(row["labels"], json!(["Ready"]));
    // Delete strips the assignment.
    manager
        .send(json!({
            "type": "workspace.labels.delete.request",
            "requestId": "wl9",
            "name": "ready",
        }))
        .await;
    let deleted = manager
        .next_of_type("workspace.labels.delete.response")
        .await;
    assert_eq!(deleted["payload"]["labels"], json!([]));
    client
        .send(json!({ "type": "workspace.list.request", "requestId": "wl10" }))
        .await;
    let list = client.next_of_type("workspace.list.response").await;
    let row = list["payload"]["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["workspaceId"] == wid)
        .unwrap();
    assert!(row.get("labels").is_none());
    manager.close().await;
    // WorkspaceGit status by workspaceId and by cwd (routed shape);
    // the daemon home is not a git repository.
    let workspace_id = created["payload"]["workspace"]["workspaceId"]
        .as_str()
        .unwrap()
        .to_string();
    client
        .send(json!({
            "type": "workspace.git.status.request",
            "requestId": "w4",
            "workspaceId": workspace_id,
        }))
        .await;
    let status = client.next_of_type("workspace.git.status.response").await;
    assert_eq!(status["payload"]["status"]["isGitRepository"], false);
    assert_eq!(status["payload"]["status"]["workspaceId"], workspace_id);
    client
        .send(json!({
            "type": "workspace.git.status.request",
            "requestId": "w5",
            "cwd": cwd,
        }))
        .await;
    let status = client.next_of_type("workspace.git.status.response").await;
    assert_eq!(status["payload"]["status"]["cwd"], cwd);
    client
        .send(json!({
            "type": "workspace.git.status.request",
            "requestId": "w6",
            "workspaceId": "no-such-workspace",
        }))
        .await;
    let denied = client.next_of_type("rpc_error").await;
    // Unknown workspace keeps the not-found taxonomy.
    assert_eq!(denied["error"]["code"], "workspace_not_found");
    // Bare native-worktree fields are invalid, not dropped:
    // action without worktree+slug, slug without worktree.
    for (request_id, body) in [
        (
            "w7",
            json!({ "cwd": cwd, "kind": "directory", "action": "checkout" }),
        ),
        (
            "w8",
            json!({ "cwd": cwd, "kind": "worktree", "action": "branch-off" }),
        ),
        (
            "w9",
            json!({ "cwd": cwd, "kind": "directory", "worktreeSlug": "feat" }),
        ),
    ] {
        let mut message = json!({
            "type": "workspace.create.request",
            "requestId": request_id,
        });
        message
            .as_object_mut()
            .unwrap()
            .extend(body.as_object().unwrap().clone());
        client.send(message).await;
        let denied = client.next_of_type("rpc_error").await;
        assert_eq!(
            denied["error"]["code"], "invalid_request",
            "{request_id}: {denied}"
        );
    }
    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn workspace_forge_web_published_on_list_and_git_status_not_persisted() {
    let daemon = start_daemon().await;
    // Real git repo whose origin is the GitHub cloud SSH host;
    // the single-segment path keeps the reference lookup out of
    // this wiring test (host derivation only).
    let repo = tempfile::tempdir().expect("temp repo");
    std::fs::write(repo.path().join("tracked.txt"), "one\n").unwrap();
    for args in [
        vec!["init", "-b", "main"],
        vec!["remote", "add", "origin", "git@ssh.github.com:onlyone.git"],
        vec!["add", "tracked.txt"],
        vec![
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-m",
            "init",
        ],
    ] {
        let status = std::process::Command::new("git")
            .args(&args)
            .current_dir(repo.path())
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }
    let cwd = repo.path().to_string_lossy().into_owned();
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    client
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "fw1",
            "cwd": cwd,
        }))
        .await;
    let created = client.next_of_type("workspace.create.response").await;
    let workspace_id = created["payload"]["workspace"]["workspaceId"]
        .as_str()
        .unwrap()
        .to_string();

    client
        .send(json!({ "type": "workspace.list.request", "requestId": "fw2" }))
        .await;
    let list = client.next_of_type("workspace.list.response").await;
    let descriptor = &list["payload"]["workspaces"][0];
    assert_eq!(descriptor["forgeWeb"]["host"], "github.com", "{descriptor}");
    assert!(descriptor["forgeWeb"].get("referenceRepository").is_none());

    client
        .send(json!({
            "type": "workspace.git.status.request",
            "requestId": "fw3",
            "workspaceId": workspace_id,
        }))
        .await;
    let status = client.next_of_type("workspace.git.status.response").await;
    assert_eq!(
        status["payload"]["status"]["forgeWeb"]["host"],
        "github.com"
    );

    // Derived, not persisted: the registry record has no forgeWeb.
    let persisted =
        std::fs::read_to_string(daemon.home.path().join("projects").join("workspaces.json"))
            .unwrap();
    assert!(!persisted.contains("forgeWeb"), "{persisted}");
    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn workspace_create_routes_through_plugin_worktree_manager() {
    let home = tempfile::tempdir().expect("temp home");
    let plugin_dir = home.path().join("wt-plugin");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::write(
        plugin_dir.join("paseo-plugin.json"),
        json!({
            "id": "wt-plugin",
            "command": ["python3", "plugin.py"],
            "permissions": ["workspace.write"]
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("plugin.py"),
        r#"
import json, os, sys
def send(o):
    sys.stdout.write(json.dumps(o) + "\n"); sys.stdout.flush()
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "shutdown":
        break
    if msg.get("method") == "initialize":
        send({"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":1,"capabilities":["worktree"],"tools":[],"hooks":[],"worktreeManager":{"hasRemove":True,"hasRestore":False,"requiredPermissions":["workspace.write"]}}})
    elif msg.get("method") == "plugin.worktree.create":
        req = msg["params"]["request"]
        os.makedirs(req["cwd"] + "-wt", exist_ok=True)
        send({"jsonrpc":"2.0","id":msg["id"],"result":{"worktreeRoot":req["cwd"] + "-wt","slug":req.get("worktreeSlug")}})
"#,
    )
    .unwrap();
    std::fs::write(
        home.path().join("config.json"),
        json!({
            "version": 1,
            "pluginsEnabled": true,
            "plugins": {
                "wt-plugin": {
                    "source": "directory",
                    "path": plugin_dir.display().to_string(),
                    "enabled": true,
                    "permissions": ["workspace.write"]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core,
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");
    let mut owner = Client::connect(&url).await;
    hello_local(&mut owner, &home).await;

    let cwd = home.path().join("repo").to_string_lossy().into_owned();
    // Naming a manager without kind=worktree is invalid, and an
    // unknown manager fails without creating a workspace record.
    owner
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "wt0",
            "cwd": cwd,
            "worktreeManagerPluginId": "wt-plugin",
        }))
        .await;
    let denied = owner.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "invalid_request");
    owner
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "wt1",
            "cwd": cwd,
            "kind": "worktree",
            "worktreeManagerPluginId": "nope-plugin",
        }))
        .await;
    let denied = owner.next_of_type("rpc_error").await;
    // Unknown manager plugin keeps the not-found taxonomy.
    assert_eq!(denied["error"]["code"], "plugin_not_found");
    // Neither refusal persisted a project (validation and
    // manager checks run before find-or-create).
    let projects_file = home.path().join("projects").join("projects.json");
    let projects_text = std::fs::read_to_string(&projects_file).unwrap_or_default();
    assert!(
        !projects_text.contains(&cwd),
        "orphan project persisted: {projects_text}"
    );
    // A bogus projectId refuses before the manager cuts a
    // worktree (previously the check ran in the record write,
    // after the plugin worktree existed).
    owner
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "wt1b",
            "cwd": cwd,
            "kind": "worktree",
            "worktreeManagerPluginId": "wt-plugin",
            "projectId": "proj-does-not-exist",
        }))
        .await;
    let denied = owner.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "project_not_found", "{denied}");
    assert!(
        !std::path::Path::new(&format!("{cwd}-wt")).exists(),
        "plugin worktree orphaned by bogus projectId"
    );
    // An invalid native slug refuses before a project is
    // persisted for its cwd.
    let cwd2 = home.path().join("repo2").to_string_lossy().into_owned();
    owner
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "wt1c",
            "cwd": cwd2,
            "kind": "worktree",
            "worktreeSlug": "Not A Slug!",
        }))
        .await;
    let denied = owner.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "invalid_request", "{denied}");
    let projects_text = std::fs::read_to_string(&projects_file).unwrap_or_default();
    assert!(
        !projects_text.contains(&cwd2),
        "orphan project persisted for invalid slug: {projects_text}"
    );

    // Conflicting top-level vs nested worktreeRequest fields
    // and blank slug/ref refuse before the manager runs or a
    // project persists (nested-wins was silent).
    for (request_id, extra) in [
        (
            "wt-conflict-slug",
            json!({ "worktreeSlug": "feature-x",
                    "worktreeRequest": { "worktreeSlug": "other" } }),
        ),
        (
            "wt-conflict-cwd",
            json!({ "worktreeRequest": { "cwd": "/elsewhere" } }),
        ),
        ("wt-blank-slug", json!({ "worktreeSlug": "  " })),
        (
            "wt-blank-nested-ref",
            json!({ "worktreeRequest": { "refName": " " } }),
        ),
    ] {
        let mut frame = json!({
            "type": "workspace.create.request",
            "requestId": request_id,
            "cwd": cwd,
            "kind": "worktree",
            "worktreeManagerPluginId": "wt-plugin",
        });
        frame
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        owner.send(frame).await;
        let denied = owner.next_of_type("rpc_error").await;
        assert_eq!(denied["error"]["code"], "invalid_request", "{denied}");
        assert_eq!(denied["requestId"], request_id);
    }
    assert!(
        !std::path::Path::new(&format!("{cwd}-wt")).exists(),
        "manager ran for a refused duplicate/blank request"
    );

    owner
        .send(json!({
            "type": "workspace.create.request",
            "requestId": "wt2",
            "cwd": cwd,
            "kind": "worktree",
            "worktreeManagerPluginId": "wt-plugin",
            "worktreeSlug": "feature-x",
        }))
        .await;
    let created = owner.next_of_type("workspace.create.response").await;
    let workspace = &created["payload"]["workspace"];
    assert_eq!(workspace["cwd"], format!("{cwd}-wt"));
    assert_eq!(workspace["worktreeRoot"], format!("{cwd}-wt"));
    assert_eq!(workspace["kind"], "worktree");
    assert_eq!(
        workspace["metadata"]["worktreeManagerPluginId"],
        "wt-plugin"
    );
    assert_eq!(created["payload"]["worktree"]["slug"], "feature-x");
    assert_eq!(created["payload"]["worktree"]["pluginId"], "wt-plugin");

    owner
        .send(json!({ "type": "workspace.list.request", "requestId": "wt3" }))
        .await;
    let list = owner.next_of_type("workspace.list.response").await;
    assert_eq!(list["payload"]["workspaces"].as_array().unwrap().len(), 1);
    owner.close().await;
    let _ = shutdown_tx.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn agent_prompt_acknowledges_acceptance() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    // Definitely-unsent prompt: unknown agent errors before acceptance.
    client
        .send(json!({
            "type": "agent.prompt.request",
            "requestId": "p0",
            "agentId": "agt_missing",
            "prompt": "hi",
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "agent_not_found");
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "p1",
            "provider": "mock",
            "cwd": daemon.home.path().to_string_lossy(),
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    client
        .send(json!({
            "type": "agent.prompt.request",
            "requestId": "p2",
            "agentId": agent_id,
            "prompt": "hello ack",
        }))
        .await;
    let ack = client.next_of_type("agent.prompt.response").await;
    assert_eq!(ack["payload"]["accepted"], true);
    assert_eq!(ack["payload"]["agentId"], agent_id);
    // prompt/message are exactly-one (MCP switch parity):
    // both present never silently drops one, a supplied blank
    // alias never falls back, null is absent.
    for (request_id, extra) in [
        ("p-both", json!({ "prompt": "x", "message": "y" })),
        ("p-both-equal", json!({ "prompt": "x", "message": "x" })),
        ("p-blank-prompt", json!({ "prompt": "  ", "message": "y" })),
        ("p-blank-message", json!({ "message": "" })),
    ] {
        let mut frame = json!({
            "type": "agent.prompt.request",
            "requestId": request_id,
            "agentId": agent_id,
        });
        frame
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        client.send(frame).await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "invalid_request", "{err}");
        assert_eq!(err["requestId"], request_id);
    }
    client
        .send(json!({
            "type": "agent.prompt.request",
            "requestId": "p-alias",
            "agentId": agent_id,
            "prompt": null,
            "message": "via alias",
        }))
        .await;
    let ack = client.next_of_type("agent.prompt.response").await;
    assert_eq!(ack["payload"]["accepted"], true, "{ack}");
    // Forge `state` is consumed by no forge RPC: refuse it
    // instead of validating then dropping it.
    client
        .send(json!({
            "type": "forge.github.pull_request.request",
            "requestId": "f-state",
            "repo": "owner/repo",
            "number": 1,
            "state": "open",
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    assert!(
        err["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("'state'")),
        "{err}"
    );
    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn plugin_notification_dispatch_dedupe_and_fanout() {
    let home = tempfile::tempdir().expect("temp home");
    let plugin_dir = home.path().join("notify-plugin");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::write(
        plugin_dir.join("paseo-plugin.json"),
        json!({
            "id": "notify-plugin",
            "command": ["python3", "plugin.py"],
            "permissions": ["daemon.manage"]
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("plugin.py"),
        r#"
import json, sys
def send(o):
    sys.stdout.write(json.dumps(o) + "\n"); sys.stdout.flush()
def host_call(method, params):
    send({"jsonrpc":"2.0","id":900,"method":method,"params":params})
    return json.loads(sys.stdin.readline())
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "shutdown":
        break
    if msg.get("method") == "initialize":
        send({"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":1,"capabilities":["tools"],"tools":[{"name":"notify","description":"notify","requiredPermissions":["daemon.manage"]}],"hooks":[]}})
    elif msg.get("method") == "plugin.tool.call":
        first = host_call("host.notification.send", {"title":"Build done","body":"ok","dedupeKey":"build-1"})
        second = host_call("host.notification.send", {"title":"Build done","body":"ok","dedupeKey":"build-1"})
        send({"jsonrpc":"2.0","id":msg["id"],"result":{"first":first.get("result"),"second":second.get("result")}})
"#,
    )
    .unwrap();
    std::fs::write(
        home.path().join("config.json"),
        json!({
            "version": 1,
            "pluginsEnabled": true,
            "plugins": {
                "notify-plugin": {
                    "source": "directory",
                    "path": plugin_dir.display().to_string(),
                    "enabled": true,
                    "permissions": ["daemon.manage"]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core,
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");
    let mut owner = Client::connect(&url).await;
    hello_local(&mut owner, &home).await;
    owner
        .send(json!({
            "type": "plugin.tool.call.request",
            "requestId": "n1",
            "pluginId": "notify-plugin",
            "tool": "notify",
            "arguments": {}
        }))
        .await;
    // The notification frame fans out to the admitted owner session;
    // the tool response carries both dispatch results.
    let mut notification = None;
    let mut called = None;
    for _ in 0..10 {
        let frame = owner.next().await;
        match frame.get("type").and_then(|t| t.as_str()) {
            Some("plugin.notification") => notification = Some(frame),
            Some("plugin.tool.call.response") => {
                called = Some(frame);
                break;
            }
            _ => {}
        }
    }
    let notification = notification.expect("plugin.notification frame");
    assert_eq!(notification["payload"]["title"], "Build done");
    assert_eq!(notification["payload"]["pluginId"], "notify-plugin");
    let called = called.expect("tool call response");
    assert_eq!(called["payload"]["result"]["first"]["status"], "sent");
    assert_eq!(called["payload"]["result"]["first"]["delivered"], 1);
    assert_eq!(
        called["payload"]["result"]["second"]["status"],
        "deduplicated"
    );
    owner.close().await;
    let _ = shutdown_tx.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn virtual_channel_admission_attenuates_and_grant_change_closes() {
    // Destination-side multiplexing (issue #3): one physical link
    // admits isolated virtual sessions whose grants are the physical
    // principal's attenuated by the envelope. A read-only channel
    // cannot write even though the physical session is the owner;
    // changing the channel's grants closes it instead of re-scoping.
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    let info = hello_local(&mut owner, &daemon.home).await;
    assert_eq!(info["features"]["hostMultiplexing"], true);
    assert_eq!(info["features"]["connectedHosts"], true);

    // Admit a read-only channel (envelope without a message).
    owner
        .send(json!({
            "type": "session",
            "channelId": "scope-a",
            "sessionPermissions": ["workspace.read", "daemon.read"],
        }))
        .await;
    let admitted = owner.next().await;
    assert_eq!(admitted["channelId"], "scope-a", "frame: {admitted}");
    assert_eq!(admitted["admitted"], true);
    assert_eq!(
        admitted["permissions"],
        json!(["daemon.read", "workspace.read"])
    );

    // Read RPC inside the channel succeeds, reply wrapped.
    owner
        .send(json!({
            "type": "session",
            "channelId": "scope-a",
            "message": { "type": "agent.list.request", "requestId": "c1" },
        }))
        .await;
    let listed = owner.next().await;
    assert_eq!(listed["channelId"], "scope-a", "frame: {listed}");
    assert_eq!(listed["message"]["type"], "agent.list.response");
    assert_eq!(listed["message"]["requestId"], "c1");

    // Write RPC inside the read-only channel is denied by the
    // channel grants, not the physical owner's.
    owner
        .send(json!({
            "type": "session",
            "channelId": "scope-a",
            "message": {
                "type": "workspace.create.request",
                "requestId": "c2",
                "cwd": "/tmp",
            },
        }))
        .await;
    let denied = owner.next().await;
    assert_eq!(denied["channelId"], "scope-a", "frame: {denied}");
    assert_eq!(denied["message"]["type"], "rpc_error");
    assert_eq!(denied["message"]["error"]["code"], "permission_denied");

    // A second channel with write grants is isolated from the first.
    owner
        .send(json!({
            "type": "session",
            "channelId": "scope-b",
            "sessionPermissions": ["workspace.read", "workspace.write"],
            "message": { "type": "agent.list.request", "requestId": "c3" },
        }))
        .await;
    let listed_b = owner.next().await;
    assert_eq!(listed_b["channelId"], "scope-b", "frame: {listed_b}");
    assert_eq!(listed_b["message"]["type"], "agent.list.response");

    // Changing scope-a's grants closes it; the next envelope
    // re-admits with the new authority.
    owner
        .send(json!({
            "type": "session",
            "channelId": "scope-a",
            "sessionPermissions": ["workspace.read", "workspace.write"],
            "message": { "type": "agent.list.request", "requestId": "c4" },
        }))
        .await;
    let closed = owner.next().await;
    assert_eq!(closed["channelId"], "scope-a", "frame: {closed}");
    assert_eq!(closed["closed"], true);
    assert_eq!(closed["reason"], "grants_changed");
    owner
        .send(json!({
            "type": "session",
            "channelId": "scope-a",
            "sessionPermissions": ["workspace.read", "workspace.write"],
            "message": { "type": "agent.list.request", "requestId": "c5" },
        }))
        .await;
    let readmitted = owner.next().await;
    assert_eq!(readmitted["message"]["type"], "agent.list.response");
    assert_eq!(readmitted["message"]["requestId"], "c5");

    // Explicit close releases the channel.
    owner
        .send(json!({ "type": "session", "channelId": "scope-a", "close": true }))
        .await;
    let released = owner.next().await;
    assert_eq!(released["closed"], true);

    owner.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn rehello_attenuation_closes_wide_channel_and_bare_envelope_is_denied() {
    // Re-hello with narrower sessionPermissions closes virtual
    // channels whose grants are not a subset of the new set
    // (closed/grants_changed), keeps subset channels, and a
    // later bare envelope on the closed channel re-admits
    // under the attenuated authority — its write is denied,
    // not exercised under the stale wider grants.
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;

    for (channel_id, permissions) in [
        ("wide", json!(["workspace.read", "workspace.write"])),
        ("narrow", json!(["workspace.read"])),
    ] {
        owner
            .send(json!({
                "type": "session",
                "channelId": channel_id,
                "sessionPermissions": permissions,
            }))
            .await;
        let admitted = owner.next().await;
        assert_eq!(admitted["admitted"], true, "frame: {admitted}");
    }

    // Attenuate the physical session to read-only.
    owner
        .send(json!({
            "type": "hello",
            "sessionPermissions": ["daemon.read", "workspace.read"],
        }))
        .await;
    let status = owner.next().await;
    assert_eq!(
        status["message"]["payload"]["permissions"],
        json!(["daemon.read", "workspace.read"]),
        "frame: {status}"
    );
    let closed = owner.next().await;
    assert_eq!(closed["channelId"], "wide", "frame: {closed}");
    assert_eq!(closed["closed"], true);
    assert_eq!(closed["reason"], "grants_changed");

    // Bare envelope (no sessionPermissions) on the closed
    // channel: re-admits read-only, so the write is denied.
    owner
        .send(json!({
            "type": "session",
            "channelId": "wide",
            "message": {
                "type": "workspace.create.request",
                "requestId": "w1",
                "cwd": "/tmp",
            },
        }))
        .await;
    let denied = owner.next().await;
    assert_eq!(denied["channelId"], "wide", "frame: {denied}");
    assert_eq!(denied["message"]["type"], "rpc_error");
    assert_eq!(denied["message"]["error"]["code"], "permission_denied");

    // The subset channel stayed admitted and still reads.
    owner
        .send(json!({
            "type": "session",
            "channelId": "narrow",
            "message": { "type": "agent.list.request", "requestId": "n1" },
        }))
        .await;
    let listed = owner.next().await;
    assert_eq!(listed["channelId"], "narrow", "frame: {listed}");
    assert_eq!(listed["message"]["type"], "agent.list.response");

    owner.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn blank_initial_prompt_create_rejected_without_side_effect() {
    // agent.create with a blank initial prompt is
    // invalid_request and creates nothing; agent.run with a
    // blank prompt on a real agent is likewise invalid_request
    // (core InvalidConfig), not a turn.
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;

    owner
        .send(json!({
            "type": "agent.create.request",
            "requestId": "blank-create",
            "provider": "mock",
            "cwd": ".",
            "prompt": "   ",
        }))
        .await;
    let err = owner.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "frame: {err}");

    owner
        .send(json!({ "type": "agent.list.request", "requestId": "list-1" }))
        .await;
    let listed = owner.next_of_type("agent.list.response").await;
    assert_eq!(
        listed["payload"]["agents"].as_array().map(Vec::len),
        Some(0),
        "blank create left an agent behind: {listed}"
    );

    owner
        .send(json!({
            "type": "agent.create.request",
            "requestId": "create-1",
            "provider": "mock",
            "cwd": ".",
        }))
        .await;
    let created = owner.next_of_type("agent.create.response").await;
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();

    owner
        .send(json!({
            "type": "agent.run.request",
            "requestId": "blank-run",
            "agentId": agent_id,
            "prompt": "\n\t",
        }))
        .await;
    let err = owner.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "frame: {err}");

    owner.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn routed_producer_qualification_avoids_source_key_collision() {
    // docs/connected-hosts.md: a producer registering through a
    // routed (virtual-channel) session is qualified on B as
    // route:<B principal>:<A serverId>:<A producer>, percent-encoded.
    // A direct B consumer repeating the same source key is a
    // different producer, so both registrations coexist; the direct
    // session's server_info omits sourceId.
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    let info = hello_local(&mut owner, &daemon.home).await;
    assert!(info.get("sourceId").is_none(), "direct omit: {info}");

    // Routed channel admission reports the qualified identity.
    owner
        .send(json!({
            "type": "session",
            "channelId": "routed-a",
            "sessionPermissions": ["daemon.read", "tunnel.manage"],
            "originServerId": "srv:A",
            "originProducer": "agent:x",
        }))
        .await;
    let admitted = owner.next().await;
    assert_eq!(admitted["admitted"], true, "frame: {admitted}");
    assert_eq!(admitted["sourceId"], "route:local:srv%3AA:agent%3Ax");

    // server.info inside the channel carries sourceId separately
    // from the admission principal.
    owner
        .send(json!({
            "type": "session",
            "channelId": "routed-a",
            "message": { "type": "server.info.request", "requestId": "si1" },
        }))
        .await;
    let info_frame = owner.next().await;
    assert_eq!(
        info_frame["message"]["payload"]["sourceId"], "route:local:srv%3AA:agent%3Ax",
        "frame: {info_frame}"
    );

    // host.add inside the channel registers under the qualified
    // producer.
    owner
        .send(json!({
            "type": "session",
            "channelId": "routed-a",
            "message": {
                "type": "host.add.request",
                "requestId": "ra1",
                "sourceKey": "desk",
                "url": "ws://127.0.0.1:7001",
            },
        }))
        .await;
    let routed = owner.next().await;
    assert_eq!(
        routed["message"]["payload"]["host"]["producer"], "route:local:srv%3AA:agent%3Ax",
        "frame: {routed}"
    );
    let routed_id = routed["message"]["payload"]["host"]["registrationId"]
        .as_str()
        .unwrap()
        .to_string();

    // Direct add of the same source key with different input does
    // not collide with (or claim) the routed registration.
    owner
        .send(json!({
            "type": "host.add.request",
            "requestId": "da1",
            "sourceKey": "desk",
            "url": "ws://127.0.0.1:7002",
        }))
        .await;
    let direct = owner.next_of_type("host.add.response").await;
    assert_eq!(direct["payload"]["host"]["producer"], "local");
    assert_ne!(
        direct["payload"]["host"]["registrationId"]
            .as_str()
            .unwrap(),
        routed_id
    );

    // A second routed producer whose unencoded form would blur
    // into the first ("srv" + "A:agent:x") is distinct too.
    owner
        .send(json!({
            "type": "session",
            "channelId": "routed-b",
            "sessionPermissions": ["tunnel.manage"],
            "originServerId": "srv",
            "originProducer": "A:agent:x",
            "message": {
                "type": "host.add.request",
                "requestId": "rb1",
                "sourceKey": "desk",
                "url": "ws://127.0.0.1:7003",
            },
        }))
        .await;
    let second = owner.next().await;
    assert_eq!(
        second["message"]["payload"]["host"]["producer"], "route:local:srv:A%3Aagent%3Ax",
        "frame: {second}"
    );

    // Half an origin assertion is refused, never guessed.
    owner
        .send(json!({
            "type": "session",
            "channelId": "routed-c",
            "originProducer": "agent:x",
        }))
        .await;
    let refused = owner.next().await;
    assert_eq!(
        refused["error"]["code"], "invalid_channel",
        "frame: {refused}"
    );

    owner.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn channel_envelope_null_optionals_count_as_absent() {
    // A client that serializes unset optionals as null (as
    // hello.sessionPermissions and envelope close already
    // accept) must not be refused: sessionPermissions:null is
    // no attenuation, originServerId/originProducer both null
    // is no origin assertion. One null beside a value is
    // still half an assertion and refused.
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;

    // All three nulls plus a message: admitted and dispatched
    // under the physical grants, no sourceId.
    owner
        .send(json!({
            "type": "session",
            "channelId": "nulls-a",
            "sessionPermissions": null,
            "originServerId": null,
            "originProducer": null,
            "message": { "type": "server.info.request", "requestId": "n1" },
        }))
        .await;
    let info_frame = owner.next().await;
    assert_eq!(info_frame["channelId"], "nulls-a", "frame: {info_frame}");
    assert!(
        info_frame["message"]["payload"].is_object(),
        "frame: {info_frame}"
    );
    assert!(
        info_frame["message"]["payload"].get("sourceId").is_none(),
        "frame: {info_frame}"
    );

    // Bare admission with nulls reports admitted, no sourceId.
    owner
        .send(json!({
            "type": "session",
            "channelId": "nulls-b",
            "sessionPermissions": null,
            "originServerId": null,
            "originProducer": null,
        }))
        .await;
    let admitted = owner.next().await;
    assert_eq!(admitted["admitted"], true, "frame: {admitted}");
    assert!(admitted.get("sourceId").is_none(), "frame: {admitted}");

    // Half-null origin, either side: refused, never guessed.
    for envelope in [
        json!({
            "type": "session",
            "channelId": "nulls-c",
            "originServerId": "srv",
            "originProducer": null,
        }),
        json!({
            "type": "session",
            "channelId": "nulls-d",
            "originServerId": null,
            "originProducer": "agent:x",
        }),
    ] {
        owner.send(envelope).await;
        let refused = owner.next().await;
        assert_eq!(
            refused["error"]["code"], "invalid_channel",
            "frame: {refused}"
        );
    }

    owner.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn hello_capabilities_gate_background_visibility_and_agent_steer() {
    // Stored hello capabilities (docs/agent-lifecycle.md): without
    // `background_agents` an inclusive agent list still excludes
    // agent-level background agents; without
    // `agent_active_turn_behaviors` an agent sender's explicit
    // steer reads as queue (older clients send it for every
    // default agent send). A capable client gets both as sent.
    let home = tempfile::tempdir().expect("temp home");
    // Gate-held turn: a fixed run delay raced CI load — the
    // turn settled before the steer prompts were admitted, so
    // the old client's queue-behavior send dispatched instead
    // of queueing. The gate keeps the turn running until both
    // steers have been admitted.
    let gate = Arc::new(MockRunGate::new());
    let (url, shutdown, serve, _core) =
        start_daemon_in_home_mock(&home, MockClient::new().with_run_gate(gate.clone())).await;
    let mut old = Client::connect(&url).await;
    let info = hello_local(&mut old, &home).await;
    assert_eq!(info["features"]["projectedSubagentTimeline"], true);
    assert_eq!(info["features"]["canonicalSubmittedPrompts"], true);
    let agent_id = create_mock_agent(&mut old, &home).await;
    old.send(json!({
        "type": "agent.create.request",
        "requestId": "bg-create",
        "provider": "mock",
        "cwd": home.path().to_string_lossy(),
        "background": true,
    }))
    .await;
    let bg = old.next_of_type("agent.create.response").await;
    let bg_id = bg["payload"]["agent"]["id"].as_str().unwrap().to_string();
    assert_eq!(bg["payload"]["agent"]["background"], true, "{bg}");

    let list_ids = |frame: &Value| -> Vec<String> {
        frame["payload"]["agents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["id"].as_str().unwrap().to_string())
            .collect()
    };
    old.send(json!({
        "type": "agent.list.request",
        "requestId": "old-list",
        "includeBackground": true,
    }))
    .await;
    let listed = old.next_of_type("agent.list.response").await;
    assert!(list_ids(&listed).contains(&agent_id), "{listed}");
    assert!(
        !list_ids(&listed).contains(&bg_id),
        "old inclusive: {listed}"
    );

    let mut capable = Client::connect(&url).await;
    capable
        .send(json!({
            "type": "hello",
            "clientId": "capable-client",
            "capabilities": ["agent_active_turn_behaviors", "background_agents"],
            "auth": { "kind": "localCredential", "token": local_credential(&home) },
        }))
        .await;
    let greeted = capable.next().await;
    assert_eq!(greeted["message"]["payload"]["status"], "server_info");
    capable
        .send(json!({
            "type": "agent.list.request",
            "requestId": "cap-list",
            "includeBackground": true,
        }))
        .await;
    let listed = capable.next_of_type("agent.list.response").await;
    assert!(
        list_ids(&listed).contains(&bg_id),
        "capable inclusive: {listed}"
    );

    // Running turn, then agent-sender steer from each client.
    let first = prompt_frame(
        &mut old,
        json!({
            "type": "agent.prompt.request",
            "requestId": "cap-run",
            "agentId": agent_id,
            "prompt": "slow turn",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(first["payload"]["status"], "dispatched", "{first}");
    // Admission returns before the drain task opens the turn:
    // a steer admitted in that window still reads the agent as
    // idle and dispatches instead of queueing/steering. Wait
    // until the provider turn is claimed and gate-held.
    tokio::time::timeout(TIMEOUT, gate.wait_entered())
        .await
        .expect("mock turn reaches the gate");
    let old_steer = prompt_frame(
        &mut old,
        json!({
            "type": "agent.prompt.request",
            "requestId": "old-steer",
            "agentId": agent_id,
            "prompt": "old default send",
            "senderKind": "agent",
            "activeTurnBehavior": "steer",
        }),
    )
    .await;
    assert_eq!(old_steer["payload"]["behavior"], "queue", "{old_steer}");
    assert_eq!(old_steer["payload"]["status"], "queued", "{old_steer}");
    let capable_steer = prompt_frame(
        &mut capable,
        json!({
            "type": "agent.prompt.request",
            "requestId": "cap-steer",
            "agentId": agent_id,
            "prompt": "real steer",
            "senderKind": "agent",
            "activeTurnBehavior": "steer",
        }),
    )
    .await;
    assert_eq!(
        capable_steer["payload"]["behavior"], "steer",
        "{capable_steer}"
    );
    assert_eq!(
        capable_steer["payload"]["status"], "dispatched",
        "{capable_steer}"
    );

    gate.release();
    old.close().await;
    capable.close().await;
    let _ = shutdown.send(());
    serve.await.expect("serve task");
}

/// Loop 59 unit 7 (projectedSubagentTimeline): `agent.logs`
/// with `subagentId` returns the child scope's projected page
/// to sessions advertising the capability, refuses sessions
/// without it, and leaves root fetches unchanged.
#[tokio::test]
async fn agent_logs_subagent_id_capability_gated_child_page() {
    let home = tempfile::tempdir().expect("temp home");
    let (url, shutdown, serve, core) = start_daemon_in_home_mock(&home, MockClient::new()).await;
    let mut capable = Client::connect(&url).await;
    capable
        .send(json!({
            "type": "hello",
            "clientId": "child-capable",
            "capabilities": ["projected_subagent_timeline"],
            "auth": { "kind": "localCredential", "token": local_credential(&home) },
        }))
        .await;
    let greeted = capable.next().await;
    assert_eq!(greeted["message"]["payload"]["status"], "server_info");
    assert_eq!(
        greeted["message"]["payload"]["features"]["projectedSubagentTimeline"], true,
        "feature must advertise once the contract holds: {greeted}"
    );
    let agent_id = create_mock_agent(&mut capable, &home).await;

    // One root turn so the root scope exists.
    let ran = prompt_frame(
        &mut capable,
        json!({
            "type": "agent.prompt.request",
            "requestId": "child-root-run",
            "agentId": agent_id,
            "prompt": "root prompt",
        }),
    )
    .await;
    assert_eq!(ran["payload"]["status"], "dispatched", "{ran}");

    // `dispatched` only means the turn was admitted; the root
    // user row is appended by the turn task. Under CI load the
    // logs fetches below can run before that append lands and
    // the root page comes back without "root prompt" (the
    // child rows, seeded synchronously below, are already
    // there). Wait for the real settled state -- agent idle
    // with the root prompt row in the timeline -- before
    // seeding/fetching, instead of racing the turn task.
    let settle_deadline = Instant::now() + TIMEOUT;
    loop {
        let idle = core
            .snapshot(&agent_id)
            .map(|s| s.record.last_status == agents_core::AgentStatus::Idle)
            .unwrap_or(false);
        let root_row = core
            .fetch_timeline(&agent_id, 0, 200)
            .await
            .iter()
            .any(|row| {
                matches!(
                    &row.kind,
                    agents_core::TimelineKind::UserMessage { text, .. }
                        if text == "root prompt"
                )
            });
        if idle && root_row {
            break;
        }
        assert!(
            Instant::now() < settle_deadline,
            "root turn never settled with its user row"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Seed the child scope directly in the store (the
    // provider sidechain write path is covered core-side).
    {
        use agents_store::{SqliteStore, TimelineEntry, TimelineScope};
        let store = SqliteStore::open(&home.path().join("agents-core.db")).unwrap();
        let backend = store.timeline_backend();
        let child = TimelineScope::child(&agent_id, "child1");
        backend
            .set_child(
                &child,
                json!({"id":"child1","parentSubagentId":null,"provider":"claude","title":"kid","description":"d","status":"running","toolCallId":"spawn"}),
            )
            .unwrap();
        let entry = |item: Value| TimelineEntry {
            item,
            provider: None,
            timestamp: None,
            turn_id: Some("t-child".to_string()),
            provider_message_id: None,
            provider_prompt_text: None,
            rejected: false,
            turn_metrics: None,
        };
        backend
            .append(
                &child,
                &[
                    entry(json!({"type":"assistant_message","messageId":"c1","text":"child one"})),
                    entry(json!({"type":"assistant_message","messageId":"c2","text":"child two"})),
                ],
            )
            .unwrap();
    }

    // Capable session: child page only.
    capable
        .send(json!({
            "type": "agent.logs.request",
            "requestId": "child-logs",
            "agentId": agent_id,
            "subagentId": "child1",
            "direction": "tail",
            "limit": 100,
        }))
        .await;
    let page = capable.next_of_type("agent.logs.response").await;
    assert_eq!(page["payload"]["subagentId"], "child1", "{page}");
    let texts: Vec<&str> = page["payload"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["text"].as_str())
        .collect();
    assert_eq!(texts, vec!["child one", "child two"], "{page}");

    // Backward paging stays inside the child scope.
    capable
        .send(json!({
            "type": "agent.logs.request",
            "requestId": "child-logs-before",
            "agentId": agent_id,
            "subagentId": "child1",
            "direction": "before",
            "cursor": { "seq": page["payload"]["startSeq"] },
            "limit": 100,
        }))
        .await;
    let before = capable.next_of_type("agent.logs.response").await;
    assert_eq!(
        before["payload"]["items"].as_array().unwrap().len(),
        0,
        "{before}"
    );

    // Session without the capability: refusal, no child rows.
    let mut old = Client::connect(&url).await;
    hello_local(&mut old, &home).await;
    old.send(json!({
        "type": "agent.logs.request",
        "requestId": "child-logs-old",
        "agentId": agent_id,
        "subagentId": "child1",
    }))
    .await;
    let refused = loop {
        let frame = old.next().await;
        if frame["type"] == "rpc_error" || frame["type"] == "agent.logs.response" {
            break frame;
        }
    };
    assert_eq!(refused["type"], "rpc_error", "{refused}");
    assert_eq!(refused["error"]["code"], "capability_required", "{refused}");

    // Root fetch unchanged for both sessions.
    old.send(json!({
        "type": "agent.logs.request",
        "requestId": "root-logs",
        "agentId": agent_id,
    }))
    .await;
    let root = old.next_of_type("agent.logs.response").await;
    assert!(
        root["payload"].get("subagentId").is_none(),
        "root page must not claim a subagent: {root}"
    );
    let root_texts: Vec<&str> = root["payload"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["text"].as_str())
        .collect();
    assert!(
        root_texts.contains(&"root prompt") && !root_texts.contains(&"child one"),
        "{root}"
    );

    let _ = shutdown.send(());
    let _ = serve.await;
    core.stop().await.unwrap();
}

#[tokio::test]
async fn schedule_tick_fires_due_schedule_and_records_run() {
    use agents_core::{ScheduleCadence, ScheduleRunStatus, ScheduleTarget};
    let home = tempfile::tempdir().unwrap();
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.unwrap();
    let schedule = core
        .create_schedule(
            "scheduled hello".to_string(),
            ScheduleCadence::Every { every_ms: 1000 },
            ScheduleTarget::NewAgent {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                model: None,
                mode_id: None,
                provider_options: None,
                thinking_option_id: None,
                title: None,
                feature_values: None,
                system_prompt: None,
                mcp_servers: None,
            },
        )
        .await
        .unwrap();
    core.tick_schedules(schedule.created_at).await;
    assert!(core
        .get_schedule(&schedule.id)
        .await
        .unwrap()
        .runs
        .is_empty());
    core.tick_schedules(schedule.created_at + chrono::Duration::seconds(2))
        .await;
    let mut recorded = None;
    for _ in 0..50 {
        let s = core.get_schedule(&schedule.id).await.unwrap();
        if s.runs
            .first()
            .map(|r| r.status == ScheduleRunStatus::Succeeded)
            .unwrap_or(false)
        {
            recorded = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let recorded = recorded.expect("schedule run succeeded");
    assert_eq!(recorded.runs.len(), 1);
    assert!(recorded.runs[0].agent_id.is_some());
    assert!(recorded.last_run_at.is_some());
    core.tick_schedules(schedule.created_at + chrono::Duration::seconds(2))
        .await;
    assert_eq!(core.get_schedule(&schedule.id).await.unwrap().runs.len(), 1);
    core.stop().await.unwrap();
}

#[tokio::test]
async fn schedule_pause_resume_update_delete() {
    use agents_core::{ScheduleCadence, ScheduleStatus, ScheduleTarget, ScheduleUpdate};
    let home = tempfile::tempdir().unwrap();
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.unwrap();
    let schedule = core
        .create_schedule(
            "hello".to_string(),
            ScheduleCadence::Every { every_ms: 1000 },
            ScheduleTarget::NewAgent {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                model: None,
                mode_id: None,
                provider_options: None,
                thinking_option_id: None,
                title: None,
                feature_values: None,
                system_prompt: None,
                mcp_servers: None,
            },
        )
        .await
        .unwrap();
    let paused = core.pause_schedule(&schedule.id).await.unwrap();
    assert_eq!(paused.status, ScheduleStatus::Paused);
    assert!(paused.paused_at.is_some());
    core.tick_schedules(schedule.created_at + chrono::Duration::seconds(5))
        .await;
    assert!(core
        .get_schedule(&schedule.id)
        .await
        .unwrap()
        .runs
        .is_empty());
    let updated = core
        .update_schedule(
            &schedule.id,
            ScheduleUpdate {
                prompt: Some("updated".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.prompt, "updated");
    assert!(core
        .update_schedule(
            &schedule.id,
            ScheduleUpdate {
                cadence: Some(ScheduleCadence::Cron {
                    expression: "not cron".to_string(),
                    timezone: None,
                }),
                ..Default::default()
            },
        )
        .await
        .is_err());
    let resumed = core.resume_schedule(&schedule.id).await.unwrap();
    assert_eq!(resumed.status, ScheduleStatus::Active);
    assert!(resumed.paused_at.is_none());
    core.delete_schedule(&schedule.id).await.unwrap();
    assert!(core.get_schedule(&schedule.id).await.is_none());
    assert!(core.pause_schedule(&schedule.id).await.is_err());
    core.stop().await.unwrap();
}

/// Create a mock agent and run one turn; returns its id. The caller
/// is not subscribed, so no stream frames interleave.
async fn create_and_run(client: &mut Client, home: &tempfile::TempDir, prompt: &str) -> String {
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "r-fresh-create",
            "provider": "mock",
            "cwd": home.path().to_string_lossy(),
            "title": "freshness agent",
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();
    run_agent(client, &agent_id, prompt).await;
    agent_id
}

async fn run_agent(client: &mut Client, agent_id: &str, prompt: &str) {
    client
        .send(json!({
            "type": "agent.run.request",
            "requestId": "r-fresh-run",
            "agentId": agent_id,
            "prompt": prompt,
        }))
        .await;
    client.next_of_type("agent.run.response").await;
}

/// `agent.logs` cursor facts: (epoch, window.maxSeq, retirementCount).
async fn logs_cursor(client: &mut Client, agent_id: &str) -> (String, i64, i64) {
    client
        .send(json!({
            "type": "agent.logs.request",
            "requestId": "r-fresh-logs",
            "agentId": agent_id,
        }))
        .await;
    let logs = client.next_of_type("agent.logs.response").await;
    let payload = &logs["payload"];
    assert!(!payload["items"].as_array().unwrap().is_empty());
    let epoch = payload["epoch"].as_str().expect("logs epoch").to_string();
    let max_seq = payload["window"]["maxSeq"].as_i64().expect("window.maxSeq");
    assert!(payload["window"]["minSeq"].as_i64().unwrap() >= 1);
    assert_eq!(payload["window"]["nextSeq"].as_i64().unwrap(), max_seq + 1);
    let retirement_count = payload["retirementCount"]
        .as_i64()
        .expect("logs retirementCount");
    (epoch, max_seq, retirement_count)
}

async fn freshness(client: &mut Client, subscriptions: Value) -> Value {
    client
        .send(json!({
            "type": "agent.timeline.set_subscription.request",
            "requestId": "r-freshness",
            "subscriptions": subscriptions,
        }))
        .await;
    let resp = client
        .next_of_type("agent.timeline.set_subscription.response")
        .await;
    assert_eq!(resp["requestId"], "r-freshness");
    assert_eq!(resp["payload"]["requestId"], "r-freshness");
    resp["payload"]["results"].clone()
}

async fn logs_page(client: &mut Client, body: Value) -> Value {
    let mut body = body;
    body["type"] = json!("agent.logs.request");
    body["requestId"] = json!("r-logs-page");
    client.send(body).await;
    let resp = client.next_of_type("agent.logs.response").await;
    resp["payload"].clone()
}

#[tokio::test]
async fn agent_logs_fetch_wire_paging_stale_and_whole_turns() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    let info = hello_local(&mut client, &daemon.home).await;
    assert_eq!(info["features"]["wholeTurnTimeline"], true);
    let agent_id = create_and_run(&mut client, &daemon.home, "first turn").await;
    run_agent(&mut client, &agent_id, "second turn").await;

    // Tail page of 1: additive fetch fields + legacy items.
    let tail = logs_page(
        &mut client,
        json!({ "agentId": agent_id, "direction": "tail", "limit": 1 }),
    )
    .await;
    assert_eq!(tail["rows"].as_array().unwrap().len(), 1, "{tail}");
    assert_eq!(tail["items"].as_array().unwrap().len(), 1);
    assert_eq!(tail["hasOlder"], true, "{tail}");
    assert_eq!(tail["hasNewer"], false);
    assert_eq!(tail["reset"], false);
    assert_eq!(tail["gap"], false);
    let epoch = tail["epoch"].as_str().expect("epoch").to_string();
    let start_seq = tail["startSeq"].as_i64().expect("startSeq");
    assert_eq!(tail["endSeq"], tail["window"]["maxSeq"]);
    assert!(tail["window"]["minSeq"].as_i64().unwrap() >= 1);

    // Before-cursor paging walks older rows.
    let before = logs_page(
        &mut client,
        json!({
            "agentId": agent_id, "direction": "before", "limit": 2,
            "cursor": { "epoch": epoch, "seq": start_seq },
        }),
    )
    .await;
    let before_rows = before["rows"].as_array().unwrap();
    assert!(!before_rows.is_empty(), "{before}");
    assert!(before["endSeq"].as_i64().unwrap() < start_seq, "{before}");
    assert_eq!(before["hasNewer"], true);

    // After-cursor from the window start returns newer rows only.
    let min_seq = tail["window"]["minSeq"].as_i64().unwrap();
    let after = logs_page(
        &mut client,
        json!({
            "agentId": agent_id, "direction": "after", "limit": 100,
            "cursor": { "epoch": epoch, "seq": min_seq },
        }),
    )
    .await;
    assert!(after["startSeq"].as_i64().unwrap() > min_seq, "{after}");
    assert_eq!(after["hasNewer"], false);

    // Stale epoch cursor resets to the tail page.
    let stale = logs_page(
        &mut client,
        json!({
            "agentId": agent_id, "direction": "after", "limit": 2,
            "cursor": { "epoch": "not-the-epoch", "seq": min_seq },
        }),
    )
    .await;
    assert_eq!(stale["reset"], true, "{stale}");
    assert_eq!(stale["staleCursor"], true);
    assert_eq!(stale["epoch"], epoch);
    assert_eq!(stale["endSeq"], tail["window"]["maxSeq"]);

    // Gap: after-cursor past the head resets with gap set.
    let gap = logs_page(
        &mut client,
        json!({
            "agentId": agent_id, "direction": "after", "limit": 2,
            "cursor": { "epoch": epoch, "seq": 999_999 },
        }),
    )
    .await;
    assert_eq!(gap["reset"], true, "{gap}");
    assert_eq!(gap["gap"], true);

    // wholeTurns extends a 1-row tail to the whole last turn,
    // starting at its user message.
    let whole = logs_page(
        &mut client,
        json!({
            "agentId": agent_id, "direction": "tail", "limit": 1, "wholeTurns": true,
        }),
    )
    .await;
    let whole_rows = whole["rows"].as_array().unwrap();
    assert!(whole_rows.len() > 1, "whole turn extends: {whole}");
    assert_eq!(whole_rows[0]["item"]["type"], "user_message", "{whole}");
    assert_eq!(whole["items"].as_array().unwrap().len(), whole_rows.len());

    // Legacy afterSeq still pages forward.
    let legacy = logs_page(
        &mut client,
        json!({ "agentId": agent_id, "afterSeq": min_seq, "limit": 100 }),
    )
    .await;
    assert!(legacy["startSeq"].as_i64().unwrap() > min_seq, "{legacy}");
    assert_eq!(legacy["reset"], false);

    // Malformed direction is rejected, not silently tailed.
    client
        .send(json!({
            "type": "agent.logs.request", "requestId": "r-logs-bad",
            "agentId": agent_id, "direction": "sideways",
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");

    // Limit outside 1..=1000 is rejected, not clamped (same
    // bound as `agents logs --limit`); the cap itself works.
    for limit in [0, 1001] {
        client
            .send(json!({
                "type": "agent.logs.request", "requestId": format!("r-logs-limit-{limit}"),
                "agentId": agent_id, "limit": limit,
            }))
            .await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "invalid_request", "{err}");
        assert!(
            err["error"]["message"].as_str().unwrap().contains("1000"),
            "{err}"
        );
    }
    let capped = logs_page(
        &mut client,
        json!({ "agentId": agent_id, "direction": "tail", "limit": 1000 }),
    )
    .await;
    assert!(!capped["rows"].as_array().unwrap().is_empty(), "{capped}");

    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn timeline_freshness_current_behind_attach_and_validation() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    let info = hello_local(&mut client, &daemon.home).await;
    assert_eq!(info["features"]["timelineFreshnessCheck"], true);

    let agent_id = create_and_run(&mut client, &daemon.home, "freshness hello").await;
    let (epoch, seq, retirement_count) = logs_cursor(&mut client, &agent_id).await;
    assert!(seq >= 1);

    // At the head (live session loaded by the run): current, with the
    // agent row and the head facts.
    let results = freshness(
        &mut client,
        json!([{ "agentId": agent_id, "cursor": {
            "epoch": epoch, "seq": seq, "retirementCount": retirement_count,
        } }]),
    )
    .await;
    assert_eq!(results[0]["agentId"], agent_id);
    assert_eq!(results[0]["status"], "current", "{results}");
    assert_eq!(results[0]["epoch"], epoch);
    assert_eq!(results[0]["seq"], seq);
    assert_eq!(results[0]["retirementCount"], retirement_count);
    assert_eq!(results[0]["agent"]["id"], agent_id);

    // Stale seq, wrong epoch, wrong retirementCount, null cursor and
    // an unknown agent are all behind; only `current` carries `agent`.
    let results = freshness(
        &mut client,
        json!([
            { "agentId": agent_id, "cursor": { "epoch": epoch, "seq": seq - 1 } },
            { "agentId": agent_id, "cursor": { "epoch": "no-such-epoch", "seq": seq } },
            { "agentId": agent_id, "cursor": {
                "epoch": epoch, "seq": seq, "retirementCount": retirement_count + 1,
            } },
            { "agentId": agent_id, "cursor": null },
            { "agentId": "no-such-agent", "cursor": { "epoch": epoch, "seq": seq } },
        ]),
    )
    .await;
    for result in results.as_array().unwrap() {
        assert_eq!(result["status"], "behind", "{result}");
        assert!(result.get("agent").is_none(), "{result}");
    }
    assert_eq!(results[0]["epoch"], epoch);
    assert!(results[4].get("epoch").is_none(), "unknown: {}", results[4]);

    // Attach is real: a second client that only ran the freshness
    // check (null cursor) receives the next turn's stream.
    let mut watcher = Client::connect(&daemon.url).await;
    hello_local(&mut watcher, &daemon.home).await;
    let results = freshness(
        &mut watcher,
        json!([{ "agentId": agent_id, "cursor": null }]),
    )
    .await;
    assert_eq!(results[0]["status"], "behind");
    run_agent(&mut client, &agent_id, "second turn").await;
    let stream = watcher.next_of_type("agent.stream.update").await;
    assert_eq!(stream["payload"]["agentId"], agent_id);
    watcher.close().await;

    // Validation is atomic: one bad entry (or a batch past the
    // 1024-subscription cap) rejects the whole request and attaches
    // nothing, so the next turn streams nothing to this client.
    let mut rejected = Client::connect(&daemon.url).await;
    hello_local(&mut rejected, &daemon.home).await;
    for subscriptions in [
        json!([
            { "agentId": agent_id, "cursor": null },
            { "agentId": agent_id, "cursor": { "epoch": epoch, "seq": -1 } },
        ]),
        json!([{ "agentId": "x".repeat(257), "cursor": null }]),
        json!([{ "agentId": agent_id, "cursor": { "epoch": "e".repeat(257), "seq": 0 } }]),
        json!("not-an-array"),
        Value::Array(
            (0..1025)
                .map(|i| json!({ "agentId": format!("bulk-{i}"), "cursor": null }))
                .collect(),
        ),
    ] {
        rejected
            .send(json!({
                "type": "agent.timeline.set_subscription.request",
                "requestId": "r-freshness-bad",
                "subscriptions": subscriptions,
            }))
            .await;
        let err = rejected.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "invalid_request", "{err}");
        assert_eq!(err["requestId"], "r-freshness-bad");
    }
    run_agent(&mut client, &agent_id, "third turn").await;
    // Sentinel ordering, not a sleep: any stream fan-out
    // from the third turn was enqueued on this connection
    // during the turn, ahead of the server.info response
    // requested after it.
    rejected
        .send(json!({ "type": "server.info.request", "requestId": "r-after-bad" }))
        .await;
    loop {
        let frame = rejected.next().await;
        assert_ne!(
            frame["type"], "agent.stream.update",
            "rejected request attached a subscription: {frame}"
        );
        if frame["type"] == "server.info.response" {
            break;
        }
    }
    rejected.close().await;

    // Permission: daemon.read alone cannot attach or compare.
    let (token, _principal_id, _credential_id) =
        pair_via_rpc(&mut client, &daemon.url, json!(["daemon.read"])).await;
    let mut viewer = Client::connect(&daemon.url).await;
    hello_credential(&mut viewer, &token).await;
    viewer
        .send(json!({
            "type": "agent.timeline.set_subscription.request",
            "requestId": "r-freshness-denied",
            "subscriptions": [{ "agentId": agent_id, "cursor": null }],
        }))
        .await;
    let err = viewer.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "permission_denied", "{err}");
    viewer.close().await;

    client.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn timeline_freshness_restart_unloaded_is_behind() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    let agent_id = create_and_run(&mut client, &daemon.home, "before restart").await;
    let (epoch, seq, retirement_count) = logs_cursor(&mut client, &agent_id).await;
    client.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("first daemon stops");

    // Same home, fresh core: the durable head survives but no live
    // session is loaded, so the exact head cursor answers behind.
    let core = AgentsCore::new(CoreConfig::new(daemon.home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core restarts");
    let config = DaemonConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        server_id: "test-server".to_string(),
        ..Default::default()
    };
    let daemon2 = Daemon::new(core, config);
    let listener = daemon2.bind().await.expect("bind ephemeral port");
    let addr = listener.local_addr().expect("bound addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon2.serve(listener, shutdown_rx).await.expect("serve");
    });
    let mut client = Client::connect(&format!("ws://{addr}")).await;
    hello_local(&mut client, &daemon.home).await;
    let results = freshness(
        &mut client,
        json!([{ "agentId": agent_id, "cursor": {
            "epoch": epoch, "seq": seq, "retirementCount": retirement_count,
        } }]),
    )
    .await;
    assert_eq!(results[0]["status"], "behind", "{results}");
    assert_eq!(results[0]["epoch"], epoch);
    assert_eq!(results[0]["seq"], seq);
    assert!(results[0].get("agent").is_none());
    // The head itself is still readable through agent.logs.
    let (epoch2, seq2, _) = logs_cursor(&mut client, &agent_id).await;
    assert_eq!((epoch2, seq2), (epoch, seq));

    client.close().await;
    let _ = shutdown_tx.send(());
    serve.await.expect("second daemon stops");
}

#[tokio::test]
async fn provider_switch_rpc_mock_to_mock2_and_gates() {
    // Two parameterized mocks: the daemon registry is not limited to
    // the single built-in `mock` id, so the cross-provider path runs
    // end to end over the wire.
    let home = tempfile::tempdir().expect("temp home");
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    let mock = MockClient::with_provider("mock");
    let mock_recorder = mock.recorder();
    let mock2 = MockClient::with_provider("mock2");
    let mock2_recorder = mock2.recorder();
    core.register_provider(Arc::new(mock)).await;
    core.register_provider(Arc::new(mock2)).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core.clone(),
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind ephemeral port");
    let addr = listener.local_addr().expect("bound addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");
    let mut client = Client::connect(&url).await;
    let info = hello_local(&mut client, &home).await;
    assert_eq!(info["features"]["providerSwitch"], true);

    // Blank model/thinking on create are invalid_request, not
    // a stored `model: ""` (MCP parity), and create nothing.
    for (request_id, extra) in [
        ("sw-create-blank-model", json!({ "model": "" })),
        (
            "sw-create-blank-thinking",
            json!({ "thinkingOptionId": "  " }),
        ),
    ] {
        let mut frame = json!({
            "type": "agent.create.request",
            "requestId": request_id,
            "provider": "mock",
            "cwd": home.path().to_string_lossy(),
        });
        frame
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        client.send(frame).await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "invalid_request", "{err}");
        assert_eq!(err["requestId"], request_id);
    }
    assert!(
        core.list_snapshots(true, true).is_empty(),
        "blank create left an agent behind"
    );

    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "sw-create",
            "provider": "mock",
            "cwd": home.path().to_string_lossy(),
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    client
        .send(json!({
            "type": "agent.run.request",
            "requestId": "sw-run",
            "agentId": agent_id,
            "prompt": "first turn",
        }))
        .await;
    client.next_of_type("agent.run.response").await;

    // Steer cannot switch provider; the prompt is required and
    // non-empty (no default continuation prompt).
    for (request_id, extra) in [
        (
            "sw-steer",
            json!({ "prompt": "go", "activeTurnBehavior": "steer" }),
        ),
        ("sw-empty", json!({ "prompt": "   " })),
        ("sw-missing", json!({})),
        // Blank switch settings are invalid_request, never
        // silently dropped to absent/defaults.
        ("sw-blank-model", json!({ "prompt": "go", "model": "" })),
        (
            "sw-blank-thinking",
            json!({ "prompt": "go", "thinkingOptionId": " " }),
        ),
        ("sw-blank-mode", json!({ "prompt": "go", "modeId": " " })),
        // prompt/message exactly-one, blank alias included.
        ("sw-both", json!({ "prompt": "go", "message": "go" })),
        ("sw-blank-alias", json!({ "prompt": "go", "message": " " })),
        ("sw-blank-message", json!({ "message": "" })),
    ] {
        let mut frame = json!({
            "type": "agent.provider.switch.request",
            "requestId": request_id,
            "agentId": agent_id,
            "provider": "mock2",
        });
        frame
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        client.send(frame).await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "invalid_request", "{err}");
        assert_eq!(err["requestId"], request_id);
    }
    assert!(
        core.queued_messages(&agent_id).await.is_empty(),
        "rejected switch was queued"
    );

    // Cross-provider switch, queue behavior. A client messageId is
    // ignored: the response carries the core-generated queued id.
    client
        .send(json!({
            "type": "agent.provider.switch.request",
            "requestId": "sw-1",
            "agentId": agent_id,
            "provider": "mock2",
            "model": "mock-1",
            "modeId": "plan",
            "prompt": "continue on mock2",
            "activeTurnBehavior": "queue",
            "messageId": "client-supplied-id",
        }))
        .await;
    let switched = client.next_of_type("agent.provider.switch.response").await;
    assert_eq!(switched["requestId"], "sw-1");
    assert_eq!(switched["payload"]["requestId"], "sw-1");
    assert_eq!(switched["payload"]["agentId"], agent_id);
    assert_eq!(switched["payload"]["accepted"], true);
    assert_eq!(switched["payload"]["queued"], false);
    assert_eq!(switched["payload"]["provider"], "mock2");
    // Settled outcome rides the payload (CLI exit matrix).
    assert!(switched["payload"]["error"].is_null(), "{switched}");
    assert!(switched["payload"]["code"].is_null(), "{switched}");
    assert_eq!(switched["payload"]["canceled"], false, "{switched}");
    let message_id = switched["payload"]["messageId"].as_str().unwrap();
    assert!(message_id.starts_with("switch-"), "{message_id}");
    assert_ne!(message_id, "client-supplied-id");
    assert_eq!(core.snapshot(&agent_id).unwrap().record.provider, "mock2");
    assert!(mock_recorder
        .prompts()
        .iter()
        .any(|p| p.contains("first turn")));
    assert!(mock2_recorder
        .prompts()
        .iter()
        .any(|p| p.contains("continue on mock2")));
    client
        .send(json!({
            "type": "agent.logs.request",
            "requestId": "sw-logs",
            "agentId": agent_id,
        }))
        .await;
    let logs = client.next_of_type("agent.logs.response").await;
    let items = logs["payload"]["items"].as_array().unwrap();
    assert!(
        items.iter().any(|i| i["type"] == "provider_switch"
            && i["fromProvider"] == "mock"
            && i["toProvider"] == "mock2"),
        "provider_switch marker in {items:?}"
    );

    // Same-provider switch via the `message` alias, absent behavior
    // (direct), from a hub.execute-only principal.
    let (hub_token, _, _) = pair_via_rpc(&mut client, &url, json!(["hub.execute"])).await;
    let mut hub = Client::connect(&url).await;
    hello_credential(&mut hub, &hub_token).await;
    hub.send(json!({
        "type": "agent.provider.switch.request",
        "requestId": "sw-same",
        "agentId": agent_id,
        "provider": "mock2",
        "message": "same provider, new settings",
        "modeId": "default",
        // Null behavior is absent (direct), like prompt/promote.
        "activeTurnBehavior": null,
    }))
    .await;
    let same = hub.next_of_type("agent.provider.switch.response").await;
    assert_eq!(same["payload"]["accepted"], true);
    assert_eq!(same["payload"]["queued"], false);
    assert_eq!(same["payload"]["provider"], "mock2");
    hub.close().await;

    // Interrupt behavior on an idle agent dispatches at once
    // (promote only applies while the switch is still queued).
    client
        .send(json!({
            "type": "agent.provider.switch.request",
            "requestId": "sw-interrupt",
            "agentId": agent_id,
            "provider": "mock",
            "prompt": "back to mock",
            "activeTurnBehavior": "interrupt",
        }))
        .await;
    let back = client.next_of_type("agent.provider.switch.response").await;
    assert_eq!(back["payload"]["accepted"], true);
    assert_eq!(back["payload"]["queued"], false);
    assert_eq!(core.snapshot(&agent_id).unwrap().record.provider, "mock");

    // Unknown target: provider_unavailable, the switch message is
    // held in the queue, and the agent stays on its provider.
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "sw-create-2",
            "provider": "mock",
            "cwd": home.path().to_string_lossy(),
        }))
        .await;
    let created2 = client.next_of_type("agent.create.response").await;
    let agent2_id = created2["payload"]["agent"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    client
        .send(json!({
            "type": "agent.provider.switch.request",
            "requestId": "sw-unknown",
            "agentId": agent2_id,
            "provider": "no-such-provider",
            "prompt": "switch nowhere",
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "provider_unavailable", "{err}");
    assert_eq!(core.snapshot(&agent2_id).unwrap().record.provider, "mock");
    let queued = core.queued_messages(&agent2_id).await;
    assert_eq!(queued.len(), 1);
    assert_eq!(
        queued[0].provider_switch.as_ref().unwrap().target_provider,
        "no-such-provider"
    );

    // A read-only principal cannot switch.
    let (viewer_token, _, _) =
        pair_via_rpc(&mut client, &url, json!(["daemon.read", "workspace.read"])).await;
    let mut viewer = Client::connect(&url).await;
    hello_credential(&mut viewer, &viewer_token).await;
    viewer
        .send(json!({
            "type": "agent.provider.switch.request",
            "requestId": "sw-denied",
            "agentId": agent_id,
            "provider": "mock2",
            "prompt": "viewer switch",
        }))
        .await;
    let denied = viewer.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied", "{denied}");
    viewer.close().await;

    client.close().await;
    let _ = shutdown_tx.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn timeline_rewind_rpc_mock_retires_and_gates() {
    let home = tempfile::tempdir().expect("temp home");
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core.clone(),
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind ephemeral port");
    let addr = listener.local_addr().expect("bound addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");
    let mut client = Client::connect(&url).await;
    let info = hello_local(&mut client, &home).await;
    assert_eq!(info["features"]["timelineRewind"], true);

    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "rw-create",
            "provider": "mock",
            "cwd": home.path().to_string_lossy(),
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    for (request_id, prompt) in [("rw-run-1", "first turn"), ("rw-run-2", "second turn")] {
        client
            .send(json!({
                "type": "agent.run.request",
                "requestId": request_id,
                "agentId": agent_id,
                "prompt": prompt,
            }))
            .await;
        client.next_of_type("agent.run.response").await;
    }
    let rows = core.fetch_timeline(&agent_id, 0, 200).await;
    assert_eq!(rows.len(), 4);
    let user_ids: Vec<String> = rows
        .iter()
        .filter_map(|r| match &r.kind {
            agents_core::TimelineKind::UserMessage { message_id, .. } => Some(message_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(user_ids.len(), 2);

    // Missing messageId and unknown messageId are typed errors.
    client
        .send(json!({
            "type": "agent.timeline.rewind.request",
            "requestId": "rw-missing",
            "agentId": agent_id,
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    client
        .send(json!({
            "type": "agent.timeline.rewind.request",
            "requestId": "rw-unknown",
            "agentId": agent_id,
            "messageId": "no-such-message",
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "message_not_found", "{err}");
    assert_eq!(core.fetch_timeline(&agent_id, 0, 200).await.len(), 4);

    // A read-only principal cannot rewind.
    let (viewer_token, _, _) =
        pair_via_rpc(&mut client, &url, json!(["daemon.read", "workspace.read"])).await;
    let mut viewer = Client::connect(&url).await;
    hello_credential(&mut viewer, &viewer_token).await;
    viewer
        .send(json!({
            "type": "agent.timeline.rewind.request",
            "requestId": "rw-denied",
            "agentId": agent_id,
            "messageId": user_ids[1],
        }))
        .await;
    let denied = viewer.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied", "{denied}");
    viewer.close().await;

    // hub.execute can: rewind before the second user message
    // retires its turn, the first turn remains.
    let (hub_token, _, _) = pair_via_rpc(&mut client, &url, json!(["hub.execute"])).await;
    let mut hub = Client::connect(&url).await;
    hello_credential(&mut hub, &hub_token).await;
    hub.send(json!({
        "type": "agent.timeline.rewind.request",
        "requestId": "rw-1",
        "agentId": agent_id,
        "messageId": user_ids[1],
    }))
    .await;
    let rewound = hub.next_of_type("agent.timeline.rewind.response").await;
    assert_eq!(rewound["requestId"], "rw-1");
    assert_eq!(rewound["payload"]["requestId"], "rw-1");
    assert_eq!(rewound["payload"]["agentId"], agent_id);
    assert_eq!(rewound["payload"]["retired"], 2);
    hub.close().await;

    client
        .send(json!({
            "type": "agent.logs.request",
            "requestId": "rw-logs",
            "agentId": agent_id,
        }))
        .await;
    let logs = client.next_of_type("agent.logs.response").await;
    let items = logs["payload"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{items:?}");
    assert_eq!(items[0]["type"], "user_message");
    assert_eq!(items[0]["text"], "first turn");
    // The page carries the retirement inside its span so a
    // client can drop held rows in [retireFromSeq, seq).
    let retirements = logs["payload"]["retirements"].as_array().unwrap();
    assert_eq!(retirements.len(), 1, "{logs}");
    let retire_from = retirements[0]["retireFromSeq"].as_u64().unwrap();
    let retirement_seq = retirements[0]["seq"].as_u64().unwrap();
    assert!(retirement_seq > retire_from, "{logs}");
    assert_eq!(logs["payload"]["retirementCount"], 1);

    client.close().await;
    let _ = shutdown_tx.send(());
    serve.await.expect("serve task");
}

// ---------------------------------------------------------------------------
// Prompt idempotency receipts (`agent.prompt.request` `messageId`)
// ---------------------------------------------------------------------------

/// Start a daemon on an existing home (restart tests); returns the
/// core too so tests can read the timeline directly.
async fn start_daemon_in_home(
    home: &tempfile::TempDir,
) -> (String, oneshot::Sender<()>, JoinHandle<()>, AgentsCore) {
    start_daemon_in_home_mock(home, MockClient::new()).await
}

async fn start_daemon_in_home_mock(
    home: &tempfile::TempDir,
    mock: MockClient,
) -> (String, oneshot::Sender<()>, JoinHandle<()>, AgentsCore) {
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(mock)).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core.clone(),
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind ephemeral port");
    let addr = listener.local_addr().expect("bound addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    (format!("ws://{addr}"), shutdown_tx, serve, core)
}

async fn create_mock_agent(client: &mut Client, home: &tempfile::TempDir) -> String {
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "receipt-create",
            "provider": "mock",
            "cwd": home.path().to_string_lossy(),
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    created["payload"]["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string()
}

/// Send one `agent.prompt.request`; returns the response or the
/// `rpc_error` frame, whichever the daemon answers.
async fn prompt_frame(client: &mut Client, body: Value) -> Value {
    // Correlate by requestId: agent.prompt is a long RPC, so
    // responses may arrive out of order, and a stale response
    // or rpc_error from an earlier request on this connection
    // must not be judged as this request's answer (the
    // receipt-conflict assertion failed in CI judging a frame
    // that was not its own). Callers use unique requestIds.
    let request_id = body["requestId"].as_str().map(str::to_string);
    client.send(body).await;
    loop {
        let frame = client.next().await;
        if (frame["type"] == "agent.prompt.response" || frame["type"] == "rpc_error")
            && frame["requestId"].as_str() == request_id.as_deref()
        {
            return frame;
        }
    }
}

/// `(message_id, text)` of the agent's canonical user rows.
async fn user_rows(core: &AgentsCore, agent_id: &str) -> Vec<(String, String)> {
    core.fetch_timeline(agent_id, 0, 200)
        .await
        .iter()
        .filter_map(|row| match &row.kind {
            agents_core::TimelineKind::UserMessage {
                message_id, text, ..
            } => Some((message_id.clone(), text.clone())),
            _ => None,
        })
        .collect()
}

/// Poll until the agent has at least `count` user rows, is not
/// running, and its queue is empty. The deadline is TIMEOUT:
/// under CI's parallel workspace load the drain task
/// can be starved well past a short poll, failing
/// `queued_prompt_survives_restart_and_dispatches` repeatedly
/// with the exact-count assertion never actually violated.
/// `>=`, not `==`: a batch that lands as separate rows (or a
/// duplicated turn) overshoots the expected count between
/// polls, and an exact-count poll then waits out the whole
/// deadline instead of returning the rows for the caller's
/// exact assertion to judge.
async fn wait_user_rows(core: &AgentsCore, agent_id: &str, count: usize) -> Vec<(String, String)> {
    let deadline = Instant::now() + TIMEOUT;
    while Instant::now() < deadline {
        let rows = user_rows(core, agent_id).await;
        let running = core
            .snapshot(agent_id)
            .map(|s| s.record.last_status == agents_core::AgentStatus::Running)
            .unwrap_or(false);
        if rows.len() >= count && !running && core.queued_messages(agent_id).await.is_empty() {
            // Let any erroneously duplicated turn land before the
            // caller asserts on the count.
            tokio::time::sleep(Duration::from_millis(150)).await;
            return user_rows(core, agent_id).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "agent {agent_id} never settled with {count} user rows: rows={:?} status={:?} queued={}",
        user_rows(core, agent_id).await,
        core.snapshot(agent_id).map(|s| s.record.last_status),
        core.queued_messages(agent_id).await.len(),
    );
}

/// Condition-wait on persisted state for one receipted
/// prompt: the receipt journal row is `Completed`, the
/// durable queue holds no row for the agent, and the
/// persisted timeline has at least `count` user rows.
///
/// This deliberately does not gate on the in-memory
/// snapshot status / queue view (`wait_user_rows`): those
/// are process-local projections, and under CI load this
/// test twice timed out there (loops 75 and 79) while the
/// durable record was the state the assertions below
/// actually judge (receipt journal, canonical user rows,
/// no second turn). Persisted completion is the stronger
/// settle evidence: the receipt only completes after the
/// turn settles, and an empty durable queue proves no
/// duplicate row is left to dispatch after a restart.
/// The grace sleep matches `wait_user_rows`: a wrongly
/// duplicated turn landing just after completion must
/// still overshoot the caller's exact-count assertion.
async fn wait_receipt_settled(
    home: &tempfile::TempDir,
    core: &AgentsCore,
    agent_id: &str,
    message_id: &str,
    count: usize,
) -> Vec<(String, String)> {
    use agents_store::MessageQueueStore;
    let store = agents_store::SqliteStore::open(&home.path().join("agents-core.db"))
        .expect("open store for receipt wait");
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let receipt = store
            .receipts()
            .get("agent.prompt", agent_id, message_id)
            .expect("read receipt row");
        let durable_queue = store
            .list_by_recipient(agent_id)
            .expect("read durable queue");
        let rows = user_rows(core, agent_id).await;
        if receipt
            .as_ref()
            .is_some_and(|r| r.state == agents_store::ReceiptState::Completed)
            && durable_queue.is_empty()
            && rows.len() >= count
        {
            tokio::time::sleep(Duration::from_millis(150)).await;
            return user_rows(core, agent_id).await;
        }
        if Instant::now() >= deadline {
            panic!(
                "receipt {message_id} for agent {agent_id} never settled persisted: \
                 receipt={:?} rows={rows:?} durable_queue={:?} status={:?} queued={}",
                receipt.map(|r| r.state),
                durable_queue.iter().map(|m| &m.id).collect::<Vec<_>>(),
                core.snapshot(agent_id).map(|s| s.record.last_status),
                core.queued_messages(agent_id).await.len(),
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn agent_prompt_receipt_duplicate_conflict_and_validation() {
    let home = tempfile::tempdir().expect("temp home");
    let (url, shutdown, serve, core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    let info = hello_local(&mut client, &home).await;
    // Prompt + creation receipts are covered and advertised.
    assert_eq!(info["features"]["agentRequestReceipts"], true, "{info}");
    assert_eq!(info["features"]["workspaceRequestReceipts"], true, "{info}");
    let agent_id = create_mock_agent(&mut client, &home).await;

    // Validation: oversized/empty/non-string messageId and an
    // unknown behaviour are invalid_request, before any receipt.
    for (index, body) in [
        json!({ "messageId": "" }),
        json!({ "messageId": "x".repeat(257) }),
        json!({ "messageId": 42 }),
        json!({ "activeTurnBehavior": "direct" }),
        json!({ "activeTurnBehavior": 42 }),
    ]
    .into_iter()
    .enumerate()
    {
        let mut request = json!({
            "type": "agent.prompt.request",
            "requestId": format!("receipt-invalid-{index}"),
            "agentId": agent_id,
            "prompt": "never sent",
        });
        request
            .as_object_mut()
            .unwrap()
            .extend(body.as_object().unwrap().clone());
        let frame = prompt_frame(&mut client, request).await;
        assert_eq!(frame["error"]["code"], "invalid_request", "{frame}");
    }
    assert!(user_rows(&core, &agent_id).await.is_empty());

    // First send: dispatched, canonical user row id is the messageId.
    let first = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "receipt-1",
            "agentId": agent_id,
            "prompt": "receipt hello",
            "messageId": "client-msg-1",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(first["payload"]["accepted"], true, "{first}");
    assert_eq!(first["payload"]["messageId"], "client-msg-1");
    assert_eq!(first["payload"]["status"], "dispatched");
    assert_eq!(first["payload"]["behavior"], "queue");

    // Retry, same id and request: duplicate ack, no second turn.
    let retry = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "receipt-2",
            "agentId": agent_id,
            "prompt": "receipt hello",
            "messageId": "client-msg-1",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(retry["payload"]["accepted"], true, "{retry}");
    assert_eq!(retry["payload"]["messageId"], "client-msg-1");
    assert_eq!(retry["payload"]["status"], "duplicate");
    assert_eq!(retry["payload"]["behavior"], "queue");
    let rows = wait_receipt_settled(&home, &core, &agent_id, "client-msg-1", 1).await;
    assert_eq!(
        rows,
        vec![("client-msg-1".to_string(), "receipt hello".to_string())]
    );

    // Same id, different text or different behaviour: conflict,
    // and still no second turn.
    // Condition-wait for the in-memory projection to settle
    // too: receipt completion is persisted before the snapshot
    // status flips back from Running, and an interrupt-behaviour
    // conflict judged against a still-Running agent takes the
    // direct path instead of the queue claim path.
    let settle_deadline = Instant::now() + TIMEOUT;
    loop {
        let running = core
            .snapshot(&agent_id)
            .is_some_and(|s| s.record.last_status == agents_core::AgentStatus::Running);
        if !running && core.queued_messages(&agent_id).await.is_empty() {
            break;
        }
        assert!(
            Instant::now() < settle_deadline,
            "agent never settled idle before conflict checks: status={:?} queued={}",
            core.snapshot(&agent_id).map(|s| s.record.last_status),
            core.queued_messages(&agent_id).await.len(),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for (index, (prompt, behavior)) in [("different text", "queue"), ("receipt hello", "interrupt")]
        .into_iter()
        .enumerate()
    {
        let frame = prompt_frame(
            &mut client,
            json!({
                "type": "agent.prompt.request",
                "requestId": format!("receipt-conflict-{index}"),
                "agentId": agent_id,
                "prompt": prompt,
                "messageId": "client-msg-1",
                "activeTurnBehavior": behavior,
            }),
        )
        .await;
        assert_eq!(frame["error"]["code"], "message_id_conflict", "{frame}");
    }
    assert_eq!(user_rows(&core, &agent_id).await.len(), 1);

    // The receipt journal holds the hash and result, never the prompt.
    let store = agents_store::SqliteStore::open(&home.path().join("agents-core.db")).unwrap();
    let record = store
        .receipts()
        .get("agent.prompt", &agent_id, "client-msg-1")
        .unwrap()
        .expect("receipt row");
    assert_eq!(record.state, agents_store::ReceiptState::Completed);
    assert_eq!(record.request_hash.len(), 64);
    assert!(
        !record
            .result_json
            .as_deref()
            .unwrap_or_default()
            .contains("receipt hello"),
        "prompt leaked into receipt: {record:?}"
    );

    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn agent_prompt_receipt_restart_completed_and_dispatching_unknown() {
    let home = tempfile::tempdir().expect("temp home");
    let (url, shutdown, serve, core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    let agent_id = create_mock_agent(&mut client, &home).await;
    let first = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "restart-1",
            "agentId": agent_id,
            "prompt": "before restart",
            "messageId": "restart-msg-1",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(first["payload"]["status"], "dispatched", "{first}");
    assert_eq!(wait_user_rows(&core, &agent_id, 1).await.len(), 1);
    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("first daemon stops");

    // Restart on the same home: the completed receipt answers the
    // retry as duplicate and submits nothing.
    let (url, shutdown, serve, core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    let retry = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "restart-2",
            "agentId": agent_id,
            "prompt": "before restart",
            "messageId": "restart-msg-1",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(retry["payload"]["status"], "duplicate", "{retry}");
    assert_eq!(retry["payload"]["messageId"], "restart-msg-1");
    // Sentinel prompt: a wrongly resubmitted duplicate
    // would queue ahead of it on the same agent, so the
    // settled rows must be exactly the original + sentinel.
    let sentinel = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "restart-sentinel-1",
            "agentId": agent_id,
            "prompt": "sentinel one",
            "messageId": "sentinel-msg-1",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(sentinel["payload"]["status"], "dispatched", "{sentinel}");
    let rows = wait_user_rows(&core, &agent_id, 2).await;
    assert_eq!(
        rows.iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        vec!["before restart", "sentinel one"],
        "{rows:?}"
    );
    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("second daemon stops");

    // Seed a receipt a previous process left dispatching (crash
    // after handoff, before completion was recorded).
    {
        let store = agents_store::SqliteStore::open(&home.path().join("agents-core.db")).unwrap();
        let hash = agents_core::prompt_request_hash(
            &agent_id,
            "seeded prompt",
            agents_core::tasks::MessageSenderKind::Human,
            agents_core::tasks::ActiveTurnBehavior::Queue,
        );
        let claim = store
            .receipts()
            .claim(
                "agent.prompt",
                &agent_id,
                "seeded-msg-1",
                &hash,
                Some("{\"status\":\"dispatched\",\"behavior\":\"queue\"}"),
                "2026-12-13T00:00:00.000Z",
            )
            .unwrap();
        assert!(matches!(claim, agents_store::ReceiptClaim::Claimed(_)));
        assert!(store
            .receipts()
            .transition(
                "agent.prompt",
                &agent_id,
                "seeded-msg-1",
                &[agents_store::ReceiptState::Admitted],
                agents_store::ReceiptState::Dispatching,
                None,
                "2026-12-13T00:00:01.000Z",
            )
            .unwrap());
    }

    // After restart that id reports outcome-unknown and the prompt
    // is not resubmitted.
    let (url, shutdown, serve, core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    let frame = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "restart-3",
            "agentId": agent_id,
            "prompt": "seeded prompt",
            "messageId": "seeded-msg-1",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(
        frame["error"]["code"], "agent_request_outcome_unknown",
        "{frame}"
    );
    // Sentinel prompt (see the duplicate case above): a
    // wrongly resubmitted seeded prompt would queue ahead
    // of it, so settled rows exclude it exactly.
    let sentinel = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "restart-sentinel-2",
            "agentId": agent_id,
            "prompt": "sentinel two",
            "messageId": "sentinel-msg-2",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(sentinel["payload"]["status"], "dispatched", "{sentinel}");
    let rows = wait_user_rows(&core, &agent_id, 3).await;
    assert_eq!(
        rows.iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        vec!["before restart", "sentinel one", "sentinel two"],
        "{rows:?}"
    );

    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("third daemon stops");
}

#[tokio::test]
async fn agent_prompt_no_id_unchanged_and_rejection_retry_succeeds() {
    let home = tempfile::tempdir().expect("temp home");
    let (url, shutdown, serve, core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    let agent_id = create_mock_agent(&mut client, &home).await;

    // Pre-handoff rejections leave no receipt: an unknown agent
    // and an empty prompt under ids that then succeed.
    let frame = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "reject-1",
            "agentId": "agt_missing",
            "prompt": "hello",
            "messageId": "retry-msg-1",
        }),
    )
    .await;
    assert_eq!(frame["error"]["code"], "agent_not_found", "{frame}");
    let frame = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "reject-2",
            "agentId": agent_id,
            "prompt": "   ",
            "messageId": "retry-msg-2",
        }),
    )
    .await;
    assert_eq!(frame["error"]["code"], "invalid_request", "{frame}");
    for message_id in ["retry-msg-1", "retry-msg-2"] {
        let frame = prompt_frame(
            &mut client,
            json!({
                "type": "agent.prompt.request",
                "requestId": "reject-retry",
                "agentId": agent_id,
                "prompt": format!("retry {message_id}"),
                "messageId": message_id,
                "activeTurnBehavior": "queue",
            }),
        )
        .await;
        // The second retry can land while the first turn is still
        // running, so `queue` admission may answer queued.
        assert!(
            matches!(
                frame["payload"]["status"].as_str(),
                Some("dispatched" | "queued")
            ),
            "{frame}"
        );
        assert_eq!(frame["payload"]["messageId"], message_id);
    }
    assert_eq!(wait_user_rows(&core, &agent_id, 2).await.len(), 2);

    // No messageId: unchanged behaviour — accepted, dispatched
    // with a generated id, and the same text sent twice runs two
    // turns (no dedupe without a key).
    let mut expected_rows = 2;
    for _ in 0..2 {
        let frame = prompt_frame(
            &mut client,
            json!({
                "type": "agent.prompt.request",
                "requestId": "no-id",
                "agentId": agent_id,
                "prompt": "no id hello",
            }),
        )
        .await;
        assert_eq!(frame["payload"]["accepted"], true, "{frame}");
        assert_eq!(frame["payload"]["agentId"], agent_id);
        assert_eq!(frame["payload"]["status"], "dispatched");
        assert_eq!(frame["payload"]["behavior"], "interrupt");
        assert!(
            frame["payload"]["messageId"]
                .as_str()
                .is_some_and(|id| !id.is_empty()),
            "{frame}"
        );
        // Wait for the turn so the next send is also idle-dispatched.
        expected_rows += 1;
        wait_user_rows(&core, &agent_id, expected_rows).await;
    }
    let rows = user_rows(&core, &agent_id).await;
    assert_eq!(
        rows.iter()
            .filter(|(_, text)| text == "no id hello")
            .count(),
        2,
        "{rows:?}"
    );

    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn agent_prompt_receipt_running_turn_behaviors() {
    // A gate-held mock turn keeps the agent running while
    // duplicate, steer, queue, and interrupt prompts are
    // admitted. A fixed run delay raced CI load: the turn
    // settled before the mid-turn prompts were admitted and
    // a queued prompt dispatched instead of queueing.
    let home = tempfile::tempdir().expect("temp home");
    let gate = Arc::new(MockRunGate::new());
    let (url, shutdown, serve, core) =
        start_daemon_in_home_mock(&home, MockClient::new().with_run_gate(gate.clone())).await;
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    let agent_id = create_mock_agent(&mut client, &home).await;

    let send = |request_id: &'static str,
                prompt: &'static str,
                message_id: &'static str,
                behavior: &'static str| {
        json!({
            "type": "agent.prompt.request",
            "requestId": request_id,
            "agentId": agent_id,
            "prompt": prompt,
            "messageId": message_id,
            "activeTurnBehavior": behavior,
        })
    };

    let first = prompt_frame(&mut client, send("run-1", "slow turn", "slow-1", "queue")).await;
    assert_eq!(first["payload"]["status"], "dispatched", "{first}");
    // Admission returns before the drain task opens the
    // turn: wait until the provider turn is claimed and
    // gate-held, so the prompts below are admitted against
    // a running turn, not an idle agent.
    tokio::time::timeout(TIMEOUT, gate.wait_entered())
        .await
        .expect("mock turn reaches the gate");
    // Duplicate while dispatching in this process: acknowledged,
    // not outcome-unknown and not resubmitted.
    let duplicate = prompt_frame(&mut client, send("run-2", "slow turn", "slow-1", "queue")).await;
    assert_eq!(duplicate["payload"]["status"], "duplicate", "{duplicate}");

    // Steer joins the running turn (mock accepts): dispatched,
    // and its retry is a duplicate. No canonical user row.
    let steered = prompt_frame(&mut client, send("run-3", "steer text", "steer-1", "steer")).await;
    assert_eq!(steered["payload"]["status"], "dispatched", "{steered}");
    assert_eq!(steered["payload"]["behavior"], "steer");
    // Admission guidance relays on the receipt (mock can steer).
    assert!(
        steered["payload"]["guidance"]
            .as_str()
            .is_some_and(|g| g.contains("Steering the running turn")),
        "{steered}"
    );
    let duplicate =
        prompt_frame(&mut client, send("run-4", "steer text", "steer-1", "steer")).await;
    assert_eq!(duplicate["payload"]["status"], "duplicate", "{duplicate}");

    // Queue waits behind the running turn.
    let queued = prompt_frame(
        &mut client,
        send("run-5", "queued text", "queue-1", "queue"),
    )
    .await;
    assert_eq!(queued["payload"]["status"], "queued", "{queued}");
    assert!(
        queued["payload"]["guidance"].as_str().is_some_and(|g| {
            g.contains("Queued, not delivered yet") && g.contains("do not send this message again")
        }),
        "{queued}"
    );
    let duplicate = prompt_frame(
        &mut client,
        send("run-6", "queued text", "queue-1", "queue"),
    )
    .await;
    assert_eq!(duplicate["payload"]["status"], "duplicate", "{duplicate}");
    assert!(
        duplicate["payload"]["guidance"]
            .as_str()
            .is_some_and(|g| g.contains("Already admitted")),
        "{duplicate}"
    );

    // Interrupt replaces the running turn.
    let interrupted = prompt_frame(
        &mut client,
        send("run-7", "interrupt text", "interrupt-1", "interrupt"),
    )
    .await;
    assert_eq!(
        interrupted["payload"]["status"], "dispatched",
        "{interrupted}"
    );
    let duplicate = prompt_frame(
        &mut client,
        send("run-8", "interrupt text", "interrupt-1", "interrupt"),
    )
    .await;
    assert_eq!(duplicate["payload"]["status"], "duplicate", "{duplicate}");

    // Every mid-turn admission is in: let the held turn
    // settle (canceled by the interrupt) and the queue drain.
    gate.release();

    // Each admitted prompt lands exactly once under its
    // messageId, the steered one included
    // (canonicalSubmittedPrompts, loop 59 unit 6).
    let rows = wait_user_rows(&core, &agent_id, 4).await;
    let mut ids: Vec<&str> = rows.iter().map(|(id, _)| id.as_str()).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec!["interrupt-1", "queue-1", "slow-1", "steer-1"],
        "{rows:?}"
    );

    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn creation_idempotency_keys_agent_and_workspace() {
    let home = tempfile::tempdir().expect("temp home");
    let cwd = home.path().to_string_lossy().to_string();
    let (url, shutdown, serve, _core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    let _info = hello_local(&mut client, &home).await;

    let create_agent = |request_id: &str, key: &str, title: &str| {
        json!({
            "type": "agent.create.request",
            "requestId": request_id,
            "provider": "mock",
            "cwd": cwd,
            "title": title,
            "idempotencyKey": key,
        })
    };
    client.send(create_agent("c1", "draft-1", "one")).await;
    let first = client.next_of_type("agent.create.response").await;
    let agent_id = first["payload"]["agent"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    // Retry: same key + same arguments returns the same agent.
    client.send(create_agent("c2", "draft-1", "one")).await;
    let retry = client.next_of_type("agent.create.response").await;
    assert_eq!(retry["payload"]["agent"]["id"], agent_id, "{retry}");
    // Same key, different arguments: conflict.
    client.send(create_agent("c3", "draft-1", "two")).await;
    let conflict = client.next_of_type("rpc_error").await;
    assert_eq!(
        conflict["error"]["code"], "message_id_conflict",
        "{conflict}"
    );
    // Key + prompt is rejected by contract.
    let mut with_prompt = create_agent("c4", "draft-2", "one");
    with_prompt["prompt"] = json!("hi");
    client.send(with_prompt).await;
    let rejected = client.next_of_type("rpc_error").await;
    assert_eq!(rejected["error"]["code"], "invalid_request", "{rejected}");

    let create_ws = |request_id: &str, key: &str| {
        json!({
            "type": "workspace.create.request",
            "requestId": request_id,
            "cwd": cwd,
            "idempotencyKey": key,
        })
    };
    client.send(create_ws("w1", "draft-1")).await;
    let ws_first = client.next_of_type("workspace.create.response").await;
    let workspace_id = ws_first["payload"]["workspace"]["workspaceId"]
        .as_str()
        .unwrap()
        .to_string();
    client.send(create_ws("w2", "draft-1")).await;
    let ws_retry = client.next_of_type("workspace.create.response").await;
    assert_eq!(
        ws_retry["payload"]["workspace"]["workspaceId"], workspace_id,
        "{ws_retry}"
    );

    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("serve task");

    // Restart: retries still return the durable records.
    let (url, shutdown, serve, _core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    let _info = hello_local(&mut client, &home).await;
    client.send(create_agent("c5", "draft-1", "one")).await;
    let after_restart = client.next_of_type("agent.create.response").await;
    assert_eq!(
        after_restart["payload"]["agent"]["id"], agent_id,
        "{after_restart}"
    );
    client.send(create_ws("w3", "draft-1")).await;
    let ws_after = client.next_of_type("workspace.create.response").await;
    assert_eq!(
        ws_after["payload"]["workspace"]["workspaceId"], workspace_id,
        "{ws_after}"
    );
    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn native_workspace_idempotency_key_retry_and_conflicts() {
    let home = tempfile::tempdir().expect("temp home");
    let repo = home.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}");
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    git(&["init", "-b", "main"]);
    std::fs::write(repo.join("f.txt"), "hi\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-m", "init"]);
    let cwd = repo.to_string_lossy().to_string();
    let (url, shutdown, serve, _core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    let _info = hello_local(&mut client, &home).await;

    let create = |request_id: &str, slug: &str, background: bool| {
        json!({
            "type": "workspace.create.request",
            "requestId": request_id,
            "cwd": cwd,
            "kind": "worktree",
            "worktreeSlug": slug,
            "background": background,
            "idempotencyKey": "native-1",
        })
    };
    client.send(create("n1", "feat-a", false)).await;
    let first = client.next_of_type("workspace.create.response").await;
    let workspace_id = first["payload"]["workspace"]["workspaceId"]
        .as_str()
        .unwrap()
        .to_string();
    // Retry: same key + payload returns the same workspace and
    // does not cut a second worktree.
    client.send(create("n2", "feat-a", false)).await;
    let retry = client.next_of_type("workspace.create.response").await;
    assert_eq!(
        retry["payload"]["workspace"]["workspaceId"], workspace_id,
        "{retry}"
    );
    let list = git(&["worktree", "list", "--porcelain"]);
    assert_eq!(list.matches("branch refs/heads/feat-a").count(), 1);
    // Same key, different slug or background: conflict.
    client.send(create("n3", "feat-b", false)).await;
    let conflict = client.next_of_type("rpc_error").await;
    assert_eq!(
        conflict["error"]["code"], "message_id_conflict",
        "{conflict}"
    );
    client.send(create("n4", "feat-a", true)).await;
    let conflict = client.next_of_type("rpc_error").await;
    assert_eq!(
        conflict["error"]["code"], "message_id_conflict",
        "{conflict}"
    );
    assert!(!home.path().join("worktrees/feat-b").exists());

    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("serve task");
}

#[tokio::test]
async fn queued_prompt_survives_restart_and_dispatches() {
    let home = tempfile::tempdir().expect("temp home");
    // Gate-held first turn; Stop holds the queue so the
    // second prompt stays queued across the restart (held
    // queues are never dropped, docs/agent-lifecycle.md). A
    // fixed run delay raced CI load in both directions: the
    // turn could settle before Stop/queue admission, or
    // still be alive in this process at restart and race
    // the restarted core with its late settle.
    let gate = Arc::new(MockRunGate::new());
    let (url, shutdown, serve, core) =
        start_daemon_in_home_mock(&home, MockClient::new().with_run_gate(gate.clone())).await;
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    let agent_id = create_mock_agent(&mut client, &home).await;
    let first = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "q-1",
            "agentId": agent_id,
            "prompt": "first slow",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(first["payload"]["status"], "dispatched", "{first}");
    // The turn is claimed and gate-held before Stop, so the
    // interrupt lands on a running turn deterministically.
    tokio::time::timeout(TIMEOUT, gate.wait_entered())
        .await
        .expect("mock turn reaches the gate");
    core.interrupt_agent(&agent_id)
        .await
        .expect("stop holds queue");
    let second = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "q-2",
            "agentId": agent_id,
            "prompt": "queued across restart",
            "messageId": "queued-msg-1",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(second["payload"]["status"], "queued", "{second}");
    assert_eq!(core.queued_messages(&agent_id).await.len(), 1);
    // Release the gate and wait for the interrupted turn to
    // actually settle before the restart: a turn task still
    // alive in this process would race the restarted core
    // with its late settle (status and queue persistence
    // into the shared home). The gate-held turn was
    // interrupted before it could reply, so it settles
    // canceled (`error`); the held queue must not dispatch.
    gate.release();
    let mut settled = false;
    let settle_deadline = Instant::now() + TIMEOUT;
    while Instant::now() < settle_deadline {
        let status = core
            .snapshot(&agent_id)
            .map(|s| s.record.last_status)
            .unwrap_or(agents_core::AgentStatus::Running);
        let assistant_rows = core
            .fetch_timeline(&agent_id, 0, 200)
            .await
            .iter()
            .filter(|row| matches!(row.kind, agents_core::TimelineKind::AssistantMessage { .. }))
            .count();
        if status == agents_core::AgentStatus::Error
            || (status == agents_core::AgentStatus::Idle && assistant_rows > 0)
        {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(settled, "first turn never settled before restart");
    assert_eq!(core.queued_messages(&agent_id).await.len(), 1);
    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("first daemon stops");
    core.stop().await.expect("core stops");

    // Restart: the held queued prompt is restored (not dropped,
    // not dispatched while held); a retry of its messageId
    // answers duplicate; a direct prompt reopens the queue and
    // the restored prompt dispatches.
    let (url, shutdown, serve, core) = start_daemon_in_home(&home).await;
    assert_eq!(core.queued_messages(&agent_id).await.len(), 1);
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    let retry = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "q-3",
            "agentId": agent_id,
            "prompt": "queued across restart",
            "messageId": "queued-msg-1",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(retry["payload"]["status"], "duplicate", "{retry}");
    let direct = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "q-4",
            "agentId": agent_id,
            "prompt": "direct reopen",
            "activeTurnBehavior": "interrupt",
        }),
    )
    .await;
    assert_eq!(direct["payload"]["status"], "dispatched", "{direct}");
    // first slow, then the restored queued prompt and the direct
    // prompt drain in queue order (joined into one batch row, or
    // as separate rows if the batch split under load — either
    // way each prompt lands exactly once and the queue empties).
    let rows = wait_user_rows(&core, &agent_id, 2).await;
    for text in ["first slow", "queued across restart", "direct reopen"] {
        assert_eq!(
            rows.iter().filter(|(_, row)| row.contains(text)).count(),
            1,
            "{text} in {rows:?}"
        );
    }
    assert!(core.queued_messages(&agent_id).await.is_empty());
    client.close().await;
    let _ = shutdown.send(());
    serve.await.expect("second daemon stops");
}

#[tokio::test]
async fn attachments_rejected_without_burning_receipt_or_creating_agent() {
    let home = tempfile::tempdir().expect("temp home");
    let (url, shutdown, serve, _core) = start_daemon_in_home(&home).await;
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    // agent.create with images: refused, no agent created.
    client
        .send(json!({
            "type": "agent.create.request", "requestId": "att-create",
            "provider": "mock", "cwd": home.path().to_string_lossy(),
            "prompt": "look", "images": [{"data": "AA==", "mimeType": "image/png"}],
        }))
        .await;
    let frame = client.next_of_type("rpc_error").await;
    assert_eq!(frame["error"]["code"], "attachments_unsupported", "{frame}");
    client
        .send(json!({ "type": "agent.list.request", "requestId": "att-list" }))
        .await;
    let listed = client.next_of_type("agent.list.response").await;
    assert_eq!(
        listed["payload"]["agents"].as_array().map(|a| a.len()),
        Some(0),
        "{listed}"
    );
    // Prompt with images + messageId: refused pre-receipt, so the
    // same messageId text-only retry succeeds.
    let agent_id = create_mock_agent(&mut client, &home).await;
    let rejected = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request", "requestId": "att-prompt",
            "agentId": agent_id, "prompt": "look", "messageId": "att-msg-1",
            "attachments": [{"type": "uploaded_file", "id": "f1"}],
        }),
    )
    .await;
    assert_eq!(
        rejected["error"]["code"], "attachments_unsupported",
        "{rejected}"
    );
    let accepted = prompt_frame(
        &mut client,
        json!({
            "type": "agent.prompt.request", "requestId": "att-prompt-2",
            "agentId": agent_id, "prompt": "look", "messageId": "att-msg-1",
            "images": [],
        }),
    )
    .await;
    assert_eq!(accepted["type"], "agent.prompt.response", "{accepted}");
    let _ = shutdown.send(());
    let _ = serve.await;
}

/// Second daemon on the same home refuses before recovery or
/// credential rotation: the `paseo.pid` flock is held for the
/// first daemon's lifetime, and a stale record does not block a
/// restart once it exits. Real binary, real processes.
#[cfg(unix)]
#[test]
fn second_daemon_same_home_refused_before_recovery_or_credential_clobber() {
    use agents_core::registry::AgentRegistry;
    use agents_core::{AgentRecord, AgentStatus};
    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, Stdio};
    use std::sync::Mutex;

    /// Daemon child plus a thread draining its stderr into a
    /// shared buffer. The drain matters twice: an unread pipe
    /// can block the daemon once it fills, and the
    /// `listening` line in the drained stderr is the only
    /// signal that Primary recovery has finished (the pid
    /// record and local credential both land before it).
    struct Guard {
        child: Child,
        stderr: Arc<Mutex<String>>,
        drain: Option<std::thread::JoinHandle<()>>,
    }
    impl Guard {
        fn stderr_text(&self) -> String {
            self.stderr.lock().unwrap().clone()
        }
        fn listening(&self) -> bool {
            self.stderr_text().contains("listening on ws://")
        }
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            // Detach the drain: it ends on pipe EOF once the
            // child is dead, and joining here could block on
            // a grandchild still holding the pipe.
        }
    }

    fn spawn_daemon(home: &std::path::Path) -> Guard {
        let mut child = Command::new(env!("CARGO_BIN_EXE_agents-daemon"))
            .args(["--home"])
            .arg(home)
            .args(["--host", "127.0.0.1", "--port", "0"])
            // Every password-env spelling: an ambient
            // AGENTS_CORE_PASSWORD (the canonical one, and
            // the one this spawn previously forgot) would
            // make the daemons env-managed and change what
            // the credential assertions below observe.
            .env_remove("AGENTS_CORE_PASSWORD")
            .env_remove("PASEO_PASSWORD")
            .env_remove("AGENTS_DAEMON_PASSWORD")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn agents-daemon");
        let pipe = child.stderr.take().expect("daemon stderr pipe");
        let stderr = Arc::new(Mutex::new(String::new()));
        let drained = stderr.clone();
        let drain = std::thread::spawn(move || {
            for line in BufReader::new(pipe).lines() {
                let Ok(line) = line else { break };
                let mut buffer = drained.lock().unwrap();
                buffer.push_str(&line);
                buffer.push('\n');
            }
        });
        Guard {
            child,
            stderr,
            drain: Some(drain),
        }
    }

    fn wait_for(daemon: &mut Guard, what: &str, mut ready: impl FnMut(&Guard) -> bool) {
        let deadline = Instant::now() + TIMEOUT;
        while !ready(daemon) {
            if let Some(status) = daemon.child.try_wait().expect("poll daemon") {
                // The drain ends on EOF; join it so the
                // panic carries the daemon's full stderr.
                if let Some(drain) = daemon.drain.take() {
                    let _ = drain.join();
                }
                panic!(
                    "daemon exited ({status}) waiting for {what}: {}",
                    daemon.stderr_text()
                );
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}: {}",
                daemon.stderr_text()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    let home = tempfile::tempdir().expect("temp home");
    let mut first = spawn_daemon(home.path());
    let pid_path = home.path().join("paseo.pid");
    let credential_path = home.path().join("local-credential");
    // Wait for `listening`, not just the pid record +
    // credential: both land before Primary recovery, so
    // seeding the `running` record on those alone raced the
    // FIRST daemon's recovery repairing it, and the
    // unchanged-bytes assertion below then blamed the
    // second daemon for the first one's repair. `listening`
    // prints after recovery, so from here only a
    // wrongly-started second primary could touch the seed.
    wait_for(&mut first, "first daemon listening", |daemon| {
        daemon.listening() && pid_path.exists() && credential_path.exists()
    });
    let pid_record = std::fs::read(&pid_path).unwrap();
    let record: Value = serde_json::from_slice(&pid_record).unwrap();
    assert_eq!(record["pid"].as_u64(), Some(first.child.id() as u64));
    assert!(record["startedAt"]
        .as_str()
        .is_some_and(|at| !at.is_empty()));
    let credential = std::fs::read(&credential_path).unwrap();

    // Seed the state a wrongly-started second primary would
    // destroy: a `running` record its recovery would repair.
    let mut seeded = AgentRecord::new(
        "seeded-running".to_string(),
        "mock".into(),
        home.path().to_string_lossy().into_owned(),
    );
    seeded.last_status = AgentStatus::Running;
    let registry = AgentRegistry::new(home.path().to_path_buf());
    let seeded = registry.insert(seeded).unwrap();
    let record_path = registry.path_for(&seeded);
    let record_bytes = std::fs::read(&record_path).unwrap();

    // Second daemon, same home: exits promptly, naming the holder.
    let mut second = spawn_daemon(home.path());
    let deadline = Instant::now() + TIMEOUT;
    let status = loop {
        if let Some(status) = second.child.try_wait().expect("poll second daemon") {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "second daemon did not exit; the home lock did not refuse it"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(!status.success(), "second daemon exited {status}");
    // Exited before spawning anything, so its stderr pipe is
    // at EOF: join the drain and read the complete stderr.
    if let Some(drain) = second.drain.take() {
        drain.join().expect("second daemon stderr drain");
    }
    let stderr = second.stderr_text();
    assert!(stderr.contains("already owns home"), "{stderr}");
    assert!(
        stderr.contains(&format!("pid {}", first.child.id())),
        "{stderr}"
    );
    // Nothing was recovered or rotated.
    assert_eq!(std::fs::read(&record_path).unwrap(), record_bytes);
    assert_eq!(std::fs::read(&credential_path).unwrap(), credential);
    assert_eq!(std::fs::read(&pid_path).unwrap(), pid_record);

    // First daemon dies: the stale pid record must not block a
    // restart (the flock, not the record, is the authority).
    // Wait for `listening` again: pid record + credential
    // rotation land before recovery, so they alone do not
    // prove the restart actually serves.
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    let mut third = spawn_daemon(home.path());
    let third_pid = third.child.id() as u64;
    wait_for(&mut third, "restart over stale pid record", |daemon| {
        daemon.listening()
            && std::fs::read(&pid_path)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                .is_some_and(|record| record["pid"].as_u64() == Some(third_pid))
            && std::fs::read(&credential_path).is_ok_and(|bytes| bytes != credential)
    });
}

// ---------------------------------------------------------------------------
// Queue track (`agent.queue.list/withdraw/promote`, docs/agent-lifecycle.md)
// ---------------------------------------------------------------------------

/// Hold an agent's queue with Stop, then admit one queued prompt
/// that stays queued behind the hold. Returns once the held
/// queue holds exactly that one row.
///
/// The first prompt only creates the queue entry Stop can hold;
/// its admission receipt does not wait for dispatch (the daemon
/// acknowledges acceptance and spawns the turn). Stopping on the
/// receipt therefore races the drain: a Stop that lands before
/// the drain claims the seed row holds the queue with the seed
/// still in it, so the seeded row queues behind `seed` instead
/// of alone (and a Stop after the claim holds an empty queue).
/// Wait for the seed turn to settle — the queue snapshot carries
/// the seed row, queued or dispatching, until its turn is done,
/// so an empty snapshot is the settled state — before stopping.
async fn seed_held_queue(owner: &mut Client, agent_id: &str, message_id: &str) {
    async fn queue_list(owner: &mut Client, agent_id: &str, request_id: String) -> Value {
        owner
            .send(json!({
                "type": "agent.queue.list.request",
                "requestId": request_id,
                "agentId": agent_id,
            }))
            .await;
        owner.next_of_type("agent.queue.list.response").await
    }

    let first = prompt_frame(
        owner,
        json!({
            "type": "agent.prompt.request",
            "requestId": format!("seed-first-{message_id}"),
            "agentId": agent_id,
            "prompt": "seed",
            "activeTurnBehavior": "queue",
        }),
    )
    .await;
    assert_eq!(first["type"], "agent.prompt.response", "{first}");
    assert_eq!(first["payload"]["accepted"], true, "{first}");
    let deadline = Instant::now() + TIMEOUT;
    let mut attempt = 0usize;
    loop {
        let list = queue_list(
            owner,
            agent_id,
            format!("seed-settle-{message_id}-{attempt}"),
        )
        .await;
        if list["payload"]["messages"] == json!([]) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "seed turn for {message_id} never settled: {list}"
        );
        attempt += 1;
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    owner
        .send(json!({
            "type": "agent.stop.request",
            "requestId": format!("seed-stop-{message_id}"),
            "agentId": agent_id,
        }))
        .await;
    let stopped = owner.next_of_type("agent.stop.response").await;
    // The seed turn settled above, so Stop interrupts nothing;
    // it only holds the (empty) queue.
    assert_eq!(stopped["payload"]["interrupted"], false, "{stopped}");
    let queued = prompt_frame(
        owner,
        json!({
            "type": "agent.prompt.request",
            "requestId": format!("seed-queue-{message_id}"),
            "agentId": agent_id,
            "prompt": format!("queued {message_id}"),
            "activeTurnBehavior": "queue",
            "messageId": message_id,
        }),
    )
    .await;
    assert_eq!(queued["payload"]["status"], "queued", "{queued}");
    // Settled held state, exact: the one seeded row, not held
    // behind a stranded seed row and not dispatched.
    let list = queue_list(owner, agent_id, format!("seed-held-{message_id}")).await;
    assert_eq!(list["payload"]["held"], true, "{list}");
    assert_eq!(
        list["payload"]["messages"].as_array().unwrap().len(),
        1,
        "{list}"
    );
    assert_eq!(list["payload"]["messages"][0]["messageId"], message_id);
    assert_eq!(
        list["payload"]["messages"][0]["text"],
        format!("queued {message_id}")
    );
    assert_eq!(list["payload"]["messages"][0]["dispatching"], false);
}

#[tokio::test]
async fn queue_track_rpc_permissions_and_roundtrip() {
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    let info = hello_local(&mut owner, &daemon.home).await;
    assert_eq!(info["features"]["agentQueueTrack"], true);
    let agent_id = create_mock_agent(&mut owner, &daemon.home).await;
    seed_held_queue(&mut owner, &agent_id, "q1").await;

    // Owner subscribes: queue mutations fan out as
    // agent.queue.changed with the whole snapshot.
    owner
        .send(json!({
            "type": "agent.subscribe.request",
            "requestId": "q-sub",
            "agentId": agent_id,
        }))
        .await;
    owner.next_of_type("agent.subscribe.response").await;

    // workspace.read may list but not mutate.
    let (viewer_token, _, _) = pair_via_rpc(
        &mut owner,
        &daemon.url,
        json!(["daemon.read", "workspace.read"]),
    )
    .await;
    let mut viewer = Client::connect(&daemon.url).await;
    hello_credential(&mut viewer, &viewer_token).await;
    viewer
        .send(json!({
            "type": "agent.queue.list.request",
            "requestId": "q-list",
            "agentId": agent_id,
        }))
        .await;
    let list = viewer.next_of_type("agent.queue.list.response").await;
    assert_eq!(list["payload"]["agentId"], agent_id);
    assert_eq!(list["payload"]["held"], true, "{list}");
    assert_eq!(list["payload"]["messages"][0]["messageId"], "q1");
    assert_eq!(list["payload"]["messages"][0]["text"], "queued q1");
    assert_eq!(list["payload"]["messages"][0]["dispatching"], false);
    assert_eq!(list["payload"]["unchanged"], false);
    let cursor = list["payload"]["cursor"].as_str().unwrap().to_string();
    // Current sinceCursor: unchanged, no rows. Stale cursor: full.
    viewer
        .send(json!({
            "type": "agent.queue.list.request",
            "requestId": "q-list-cursor",
            "agentId": agent_id,
            "sinceCursor": cursor,
        }))
        .await;
    let unchanged = viewer.next_of_type("agent.queue.list.response").await;
    assert_eq!(unchanged["payload"]["unchanged"], true, "{unchanged}");
    assert_eq!(
        unchanged["payload"]["messages"].as_array().unwrap().len(),
        0
    );
    assert_eq!(unchanged["payload"]["cursor"], cursor);
    viewer
        .send(json!({
            "type": "agent.queue.list.request",
            "requestId": "q-list-stale",
            "agentId": agent_id,
            "sinceCursor": "foreign-epoch:0",
        }))
        .await;
    let full = viewer.next_of_type("agent.queue.list.response").await;
    assert_eq!(full["payload"]["unchanged"], false, "{full}");
    assert_eq!(full["payload"]["messages"][0]["messageId"], "q1");
    for (rpc, request_id) in [
        ("agent.queue.withdraw.request", "q-withdraw-denied"),
        ("agent.queue.promote.request", "q-promote-denied"),
    ] {
        viewer
            .send(json!({
                "type": rpc,
                "requestId": request_id,
                "agentId": agent_id,
                "messageId": "q1",
            }))
            .await;
        let err = viewer.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "permission_denied", "{rpc}: {err}");
    }

    // hub.execute alone may read and mutate: promote q1 (held,
    // idle: steer dispatches in queue order) and the owner sees
    // the queue.changed fan-out.
    let (hub_token, _, _) = pair_via_rpc(&mut owner, &daemon.url, json!(["hub.execute"])).await;
    let mut hub = Client::connect(&daemon.url).await;
    hello_credential(&mut hub, &hub_token).await;
    hub.send(json!({
        "type": "agent.queue.list.request",
        "requestId": "q-hub-list",
        "agentId": agent_id,
    }))
    .await;
    let list = hub.next_of_type("agent.queue.list.response").await;
    assert_eq!(list["payload"]["messages"][0]["messageId"], "q1");
    hub.send(json!({
        "type": "agent.queue.promote.request",
        "requestId": "q-hub-promote",
        "agentId": agent_id,
        "messageId": "q1",
        "activeTurnBehavior": "steer",
    }))
    .await;
    let promoted = hub.next_of_type("agent.queue.promote.response").await;
    assert_eq!(promoted["payload"]["accepted"], true, "{promoted}");
    assert_eq!(promoted["payload"]["queued"], false, "{promoted}");
    assert_eq!(promoted["payload"]["status"], "dispatched");
    assert!(promoted["payload"]["error"].is_null(), "{promoted}");
    assert!(promoted["payload"]["code"].is_null(), "{promoted}");
    assert_eq!(promoted["payload"]["canceled"], false, "{promoted}");
    let changed = owner.next_of_type("agent.queue.changed").await;
    assert_eq!(changed["payload"]["agentId"], agent_id);

    // Owner withdraw roundtrip: seed another held row, withdraw
    // it, list empty, and a second withdraw/promote answers
    // queue_message_not_found. The withdrawn messageId stays
    // spent: resubmitting it answers duplicate.
    seed_held_queue(&mut owner, &agent_id, "q2").await;
    owner
        .send(json!({
            "type": "agent.queue.withdraw.request",
            "requestId": "q-withdraw",
            "agentId": agent_id,
            "messageId": "q2",
        }))
        .await;
    let withdrawn = owner.next_of_type("agent.queue.withdraw.response").await;
    assert_eq!(withdrawn["payload"]["withdrawn"], true, "{withdrawn}");
    assert_eq!(withdrawn["payload"]["message"]["text"], "queued q2");
    owner
        .send(json!({
            "type": "agent.queue.list.request",
            "requestId": "q-list-empty",
            "agentId": agent_id,
        }))
        .await;
    let list = owner.next_of_type("agent.queue.list.response").await;
    assert_eq!(list["payload"]["messages"], json!([]), "{list}");
    for (rpc, request_id) in [
        ("agent.queue.withdraw.request", "q-withdraw-again"),
        ("agent.queue.promote.request", "q-promote-gone"),
    ] {
        owner
            .send(json!({
                "type": rpc,
                "requestId": request_id,
                "agentId": agent_id,
                "messageId": "q2",
            }))
            .await;
        let err = owner.next_of_type("rpc_error").await;
        assert_eq!(
            err["error"]["code"], "queue_message_not_found",
            "{rpc}: {err}"
        );
    }
    let retry = prompt_frame(
        &mut owner,
        json!({
            "type": "agent.prompt.request",
            "requestId": "q-retry-q2",
            "agentId": agent_id,
            "prompt": "queued q2",
            "activeTurnBehavior": "queue",
            "messageId": "q2",
        }),
    )
    .await;
    assert_eq!(retry["payload"]["status"], "duplicate", "{retry}");

    // Unknown agent and invalid promote behaviour are explicit.
    owner
        .send(json!({
            "type": "agent.queue.list.request",
            "requestId": "q-list-missing",
            "agentId": "no-such-agent",
        }))
        .await;
    let err = owner.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "agent_not_found", "{err}");
    owner
        .send(json!({
            "type": "agent.queue.promote.request",
            "requestId": "q-promote-invalid",
            "agentId": agent_id,
            "messageId": "q2",
            "activeTurnBehavior": "queue",
        }))
        .await;
    let err = owner.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");

    viewer.close().await;
    hub.close().await;
    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn schedule_rpc_permission_matrix_and_target_shapes() {
    // docs/permissions.md: schedule.list needs
    // workspace.read|automation.manage|hub.execute; mutations
    // need automation.manage|hub.execute. workspace.write alone
    // (the previous gate) neither lists nor mutates.
    let daemon = start_daemon().await;
    let mut owner = Client::connect(&daemon.url).await;
    hello_local(&mut owner, &daemon.home).await;
    let cwd = daemon.home.path().to_string_lossy().into_owned();
    let agent_id = create_mock_agent(&mut owner, &daemon.home).await;

    async fn rpc(client: &mut Client, frame: Value, response: &str) -> Value {
        client.send(frame).await;
        client.next_of_type(response).await
    }
    async fn denied(client: &mut Client, frame: Value) {
        let label = frame["type"].clone();
        client.send(frame).await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "permission_denied", "{label}: {err}");
    }
    let create_body = |request_id: &str, target: Value| {
        json!({
            "type": "schedule.create.request",
            "requestId": request_id,
            "prompt": "scheduled ping",
            "cadence": { "type": "every", "everyMs": 3600000 },
            "target": target,
        })
    };

    // Owner creates with the documented nested target + name/maxRuns.
    let mut body = create_body(
        "s-owner-create",
        json!({
            "type": "new-agent",
            "config": {
                "provider": "mock", "cwd": cwd, "thinkingOptionId": "high",
                "title": "Nightly", "systemPrompt": "be terse",
                "featureValues": { "fast_mode": true },
                "mcpServers": { "docs": { "type": "stdio", "command": "docs-mcp" } }
            }
        }),
    );
    body["name"] = json!("nightly");
    body["maxRuns"] = json!(3);
    let created = rpc(&mut owner, body, "schedule.create.response").await;
    let owner_schedule = created["payload"]["schedule"]["id"]
        .as_str()
        .expect("schedule id")
        .to_string();
    assert_eq!(created["payload"]["schedule"]["name"], "nightly");
    assert_eq!(created["payload"]["schedule"]["maxRuns"], 3);
    assert_eq!(
        created["payload"]["schedule"]["target"]["config"]["thinkingOptionId"],
        "high"
    );

    // Validation: empty prompt/provider/cwd, blank optional
    // strings (name/model/modeId/thinkingOptionId/title/
    // systemPrompt/agentId — MCP parity, previously stored and
    // failing every run), and a missing target agent are
    // invalid_request/agent_not_found, never persisted.
    for (request_id, mut frame) in [
        (
            "s-empty-prompt",
            create_body(
                "s-empty-prompt",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd } }),
            ),
        ),
        (
            "s-empty-provider",
            create_body(
                "s-empty-provider",
                json!({ "type": "new-agent", "config": { "provider": " ", "cwd": cwd } }),
            ),
        ),
        (
            "s-empty-cwd",
            create_body(
                "s-empty-cwd",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": "" } }),
            ),
        ),
        (
            "s-missing-agent",
            create_body(
                "s-missing-agent",
                json!({ "type": "agent", "agentId": "no-such-agent" }),
            ),
        ),
        (
            "s-blank-agent-id",
            create_body(
                "s-blank-agent-id",
                json!({ "type": "agent", "agentId": "  " }),
            ),
        ),
        (
            "s-blank-model",
            create_body(
                "s-blank-model",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd, "model": " " } }),
            ),
        ),
        (
            "s-blank-mode",
            create_body(
                "s-blank-mode",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd, "modeId": "" } }),
            ),
        ),
        (
            "s-blank-thinking",
            create_body(
                "s-blank-thinking",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd, "thinkingOptionId": " " } }),
            ),
        ),
        (
            "s-blank-title",
            create_body(
                "s-blank-title",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd, "title": "" } }),
            ),
        ),
        (
            "s-blank-system-prompt",
            create_body(
                "s-blank-system-prompt",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd, "systemPrompt": " " } }),
            ),
        ),
        (
            "s-blank-flat-thinking",
            create_body(
                "s-blank-flat-thinking",
                json!({ "type": "new-agent", "provider": "mock", "cwd": cwd, "thinking_option_id": " " }),
            ),
        ),
        ("s-blank-name", {
            let mut frame = create_body(
                "s-blank-name",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd } }),
            );
            frame["name"] = json!("  ");
            frame
        }),
        ("s-blank-cron", {
            let mut frame = create_body(
                "s-blank-cron",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd } }),
            );
            frame["cadence"] = json!({ "type": "cron", "expression": " " });
            frame
        }),
        ("s-blank-timezone", {
            let mut frame = create_body(
                "s-blank-timezone",
                json!({ "type": "new-agent", "config": { "provider": "mock", "cwd": cwd } }),
            );
            frame["cadence"] =
                json!({ "type": "cron", "expression": "0 9 * * *", "timezone": " " });
            frame
        }),
    ] {
        if request_id == "s-empty-prompt" {
            frame["prompt"] = json!("  ");
        }
        owner.send(frame).await;
        let err = owner.next_of_type("rpc_error").await;
        let expected = if request_id == "s-missing-agent" {
            "agent_not_found"
        } else {
            "invalid_request"
        };
        assert_eq!(err["error"]["code"], expected, "{request_id}: {err}");
    }

    // Blank update fields are invalid_request and leave the
    // record untouched; clearing the name with null still works.
    for (request_id, mut frame) in [
        // Empty update: core refuses the no-op on this surface too.
        ("s-update-empty", json!({})),
        ("s-update-blank-name", json!({ "name": "  " })),
        ("s-update-blank-prompt", json!({ "prompt": "" })),
        (
            "s-update-blank-cron",
            json!({ "cadence": { "type": "cron", "expression": " " } }),
        ),
        (
            "s-update-blank-timezone",
            json!({ "cadence": { "type": "cron", "expression": "0 9 * * *", "timezone": "" } }),
        ),
    ] {
        frame["type"] = json!("schedule.update.request");
        frame["requestId"] = json!(request_id);
        frame["scheduleId"] = json!(owner_schedule);
        owner.send(frame).await;
        let err = owner.next_of_type("rpc_error").await;
        assert_eq!(
            err["error"]["code"], "invalid_request",
            "{request_id}: {err}"
        );
    }
    let listed = rpc(
        &mut owner,
        json!({ "type": "schedule.list.request", "requestId": "s-list-after-blanks" }),
        "schedule.list.response",
    )
    .await;
    let schedules = listed["payload"]["schedules"].as_array().unwrap();
    assert_eq!(schedules.len(), 1, "blank creates persisted: {listed}");
    assert_eq!(
        schedules[0]["name"], "nightly",
        "blank update mutated: {listed}"
    );
    assert_eq!(schedules[0]["prompt"], "scheduled ping", "{listed}");

    // Strict target keys + recursive attachments: agent-creation
    // fields inside the target/config and nested
    // images/attachments on create/update are refused naming
    // the field/path, never silently dropped or persisted.
    for (request_id, frame, code, needle) in [
        (
            "s-config-workspace-id",
            create_body(
                "s-config-workspace-id",
                json!({ "type": "new-agent", "config": {
                    "provider": "mock", "cwd": cwd, "workspaceId": "w1" } }),
            ),
            "invalid_request",
            "workspaceId",
        ),
        (
            "s-config-agent-fields",
            create_body(
                "s-config-agent-fields",
                json!({ "type": "new-agent", "config": {
                    "provider": "mock", "cwd": cwd, "background": true,
                    "autoArchive": true, "notifyOnFinish": false } }),
            ),
            "invalid_request",
            "notifyOnFinish",
        ),
        (
            "s-agent-target-background",
            create_body(
                "s-agent-target-background",
                json!({ "type": "agent", "agentId": agent_id, "background": true }),
            ),
            "invalid_request",
            "background",
        ),
        (
            "s-config-images",
            create_body(
                "s-config-images",
                json!({ "type": "new-agent", "config": {
                    "provider": "mock", "cwd": cwd,
                    "images": [{ "data": "AA==" }] } }),
            ),
            "attachments_unsupported",
            "target.config.images",
        ),
        (
            "s-flat-attachments",
            create_body(
                "s-flat-attachments",
                json!({ "type": "new-agent", "provider": "mock", "cwd": cwd,
                    "attachments": [{ "id": "f1" }] }),
            ),
            "attachments_unsupported",
            "target.attachments",
        ),
        (
            "s-update-nested-images",
            json!({
                "type": "schedule.update.request",
                "requestId": "s-update-nested-images",
                "scheduleId": owner_schedule,
                "prompt": "must not apply",
                "target": { "type": "new-agent", "config": {
                    "provider": "mock", "cwd": cwd, "images": [{}] } },
            }),
            "attachments_unsupported",
            "target.config.images",
        ),
    ] {
        owner.send(frame).await;
        let err = owner.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], code, "{request_id}: {err}");
        assert!(
            err["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains(needle)),
            "{request_id} must name {needle}: {err}"
        );
    }
    let listed = rpc(
        &mut owner,
        json!({ "type": "schedule.list.request", "requestId": "s-list-after-strict" }),
        "schedule.list.response",
    )
    .await;
    let schedules = listed["payload"]["schedules"].as_array().unwrap();
    assert_eq!(schedules.len(), 1, "strict creates persisted: {listed}");
    assert_eq!(
        schedules[0]["prompt"], "scheduled ping",
        "nested-attachment update mutated: {listed}"
    );

    // workspace.read: list only.
    let (reader_token, _, _) =
        pair_via_rpc(&mut owner, &daemon.url, json!(["workspace.read"])).await;
    let mut reader = Client::connect(&daemon.url).await;
    hello_credential(&mut reader, &reader_token).await;
    let listed = rpc(
        &mut reader,
        json!({ "type": "schedule.list.request", "requestId": "s-reader-list" }),
        "schedule.list.response",
    )
    .await;
    assert_eq!(listed["payload"]["schedules"].as_array().unwrap().len(), 1);
    for frame in [
        create_body(
            "s-reader-create",
            json!({ "type": "agent", "agentId": agent_id }),
        ),
        json!({ "type": "schedule.update.request", "requestId": "s-reader-update", "scheduleId": owner_schedule, "prompt": "x" }),
        json!({ "type": "schedule.pause.request", "requestId": "s-reader-pause", "scheduleId": owner_schedule }),
        json!({ "type": "schedule.resume.request", "requestId": "s-reader-resume", "scheduleId": owner_schedule }),
        json!({ "type": "schedule.delete.request", "requestId": "s-reader-delete", "scheduleId": owner_schedule }),
    ] {
        denied(&mut reader, frame).await;
    }

    // workspace.write and daemon.read: neither list nor mutate.
    for (label, permissions) in [
        ("writer", json!(["workspace.write"])),
        ("daemon", json!(["daemon.read"])),
    ] {
        let (token, _, _) = pair_via_rpc(&mut owner, &daemon.url, permissions).await;
        let mut client = Client::connect(&daemon.url).await;
        hello_credential(&mut client, &token).await;
        denied(
            &mut client,
            json!({ "type": "schedule.list.request", "requestId": format!("s-{label}-list") }),
        )
        .await;
        denied(
            &mut client,
            create_body(
                &format!("s-{label}-create"),
                json!({ "type": "agent", "agentId": agent_id }),
            ),
        )
        .await;
        denied(
            &mut client,
            json!({ "type": "schedule.delete.request", "requestId": format!("s-{label}-delete"), "scheduleId": owner_schedule }),
        )
        .await;
        client.close().await;
    }

    // automation.manage alone and hub.execute alone: list plus
    // the full mutation set on their own schedule. Automation
    // creates via the legacy flat snake_case target (rewritten to
    // the doc shape); hub targets the existing agent.
    for (label, permission, target) in [
        (
            "automation",
            "automation.manage",
            json!({
                "type": "new-agent", "provider": "mock", "cwd": cwd,
                "thinking_option_id": "low", "system_prompt": "flat"
            }),
        ),
        (
            "hub",
            "hub.execute",
            json!({ "type": "agent", "agentId": agent_id }),
        ),
    ] {
        let (token, _, _) = pair_via_rpc(&mut owner, &daemon.url, json!([permission])).await;
        let mut client = Client::connect(&daemon.url).await;
        hello_credential(&mut client, &token).await;
        rpc(
            &mut client,
            json!({ "type": "schedule.list.request", "requestId": format!("s-{label}-list") }),
            "schedule.list.response",
        )
        .await;
        let created = rpc(
            &mut client,
            create_body(&format!("s-{label}-create"), target),
            "schedule.create.response",
        )
        .await;
        let id = created["payload"]["schedule"]["id"]
            .as_str()
            .expect("schedule id")
            .to_string();
        if label == "automation" {
            assert_eq!(
                created["payload"]["schedule"]["target"]["config"]["thinkingOptionId"], "low",
                "flat snake_case rewrites to doc shape: {created}"
            );
            assert_eq!(
                created["payload"]["schedule"]["target"]["config"]["systemPrompt"],
                "flat"
            );
        }
        let updated = rpc(
            &mut client,
            json!({ "type": "schedule.update.request", "requestId": format!("s-{label}-update"), "scheduleId": id, "prompt": "updated" }),
            "schedule.update.response",
        )
        .await;
        assert_eq!(updated["payload"]["schedule"]["prompt"], "updated");
        let paused = rpc(
            &mut client,
            json!({ "type": "schedule.pause.request", "requestId": format!("s-{label}-pause"), "scheduleId": id }),
            "schedule.pause.response",
        )
        .await;
        assert_eq!(paused["payload"]["schedule"]["status"], "paused");
        let resumed = rpc(
            &mut client,
            json!({ "type": "schedule.resume.request", "requestId": format!("s-{label}-resume"), "scheduleId": id }),
            "schedule.resume.response",
        )
        .await;
        assert_eq!(resumed["payload"]["schedule"]["status"], "active");
        rpc(
            &mut client,
            json!({ "type": "schedule.delete.request", "requestId": format!("s-{label}-delete"), "scheduleId": id }),
            "schedule.delete.response",
        )
        .await;
        client.close().await;
    }

    reader.close().await;
    owner.close().await;
    let _ = daemon.shutdown.send(());
}

#[tokio::test]
async fn daemon_config_get_update_permissions_redaction_and_classification() {
    let daemon = start_daemon_seeded(
        Some(
            r#"{"version":1,"futureSection":{"x":1},"daemon":{"listen":"127.0.0.1:6767","auth":{"password":"$2b$stored-hash"}},"agents":{"providers":{"claude":{"label":"Claude","env":{"ANTHROPIC_API_KEY":"sk-secret"}}}}}"#,
        ),
        |_| {},
    )
    .await;
    let mut owner = Client::connect(&daemon.url).await;
    let info = hello_local(&mut owner, &daemon.home).await;
    assert_eq!(info["features"]["daemonConfig"], true);

    // get: daemon.read, secrets redacted, relay flag mirrored
    // at its effective default, nothing pending restart.
    owner
        .send(json!({ "type": "daemon.config.get.request", "requestId": "cfg-1" }))
        .await;
    let got = owner.next_of_type("daemon.config.get.response").await;
    let config = &got["payload"]["config"];
    assert_eq!(config["daemon"]["auth"]["password"], "[redacted]");
    assert_eq!(
        config["agents"]["providers"]["claude"]["env"]["ANTHROPIC_API_KEY"],
        "[redacted]"
    );
    assert_eq!(config["relay"]["requireProtectedSecurity"], true);
    assert_eq!(config["daemon"]["relay"]["requireProtectedSecurity"], true);
    assert_eq!(got["payload"]["restartRequired"], json!([]));
    assert!(
        !got.to_string().contains("sk-secret") && !got.to_string().contains("$2b$stored-hash"),
        "secrets never leave the daemon: {got}"
    );

    // A daemon.read principal reads but cannot update; a
    // workspace.read principal cannot even read config.
    let (reader_token, _, _) = pair_via_rpc(&mut owner, &daemon.url, json!(["daemon.read"])).await;
    let mut reader = Client::connect(&daemon.url).await;
    hello_credential(&mut reader, &reader_token).await;
    reader
        .send(json!({ "type": "daemon.config.get.request", "requestId": "cfg-2" }))
        .await;
    reader.next_of_type("daemon.config.get.response").await;
    reader
        .send(json!({
            "type": "daemon.config.update.request",
            "requestId": "cfg-3",
            "patch": { "daemon": { "appendSystemPrompt": "nope" } },
        }))
        .await;
    let denied = reader.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    reader.close().await;

    let (viewer_token, _, _) =
        pair_via_rpc(&mut owner, &daemon.url, json!(["workspace.read"])).await;
    let mut viewer = Client::connect(&daemon.url).await;
    hello_credential(&mut viewer, &viewer_token).await;
    viewer
        .send(json!({ "type": "daemon.config.get.request", "requestId": "cfg-4" }))
        .await;
    let denied = viewer.next_of_type("rpc_error").await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    viewer.close().await;

    // Mixed sparse patch: the live field applies, the listen
    // change and the relay opt-out map/classify per contract,
    // and only the requested fields are written.
    owner
        .send(json!({
            "type": "daemon.config.update.request",
            "requestId": "cfg-5",
            "patch": {
                "daemon": {
                    "listen": "127.0.0.1:7001",
                    "appendSystemPrompt": "be terse",
                },
                "relay": { "requireProtectedSecurity": false },
            },
        }))
        .await;
    let updated = owner.next_of_type("daemon.config.update.response").await;
    assert_eq!(
        updated["payload"]["applied"],
        json!(["daemon.appendSystemPrompt"])
    );
    // No relay transport consumes the flag: stored-no-consumer,
    // not applied and not restart-required.
    assert_eq!(
        updated["payload"]["storedNoConsumer"],
        json!(["daemon.relay.requireProtectedSecurity"])
    );
    assert_eq!(
        updated["payload"]["restartRequired"],
        json!(["daemon.listen"])
    );
    assert_eq!(
        updated["payload"]["config"]["relay"]["requireProtectedSecurity"],
        false
    );
    let stored: Value = serde_json::from_str(
        &std::fs::read_to_string(daemon.home.path().join("config.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        stored["futureSection"],
        json!({"x": 1}),
        "unknown preserved"
    );
    assert_eq!(stored["daemon"]["listen"], "127.0.0.1:7001");
    assert_eq!(
        stored["daemon"]["relay"],
        json!({"requireProtectedSecurity": false}),
        "relay patch maps to the stored daemon.relay path"
    );
    assert!(stored.get("relay").is_none(), "no top-level relay stored");
    assert!(
        stored["daemon"].get("git").is_none() && stored.get("pluginsEnabled").is_none(),
        "no defaults leak into the file: {stored}"
    );
    assert_eq!(
        stored["agents"]["providers"]["claude"]["env"]["ANTHROPIC_API_KEY"], "sk-secret",
        "redaction is read-only; the file keeps the real value"
    );

    // Malformed patches are invalid_request and leave the file
    // byte-for-byte unchanged, password patching included.
    let before = std::fs::read_to_string(daemon.home.path().join("config.json")).unwrap();
    for patch in [
        json!({ "daemon": { "listen": "bogus" } }),
        json!({ "daemon": { "auth": { "password": "plaintext" } } }),
        json!({ "relay": { "requireProtectedSecurity": "false" } }),
        json!({ "agents": { "providers": { "claude": { "env": { "ANTHROPIC_API_KEY": "[redacted]" } } } } }),
    ] {
        owner
            .send(json!({
                "type": "daemon.config.update.request",
                "requestId": "cfg-bad",
                "patch": patch,
            }))
            .await;
        let err = owner.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "invalid_request", "{err}");
        assert_eq!(
            std::fs::read_to_string(daemon.home.path().join("config.json")).unwrap(),
            before,
            "file unchanged after malformed patch"
        );
    }
    // A missing/non-object patch is malformed too.
    owner
        .send(json!({ "type": "daemon.config.update.request", "requestId": "cfg-6" }))
        .await;
    let err = owner.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request");

    // Null removal restores defaults and clears pending
    // restart paths back at their launch values.
    owner
        .send(json!({
            "type": "daemon.config.update.request",
            "requestId": "cfg-7",
            "patch": {
                "daemon": { "listen": "127.0.0.1:6767", "appendSystemPrompt": null },
                "relay": { "requireProtectedSecurity": null },
            },
        }))
        .await;
    let reverted = owner.next_of_type("daemon.config.update.response").await;
    assert_eq!(reverted["payload"]["restartRequired"], json!([]));
    assert_eq!(
        reverted["payload"]["config"]["relay"]["requireProtectedSecurity"], true,
        "removal restores the fail-closed default"
    );

    // Provider patch classification through the registry
    // rebuild: the known registry path (label) and the live
    // disallowedTools apply; a far-unknown override key,
    // options.clientCapabilities, and options.rpcTimeoutMs
    // on claude (Pi-only) have no consumer and stay
    // stored-no-consumer, never applied.
    owner
        .send(json!({
            "type": "daemon.config.update.request",
            "requestId": "cfg-8",
            "patch": { "agents": { "providers": { "claude": {
                "label": "Claude 2",
                "futureKnob": 3,
                "disallowedTools": ["WebSearch"],
                "options": {
                    "rpcTimeoutMs": 5000,
                    "clientCapabilities": { "fs": true },
                },
            } } } },
        }))
        .await;
    let provider = owner.next_of_type("daemon.config.update.response").await;
    assert_eq!(
        provider["payload"]["applied"],
        json!([
            "agents.providers.claude.disallowedTools",
            "agents.providers.claude.label",
        ]),
        "{provider}"
    );
    assert_eq!(provider["payload"]["restartRequired"], json!([]));
    assert_eq!(
        provider["payload"]["storedNoConsumer"],
        json!([
            "agents.providers.claude.futureKnob",
            "agents.providers.claude.options.clientCapabilities.fs",
            "agents.providers.claude.options.rpcTimeoutMs",
        ]),
        "{provider}"
    );

    owner.close().await;
    let _ = daemon.shutdown.send(());
}

/// A refused bind (policy or port) happens before Primary
/// recovery/dispatch: no running-record repair, no local
/// credential, no discovery record. Real binary.
#[cfg(unix)]
#[test]
fn refused_bind_has_no_primary_side_effects() {
    use agents_core::registry::AgentRegistry;
    use agents_core::{AgentRecord, AgentStatus};
    use std::process::{Command, Stdio};

    let home = tempfile::tempdir().expect("temp home");
    let mut seeded = AgentRecord::new(
        "seeded-running".to_string(),
        "mock".into(),
        home.path().to_string_lossy().into_owned(),
    );
    seeded.last_status = AgentStatus::Running;
    let registry = AgentRegistry::new(home.path().to_path_buf());
    let seeded = registry.insert(seeded).unwrap();
    let record_path = registry.path_for(&seeded);
    let record_bytes = std::fs::read(&record_path).unwrap();

    // Occupy a port, then ask the daemon for it.
    let blocker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = blocker.local_addr().unwrap().port().to_string();
    for args in [
        vec!["--host", "127.0.0.1", "--port", port.as_str()],
        vec!["--host", "0.0.0.0", "--port", "0", "--unsafe-disable-auth"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_agents-daemon"))
            .arg("--home")
            .arg(home.path())
            .args(&args)
            .env_remove("PASEO_PASSWORD")
            .env_remove("AGENTS_DAEMON_PASSWORD")
            .env_remove("AGENTS_CORE_PASSWORD")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .expect("run agents-daemon");
        assert!(
            !output.status.success(),
            "daemon unexpectedly started with {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            std::fs::read(&record_path).unwrap(),
            record_bytes,
            "refused bind must not run Primary recovery ({args:?})"
        );
        assert!(
            !home.path().join("local-credential").exists(),
            "refused bind must not write a local credential ({args:?})"
        );
        assert!(
            !home.path().join("daemon-listen.json").exists(),
            "refused bind must not write discovery ({args:?})"
        );
    }
}

/// Corrupt persisted identity / config refuse daemon start
/// instead of silently rotating the server id or defaulting
/// the config. Real binary. Config-load exit follows the
/// typed taxonomy (`cli_exit_code`), not a blanket 2: corrupt
/// JSON is a serialization error, exit 1 — same as the CLI
/// and agents-mcp.
#[cfg(unix)]
#[test]
fn corrupt_identity_or_config_refuses_daemon_start() {
    use std::process::{Command, Stdio};
    for (file, contents, needle, exit) in [
        ("server-id", "bad id with spaces\n", "server identity", 2),
        ("config.json", "{not json", "config.json", 1),
    ] {
        let home = tempfile::tempdir().expect("temp home");
        std::fs::write(home.path().join(file), contents).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_agents-daemon"))
            .arg("--home")
            .arg(home.path())
            .args(["--host", "127.0.0.1", "--port", "0"])
            .env_remove("PASEO_PASSWORD")
            .env_remove("AGENTS_DAEMON_PASSWORD")
            .env_remove("AGENTS_CORE_PASSWORD")
            .env_remove("AGENTS_CORE_SERVER_ID")
            .env_remove("PASEO_SERVER_ID")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .expect("run agents-daemon");
        assert_eq!(
            output.status.code(),
            Some(exit),
            "daemon exit with corrupt {file}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(needle),
            "stderr must name the problem ({file}): {}",
            String::from_utf8_lossy(&output.stderr)
        );
        // Identity file is never rewritten/rotated.
        assert_eq!(
            std::fs::read_to_string(home.path().join(file)).unwrap(),
            contents
        );
        assert!(!home.path().join("local-credential").exists());
    }
}

/// A present-but-non-UTF-8 password variable refuses daemon
/// start instead of reading as "no password configured"
/// (fail-open for password login and the non-loopback bind
/// policy). Real binary, both the standard spelling and a
/// custom `--password-env` name.
#[cfg(unix)]
#[test]
fn non_utf8_password_env_refuses_daemon_start() {
    use std::os::unix::ffi::OsStringExt;
    use std::process::{Command, Stdio};
    let bad = std::ffi::OsString::from_vec(vec![0xff, 0xfe]);
    for (args, var, needle) in [
        (vec![], "AGENTS_CORE_PASSWORD", "AGENTS_CORE_PASSWORD"),
        (
            vec!["--password-env", "CUSTOM_PW_XYZ"],
            "CUSTOM_PW_XYZ",
            "CUSTOM_PW_XYZ",
        ),
    ] {
        let home = tempfile::tempdir().expect("temp home");
        let output = Command::new(env!("CARGO_BIN_EXE_agents-daemon"))
            .arg("--home")
            .arg(home.path())
            .args(["--host", "127.0.0.1", "--port", "0"])
            .args(&args)
            .env(var, &bad)
            .env_remove("PASEO_PASSWORD")
            .env_remove("AGENTS_DAEMON_PASSWORD")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .expect("run agents-daemon");
        assert!(
            !output.status.success(),
            "daemon started with non-UTF-8 {var}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(needle)
                && String::from_utf8_lossy(&output.stderr).contains("UTF-8"),
            "{var}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!home.path().join("local-credential").exists());
    }
}

/// Env home parity with CLI/MCP: blank `AGENTS_CORE_HOME`
/// with no legacy home and tilde spellings are exit 2 naming
/// the variable (no literal `~` home); blank primary with a
/// usable legacy `PASEO_HOME` resolves to the legacy home
/// (proven by its corrupt config refusing start).
#[test]
fn env_home_parity_blank_legacy_and_tilde() {
    use std::process::{Command, Stdio};
    let run = |primary: &str, legacy: Option<&std::path::Path>| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_agents-daemon"));
        cmd.args(["--host", "127.0.0.1", "--port", "0"])
            .env("AGENTS_CORE_HOME", primary)
            .env_remove("AGENTS_CORE_PASSWORD")
            .env_remove("PASEO_PASSWORD")
            .env_remove("AGENTS_DAEMON_PASSWORD")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        match legacy {
            Some(path) => {
                cmd.env("PASEO_HOME", path);
            }
            None => {
                cmd.env_remove("PASEO_HOME");
            }
        }
        cmd.output().expect("run agents-daemon")
    };
    for (primary, needle) in [
        ("", "AGENTS_CORE_HOME"),
        ("   ", "AGENTS_CORE_HOME"),
        ("~/agents", "AGENTS_CORE_HOME"),
    ] {
        let out = run(primary, None);
        assert_eq!(out.status.code(), Some(2), "{primary:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(needle),
            "{primary:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // Blank primary + legacy home: legacy wins. Corrupt
    // config exit is the typed serialization exit 1, not 2.
    let legacy = tempfile::tempdir().expect("legacy home");
    std::fs::write(legacy.path().join("config.json"), "{not json").unwrap();
    let out = run("", Some(legacy.path()));
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("config.json"),
        "legacy home must be the resolved home: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    // Tilde legacy is an error naming PASEO_HOME.
    let out = run("", Some(std::path::Path::new("~/agents")));
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("PASEO_HOME"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn agent_create_notify_on_finish_strict_and_applied() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    // Wrong-typed notifyOnFinish: invalid_request, no agent.
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "notify-bad",
            "provider": "mock",
            "cwd": daemon.home.path().to_string_lossy(),
            "notifyOnFinish": "no",
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    // notifyOnFinish:false applies (opt-out label stamped).
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "notify-off",
            "provider": "mock",
            "cwd": daemon.home.path().to_string_lossy(),
            "notifyOnFinish": false,
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    let labels = &created["payload"]["agent"]["labels"];
    assert_eq!(
        labels["paseo.notify-on-finish"], "false",
        "notify opt-out stamped: {created}"
    );
    client.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

#[tokio::test]
async fn agent_prompt_notify_on_finish_strict_persistent_and_gated() {
    // Routed MCP send_agent_message forwards notifyOnFinish to
    // agent.prompt: false must persist on the agent (later
    // prompts omitting it stay silent), true re-enables, a
    // wrong-typed value is invalid_request with no admission
    // (its messageId stays retryable), and the field rides the
    // prompt's own workspace.write|hub.execute gate.
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    let agent_id = create_mock_agent(&mut client, &daemon.home).await;

    async fn labels(client: &mut Client, agent_id: &str) -> Value {
        client
            .send(json!({
                "type": "agent.list.request",
                "requestId": "notify-labels",
                "includeArchived": true,
                "includeBackground": true,
            }))
            .await;
        let listed = client.next_of_type("agent.list.response").await;
        listed["payload"]["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"] == agent_id)
            .unwrap_or_else(|| panic!("agent listed: {listed}"))["labels"]
            .clone()
    }
    async fn prompt(client: &mut Client, body: Value) -> Value {
        client.send(body).await;
        loop {
            let frame = client.next().await;
            if frame["type"] == "agent.prompt.response" || frame["type"] == "rpc_error" {
                return frame;
            }
        }
    }

    // workspace.read alone cannot prompt, notify flag or not,
    // and the refused attempt stamps nothing.
    let (reader_token, _, _) =
        pair_via_rpc(&mut client, &daemon.url, json!(["workspace.read"])).await;
    let mut reader = Client::connect(&daemon.url).await;
    hello_credential(&mut reader, &reader_token).await;
    let denied = prompt(
        &mut reader,
        json!({
            "type": "agent.prompt.request",
            "requestId": "notify-reader",
            "agentId": agent_id,
            "prompt": "hi",
            "notifyOnFinish": false,
        }),
    )
    .await;
    assert_eq!(denied["error"]["code"], "permission_denied", "{denied}");
    reader.close().await;
    assert!(
        labels(&mut client, &agent_id).await["paseo.notify-on-finish"].is_null(),
        "denied prompt must not stamp the opt-out"
    );

    // Wrong-typed notifyOnFinish: invalid_request, no mutation,
    // and the messageId is not claimed (retry below succeeds).
    let bad = prompt(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "notify-bad",
            "agentId": agent_id,
            "prompt": "hi",
            "messageId": "notify-msg-1",
            "notifyOnFinish": "no",
        }),
    )
    .await;
    assert_eq!(bad["error"]["code"], "invalid_request", "{bad}");
    assert!(
        labels(&mut client, &agent_id).await["paseo.notify-on-finish"].is_null(),
        "rejected prompt must not stamp the opt-out"
    );

    // false applies before admission and persists.
    let accepted = prompt(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "notify-off",
            "agentId": agent_id,
            "prompt": "hi",
            "messageId": "notify-msg-1",
            "notifyOnFinish": false,
        }),
    )
    .await;
    assert_eq!(accepted["type"], "agent.prompt.response", "{accepted}");
    assert_eq!(
        labels(&mut client, &agent_id).await["paseo.notify-on-finish"],
        "false"
    );

    // A later prompt omitting the flag stays silent: the
    // opt-out is still stamped after it is accepted.
    let accepted = prompt(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "notify-later",
            "agentId": agent_id,
            "prompt": "again",
        }),
    )
    .await;
    assert_eq!(accepted["type"], "agent.prompt.response", "{accepted}");
    assert_eq!(
        labels(&mut client, &agent_id).await["paseo.notify-on-finish"],
        "false",
        "omitted notifyOnFinish must not re-enable"
    );

    // Explicit true re-enables (label cleared).
    let accepted = prompt(
        &mut client,
        json!({
            "type": "agent.prompt.request",
            "requestId": "notify-on",
            "agentId": agent_id,
            "prompt": "again",
            "notifyOnFinish": true,
        }),
    )
    .await;
    assert_eq!(accepted["type"], "agent.prompt.response", "{accepted}");
    assert!(
        labels(&mut client, &agent_id).await["paseo.notify-on-finish"].is_null(),
        "true must clear the opt-out"
    );
    client.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

/// Loop-51 parity bundle, daemon RPC side: with
/// `pluginsEnabled: false` the list is empty success and a
/// named plugin is `plugins_disabled` (call and reload alike);
/// forge poll empty/over-50 targets are `invalid_request`
/// (the one 50 cap, duplicates included); `agent.run`
/// `notifyOnFinish` is strict-boolean and persists.
#[tokio::test]
async fn loop51_plugins_disabled_forge_poll_cap_and_run_notify() {
    let daemon = start_daemon_seeded(
        Some(
            r#"{"version":1,"pluginsEnabled":false,"plugins":{"echo":{"source":"directory","path":"/nonexistent-echo","enabled":true}}}"#,
        ),
        |_| {},
    )
    .await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;

    client
        .send(json!({ "type": "plugin.list.request", "requestId": "p-list" }))
        .await;
    let listed = client.next_of_type("plugin.list.response").await;
    assert_eq!(
        listed["payload"]["plugins"],
        json!([]),
        "disabled list is empty success: {listed}"
    );
    for frame in [
        json!({
            "type": "plugin.tool.call.request", "requestId": "p-call",
            "pluginId": "echo", "tool": "echo", "arguments": {},
        }),
        json!({
            "type": "plugin.reload.request", "requestId": "p-reload",
            "pluginId": "echo",
        }),
        json!({
            "type": "plugin.logs.request", "requestId": "p-logs",
            "pluginId": "echo",
        }),
    ] {
        client.send(frame).await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "plugins_disabled", "{err}");
    }

    // Forge poll: empty and 51 targets (distinct or duplicate)
    // are invalid_request at the gate, before any forge CLI.
    let distinct: Vec<Value> = (1..=51)
        .map(|n| json!({ "repo": "o/r", "number": n }))
        .collect();
    let duplicates: Vec<Value> = (0..51)
        .map(|_| json!({ "repo": "o/r", "number": 1 }))
        .collect();
    for (request_id, targets) in [
        ("f-empty", json!([])),
        ("f-over", json!(distinct)),
        ("f-dup-over", json!(duplicates)),
    ] {
        client
            .send(json!({
                "type": "forge.github.pull_request.poll.request",
                "requestId": request_id,
                "targets": targets,
            }))
            .await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(
            err["error"]["code"], "invalid_request",
            "{request_id}: {err}"
        );
    }

    // agent.run notifyOnFinish: wrong type refuses before the
    // turn; false persists the opt-out label.
    client
        .send(json!({
            "type": "agent.create.request",
            "requestId": "run-notify-create",
            "provider": "mock",
            "cwd": daemon.home.path().to_string_lossy(),
        }))
        .await;
    let created = client.next_of_type("agent.create.response").await;
    let agent_id = created["payload"]["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();
    client
        .send(json!({
            "type": "agent.run.request",
            "requestId": "run-notify-bad",
            "agentId": agent_id,
            "prompt": "hello",
            "notifyOnFinish": "no",
        }))
        .await;
    let err = client.next_of_type("rpc_error").await;
    assert_eq!(err["error"]["code"], "invalid_request", "{err}");
    client
        .send(json!({
            "type": "agent.run.request",
            "requestId": "run-notify-off",
            "agentId": agent_id,
            "prompt": "hello",
            "notifyOnFinish": false,
        }))
        .await;
    let ran = client.next_of_type("agent.run.response").await;
    assert_eq!(ran["payload"]["error"], Value::Null, "{ran}");
    client
        .send(json!({
            "type": "agent.list.request",
            "requestId": "run-notify-list",
        }))
        .await;
    let listed = client.next_of_type("agent.list.response").await;
    let agents = listed["payload"]["agents"].as_array().expect("agents");
    let agent = agents
        .iter()
        .find(|a| a["id"] == json!(agent_id))
        .expect("created agent listed");
    assert_eq!(
        agent["labels"]["paseo.notify-on-finish"], "false",
        "{listed}"
    );
    client.close().await;
    let _ = daemon.shutdown.send(());
    daemon.serve.await.expect("serve task");
}

/// Seed `count` directory plugins (plus a config enabling
/// all of them; returns the plugin dirs) whose `initialize`
/// writes `pid` +
/// `started`, blocks on a `release` gate file in its own
/// directory (auto-releasing after `auto_release_secs`),
/// writes `finished`, then replies. Gate files make the
/// startup tests deterministic: a fixed initialize sleep
/// raced CI load against the elapsed assertions, while a
/// gate-held initialize cannot complete until the test
/// releases it (or the auto-release, kept below the 10s
/// initialize timeout, fires).
fn seed_gated_plugins(
    home: &std::path::Path,
    count: usize,
    auto_release_secs: u64,
) -> Vec<std::path::PathBuf> {
    let mut dirs = Vec::new();
    let mut plugins = serde_json::Map::new();
    for i in 0..count {
        let id = format!("slow-{i}");
        let dir = home.join(&id);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("paseo-plugin.json"),
            json!({
                "id": id,
                "command": ["python3", "plugin.py"],
                "permissions": []
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            dir.join("plugin.py"),
            format!(
                r#"
import json, os, sys, time
def send(o):
    sys.stdout.write(json.dumps(o) + "\n"); sys.stdout.flush()
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "shutdown":
        break
    if msg.get("method") == "initialize":
        with open("pid", "w") as f:
            f.write(str(os.getpid()))
        open("started", "w").write("1")
        deadline = time.time() + {auto_release_secs}
        while not os.path.exists("release") and time.time() < deadline:
            time.sleep(0.025)
        open("finished", "w").write("1")
        send({{"jsonrpc":"2.0","id":msg["id"],"result":{{"protocolVersion":1,"capabilities":[],"tools":[],"hooks":[]}}}})
"#
            ),
        )
        .unwrap();
        plugins.insert(
            id,
            json!({
                "source": "directory",
                "path": dir.display().to_string(),
                "enabled": true,
                "permissions": []
            }),
        );
        dirs.push(dir);
    }
    std::fs::write(
        home.join("config.json"),
        json!({ "version": 1, "pluginsEnabled": true, "plugins": plugins }).to_string(),
    )
    .unwrap();
    dirs
}

async fn wait_for_file(path: &std::path::Path, what: &str) {
    let deadline = Instant::now() + TIMEOUT;
    while !path.exists() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[cfg(unix)]
async fn wait_pid_dead(pid: u32, what: &str) {
    let deadline = Instant::now() + TIMEOUT;
    while std::path::Path::new(&format!("/proc/{pid}")).exists() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Next raw frame must be a close/EOF/error within the
/// timeout: the socket is gone, not merely quiet.
async fn expect_socket_closed(client: &mut Client, what: &str) {
    // Ping/Pong are transport liveness, not closure: skip
    // them inside the same TIMEOUT bound (see Client::next).
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    loop {
        match tokio::time::timeout_at(deadline, client.ws.next()).await {
            Ok(None) | Ok(Some(Err(_))) | Ok(Some(Ok(Message::Close(_)))) => return,
            Ok(Some(Ok(Message::Ping(_)))) | Ok(Some(Ok(Message::Pong(_)))) => continue,
            other => panic!("socket not closed ({what}): {other:?}"),
        }
    }
}

#[tokio::test]
async fn plugin_startup_is_concurrent_and_accepts_while_starting() {
    // Three plugins gate-held in initialize (auto-release
    // at 8s, below the 10s initialize timeout). All three
    // `started` markers appearing while none is released
    // proves bounded-concurrent startup: sequential
    // startup cannot start the second plugin until the
    // first replies, which the gate prevents for 8s.
    // Accepting (TCP + WebSocket handshake) must not wait
    // for startup at all, but dispatch must: the
    // hello/plugin.list that follows the release sees every
    // plugin running, never a transient missing/stopped
    // entry. Fixed initialize sleeps raced CI load against
    // the elapsed assertions this replaces.
    let home = tempfile::tempdir().expect("temp home");
    let dirs = seed_gated_plugins(home.path(), 3, 3600);
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core,
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            plugin_initialize_timeout: Some(TIMEOUT),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");
    // Every plugin entered initialize while the gate holds
    // all of them. The 7s bound is the concurrency proof,
    // not a load allowance: a sequential startup's second
    // plugin cannot start before the first auto-releases
    // at 8s (or times out at 10s).
    // Gate never auto-releases and initialize timeout is
    // TIMEOUT: sequential startup hangs here into the
    // wait_for_file deadline with markers naming the plugin
    // that never started, instead of racing a 7s/8s/10s
    // wall-clock window under CI load.
    for dir in &dirs {
        wait_for_file(&dir.join("started"), "concurrent plugin initialize").await;
    }
    // Accept/handshake completes while startup is still
    // gate-held: no plugin has finished initialize.
    let mut client = tokio::time::timeout(TIMEOUT, Client::connect(&url))
        .await
        .expect("accept/handshake blocked behind plugin startup");
    assert!(
        dirs.iter().all(|dir| !dir.join("finished").exists()),
        "accept/handshake waited for plugin startup to settle"
    );
    // Pipeline the hello (dispatch waits on the startup
    // gate), then release every plugin.
    client
        .send(json!({
            "type": "hello",
            "clientId": "test-client",
            "clientType": "cli",
            "protocolVersion": 1,
            "auth": { "kind": "localCredential", "token": local_credential(&home) },
        }))
        .await;
    for dir in &dirs {
        std::fs::write(dir.join("release"), "1").unwrap();
    }
    let greeted = client.next().await;
    assert_eq!(greeted["type"], "session", "hello response: {greeted}");
    assert_eq!(greeted["message"]["payload"]["status"], "server_info");
    client
        .send(json!({ "type": "plugin.list.request", "requestId": "p1" }))
        .await;
    let list = client.next_of_type("plugin.list.response").await;
    let plugins = list["payload"]["plugins"].as_array().expect("plugins");
    assert_eq!(plugins.len(), 3, "{list}");
    assert!(
        plugins.iter().all(|p| p["status"] == "running"),
        "dispatch raced plugin startup: {list}"
    );
    client.close().await;
    let _ = shutdown_tx.send(());
    tokio::time::timeout(TIMEOUT, serve)
        .await
        .expect("serve shutdown")
        .expect("serve task");
}

#[tokio::test]
async fn shutdown_during_plugin_startup_is_prompt_and_cleans_up() {
    // A plugin wedged in initialize (gate never released,
    // 10s initialize timeout) must not delay shutdown:
    // serve returns before that timeout could settle
    // startup, the gated connection closes without
    // registering, credential/discovery are removed, and
    // the plugin process is killed.
    let home = tempfile::tempdir().expect("temp home");
    let dirs = seed_gated_plugins(home.path(), 1, 3600);
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let daemon = Daemon::new(
        core,
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            server_id: "test-server".to_string(),
            plugin_initialize_timeout: Some(TIMEOUT),
            ..Default::default()
        },
    );
    let listener = daemon.bind().await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    // Startup really is in flight (initialize entered), and
    // a client can connect and pipeline its hello meanwhile.
    // Wait for `started`, not `pid`: the plugin creates the
    // pid file before writing/flushing it, so existence
    // alone can observe an empty file, and shutdown below
    // may kill the plugin before the buffered pid lands.
    // `started` is written only after the pid file closes.
    wait_for_file(&dirs[0].join("started"), "plugin initialize").await;
    #[cfg(unix)]
    let pid: u32 = std::fs::read_to_string(dirs[0].join("pid"))
        .unwrap()
        .trim()
        .parse()
        .expect("plugin pid written before started marker");
    let url = format!("ws://{addr}");
    let mut client = Client::connect(&url).await;
    client
        .send(json!({
            "type": "hello",
            "clientId": "test-client",
            "clientType": "cli",
            "protocolVersion": 1,
            "auth": { "kind": "localCredential", "token": local_credential(&home) },
        }))
        .await;
    let _ = shutdown_tx.send(());
    tokio::time::timeout(TIMEOUT, serve)
        .await
        .expect("shutdown blocked behind plugin startup")
        .expect("serve task");
    // Below the 10s initialize timeout: shutdown did not
    // wait for startup to settle on its own. (The gate is
    // never released, so waiting for initialize itself
    // could only end via that timeout.)
    assert!(
        !dirs[0].join("finished").exists(),
        "shutdown waited for gated initialize to finish"
    );
    expect_socket_closed(&mut client, "gated connection on shutdown").await;
    assert!(!home.path().join("local-credential").exists());
    assert!(!home.path().join("daemon-listen.json").exists());
    #[cfg(unix)]
    wait_pid_dead(pid, "plugin killed on shutdown during startup").await;
}

#[tokio::test]
async fn aborting_serve_cleans_up_and_allows_reserve() {
    // Aborting the serve task (embedder cancellation) must
    // not leak the fan-out/revalidation tasks, the admitted
    // connection, the plugin process, or the local
    // credential/discovery files — and the same core/home
    // must serve again afterwards.
    let home = tempfile::tempdir().expect("temp home");
    let dirs = seed_gated_plugins(home.path(), 1, 0);
    let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.expect("core starts");
    let config = DaemonConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        server_id: "test-server".to_string(),
        ..Default::default()
    };
    let daemon = Daemon::new(core.clone(), config.clone());
    let listener = daemon.bind().await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    client
        .send(json!({ "type": "plugin.list.request", "requestId": "p1" }))
        .await;
    let list = client.next_of_type("plugin.list.response").await;
    assert_eq!(list["payload"]["plugins"][0]["status"], "running", "{list}");
    assert!(home.path().join("local-credential").exists());
    assert!(home.path().join("daemon-listen.json").exists());
    #[cfg(unix)]
    let pid: u32 = std::fs::read_to_string(dirs[0].join("pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    serve.abort();
    let joined = tokio::time::timeout(TIMEOUT, serve)
        .await
        .expect("aborted serve task settles");
    assert!(joined.is_err(), "serve task was aborted");
    assert!(
        !home.path().join("local-credential").exists(),
        "local credential removed on abort"
    );
    assert!(
        !home.path().join("daemon-listen.json").exists(),
        "discovery removed on abort"
    );
    expect_socket_closed(&mut client, "admitted connection on abort").await;
    #[cfg(unix)]
    wait_pid_dead(pid, "plugin killed on abort").await;

    // Re-serve the same core/home: fresh credential, plugin
    // starts again, normal shutdown still works.
    let daemon = Daemon::new(core, config);
    let listener = daemon.bind().await.expect("rebind");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve = tokio::spawn(async move {
        daemon.serve(listener, shutdown_rx).await.expect("serve");
    });
    let url = format!("ws://{addr}");
    let mut client = Client::connect(&url).await;
    hello_local(&mut client, &home).await;
    client
        .send(json!({ "type": "plugin.list.request", "requestId": "p2" }))
        .await;
    let list = client.next_of_type("plugin.list.response").await;
    assert_eq!(list["payload"]["plugins"][0]["status"], "running", "{list}");
    client.close().await;
    let _ = shutdown_tx.send(());
    tokio::time::timeout(TIMEOUT, serve)
        .await
        .expect("serve shutdown")
        .expect("serve task");
    assert!(!home.path().join("local-credential").exists());
    assert!(!home.path().join("daemon-listen.json").exists());
}

#[tokio::test]
async fn oversize_auth_and_unsubscribe_fields_refuse_invalid_request() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.url).await;
    hello_local(&mut client, &daemon.home).await;
    let long = "x".repeat(100_000);
    for (msg, extra) in [
        ("agent.unsubscribe.request", json!({ "agentId": long })),
        (
            "daemon.auth.pairing.create.request",
            json!({ "label": long }),
        ),
        (
            "daemon.auth.pairing.create.request",
            json!({ "permissions": [long] }),
        ),
        (
            "daemon.auth.credential.revoke.request",
            json!({ "credentialId": long }),
        ),
    ] {
        let mut frame = json!({ "type": msg, "requestId": "r-long" });
        frame
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        client.send(frame).await;
        let err = client.next_of_type("rpc_error").await;
        assert_eq!(err["error"]["code"], "invalid_request", "{msg}: {err}");
        assert!(err.to_string().len() < 1000, "{msg} echoed input");
    }
    client.close().await;
    let _ = daemon.shutdown.send(());
    tokio::time::timeout(TIMEOUT, daemon.serve)
        .await
        .expect("serve shutdown")
        .expect("serve task");
}
