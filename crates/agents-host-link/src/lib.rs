//! Physical host link (issue #3, second slice): one WebSocket
//! connection per enabled registration, hello/auth with the stored
//! credential, capability + pinned-identity checks, and forwarded
//! dotted RPCs with request-id correlation.
//!
//! Authority is intersected twice: the caller session must hold the
//! permission the forwarded RPC requires (allowlist below), and the
//! destination enforces the link principal's own grants. A routed call
//! cannot select a second hop: `host.*` RPCs are not forwardable.
//! Transient connect failures retry with capped exponential backoff;
//! authentication, self, and changed-identity failures do not retry
//! (they stay in error until the registration changes). A keepalive
//! ping runs on the physical link; a link with no inbound frame
//! inside the keepalive timeout is dropped, pending calls fail with
//! outcome unknown, and the next call reconnects. Multiplexed
//! virtual sessions, SSH, and relay are later slices.
//!
//! This manager lives in its own crate below the daemon so both the
//! daemon RPC layer and the MCP adapter (`serverId` routing) share
//! one physical link per registration.

use agents_core::{HostRegistration, HostRegistry};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_tungstenite::tungstenite::Message;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Reconnect + keepalive tuning for one physical link. Defaults:
/// 4 connect attempts with 250ms→5s capped exponential backoff, a
/// ping every 30s, and the link is declared dead after 90s without
/// any inbound frame.
#[derive(Debug, Clone, Copy)]
pub struct ReconnectPolicy {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub keepalive_interval: Duration,
    pub keepalive_timeout: Duration,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        ReconnectPolicy {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(5),
            keepalive_interval: Duration::from_secs(30),
            keepalive_timeout: Duration::from_secs(90),
        }
    }
}

impl ReconnectPolicy {
    /// Delay before retry number `retry` (0 = first retry): initial
    /// backoff doubled per retry, capped at `max_backoff`.
    pub fn backoff_for_retry(&self, retry: u32) -> Duration {
        let factor = 1u32.checked_shl(retry.min(16)).unwrap_or(u32::MAX);
        self.initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }
}

/// Why a connect attempt failed. Only transient failures retry;
/// auth/self/identity failures stay in error until the registration
/// or the destination changes (docs/connected-hosts.md).
enum ConnectError {
    Retryable(String),
    Fatal(String),
}

impl ConnectError {
    fn message(self) -> String {
        match self {
            ConnectError::Retryable(m) | ConnectError::Fatal(m) => m,
        }
    }
}

/// Forwardable RPCs and the caller permission each requires. Anything
/// not listed is refused locally before it reaches the destination.
pub fn forwarded_rpc_permission(rpc: &str) -> Option<&'static str> {
    match rpc {
        "agent.list" | "agent.logs" | "agent.subscribe" | "workspace.list" => {
            Some("workspace.read")
        }
        "agent.create" | "agent.run" | "agent.prompt" | "agent.stop" | "agent.archive"
        | "agent.delete" | "workspace.create" => Some("workspace.write"),
        "server.info" | "plugin.list" | "plugin.logs" | "agent.skills.get_status" => {
            Some("daemon.read")
        }
        _ => None,
    }
}

struct Link {
    tx: mpsc::UnboundedSender<Message>,
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>,
    server_id: String,
    permissions: Vec<String>,
    alive: Mutex<bool>,
}

pub struct HostLinkManager {
    registry: Arc<HostRegistry>,
    self_server_id: String,
    links: Mutex<HashMap<String, Arc<Link>>>,
    /// One connect gate per registration so concurrent callers share
    /// a single physical link instead of racing duplicate connects.
    connect_gates: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    policy: ReconnectPolicy,
}

impl HostLinkManager {
    pub fn new(registry: Arc<HostRegistry>, self_server_id: String) -> Self {
        Self::with_policy(registry, self_server_id, ReconnectPolicy::default())
    }

    pub fn with_policy(
        registry: Arc<HostRegistry>,
        self_server_id: String,
        policy: ReconnectPolicy,
    ) -> Self {
        HostLinkManager {
            registry,
            self_server_id,
            links: Mutex::new(HashMap::new()),
            connect_gates: Mutex::new(HashMap::new()),
            policy,
        }
    }

    async fn connect(&self, registration: &HostRegistration) -> Result<Arc<Link>, ConnectError> {
        if !registration.enabled {
            return Err(ConnectError::Fatal(format!(
                "host '{}' is disabled",
                registration.source_key
            )));
        }
        let (ws, _) = tokio::time::timeout(
            CONNECT_TIMEOUT,
            tokio_tungstenite::connect_async(&registration.target.url),
        )
        .await
        .map_err(|_| ConnectError::Retryable("host connect timed out".to_string()))?
        .map_err(|e| ConnectError::Retryable(format!("host connect failed: {e}")))?;
        let (mut write, mut read) = ws.split();
        let auth = match (
            registration.target.auth_kind.as_deref(),
            &registration.target.credential,
        ) {
            (Some("password"), Some(secret)) => {
                json!({ "kind": "password", "password": secret })
            }
            (Some("localCredential"), Some(secret)) => {
                json!({ "kind": "localCredential", "token": secret })
            }
            (_, Some(secret)) => json!({ "kind": "credential", "token": secret }),
            (_, None) => Value::Null,
        };
        let hello = json!({
            "type": "hello",
            "clientId": format!("host-link-{}", self.self_server_id),
            "clientType": "host-link",
            "protocolVersion": 1,
            "auth": auth,
        });
        write
            .send(Message::Text(hello.to_string().into()))
            .await
            .map_err(|e| ConnectError::Retryable(format!("host hello failed: {e}")))?;
        // Wait for server_info (session-wrapped) or rejection/close.
        let info = tokio::time::timeout(CONNECT_TIMEOUT, async {
            while let Some(frame) = read.next().await {
                match frame {
                    Ok(Message::Text(text)) => {
                        let value: Value = serde_json::from_str(&text).map_err(|e| {
                            ConnectError::Fatal(format!("host sent invalid JSON: {e}"))
                        })?;
                        if value["type"] == "session"
                            && value["message"]["payload"]["status"] == "server_info"
                        {
                            return Ok(value["message"]["payload"].clone());
                        }
                        if value["type"] == "hello.rejected" {
                            return Err(ConnectError::Fatal(format!(
                                "host rejected hello: {}",
                                value["payload"]["reason"].as_str().unwrap_or("unknown")
                            )));
                        }
                    }
                    Ok(Message::Close(frame)) => {
                        return Err(ConnectError::Retryable(format!(
                            "host closed during hello: {frame:?}"
                        )));
                    }
                    Ok(_) => continue,
                    Err(e) => {
                        return Err(ConnectError::Retryable(format!("host read failed: {e}")))
                    }
                }
            }
            Err(ConnectError::Retryable(
                "host closed during hello".to_string(),
            ))
        })
        .await
        .map_err(|_| ConnectError::Retryable("host hello timed out".to_string()))??;
        let server_id = info["serverId"]
            .as_str()
            .ok_or_else(|| ConnectError::Fatal("host server_info has no serverId".to_string()))?
            .to_string();
        if server_id == self.self_server_id {
            return Err(ConnectError::Fatal(
                "host registration points at this daemon (self)".to_string(),
            ));
        }
        // Capability check: destination must speak dotted RPCs. An
        // older destination retries with backoff so it comes online
        // once updated (docs/connected-hosts.md).
        if info["features"]["dottedRpc"] != true {
            return Err(ConnectError::Retryable(
                "host does not advertise dottedRpc; update the destination daemon".to_string(),
            ));
        }
        // Pin or verify identity. A changed identity is fatal until
        // the user explicitly replaces it.
        self.registry
            .pin_server_id(&registration.registration_id, &server_id, false)
            .map_err(|e| ConnectError::Fatal(e.to_string()))?;
        let permissions: Vec<String> = info["permissions"]
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
        let link = Arc::new(Link {
            tx,
            pending: Mutex::new(HashMap::new()),
            server_id,
            permissions,
            alive: Mutex::new(true),
        });
        let writer_link = link.clone();
        tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                if write.send(message).await.is_err() {
                    break;
                }
            }
            *writer_link.alive.lock().await = false;
        });
        // Keepalive: ping on an interval so a silently dead peer is
        // noticed by the reader timeout below instead of hanging a
        // later call. Stops when the link is marked dead.
        let keepalive_link = link.clone();
        let keepalive_interval = self.policy.keepalive_interval;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(keepalive_interval);
            ticker.tick().await; // first tick is immediate; skip it
            loop {
                ticker.tick().await;
                if !*keepalive_link.alive.lock().await {
                    break;
                }
                if keepalive_link
                    .tx
                    .send(Message::Ping(Vec::new().into()))
                    .is_err()
                {
                    *keepalive_link.alive.lock().await = false;
                    break;
                }
            }
        });
        let reader_link = link.clone();
        let keepalive_timeout = self.policy.keepalive_timeout;
        tokio::spawn(async move {
            loop {
                // Any inbound frame (text, pong, binary) proves the
                // peer is alive and re-arms the timeout.
                let frame = match tokio::time::timeout(keepalive_timeout, read.next()).await {
                    Ok(Some(Ok(frame))) => frame,
                    _ => break,
                };
                match frame {
                    Message::Text(text) => {
                        let Ok(value) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        let Some(request_id) = value["requestId"].as_str().map(str::to_string)
                        else {
                            continue;
                        };
                        if let Some(tx) = reader_link.pending.lock().await.remove(&request_id) {
                            if value["type"] == "rpc_error" {
                                let _ = tx.send(Err(format!(
                                    "{}: {}",
                                    value["error"]["code"].as_str().unwrap_or("rpc_error"),
                                    value["error"]["message"].as_str().unwrap_or("")
                                )));
                            } else {
                                let _ = tx.send(Ok(value["payload"].clone()));
                            }
                        }
                    }
                    // Answer pings explicitly: with a split sink/stream
                    // tungstenite's auto-pong only flushes on the next
                    // outbound write, which an idle link may not have.
                    Message::Ping(payload) => {
                        if reader_link.tx.send(Message::Pong(payload)).is_err() {
                            break;
                        }
                    }
                    Message::Close(_) => break,
                    _ => continue,
                }
            }
            *reader_link.alive.lock().await = false;
            for (_, tx) in reader_link.pending.lock().await.drain() {
                let _ = tx.send(Err("host link lost (outcome unknown)".to_string()));
            }
        });
        Ok(link)
    }

    async fn link_for(&self, registration_id: &str) -> Result<Arc<Link>, String> {
        if let Some(link) = self.links.lock().await.get(registration_id).cloned() {
            if *link.alive.lock().await {
                return Ok(link);
            }
        }
        // Serialize connects per registration: concurrent callers
        // wait, then reuse the link the first caller established.
        let gate = {
            let mut gates = self.connect_gates.lock().await;
            gates
                .entry(registration_id.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let _guard = gate.lock().await;
        if let Some(link) = self.links.lock().await.get(registration_id).cloned() {
            if *link.alive.lock().await {
                return Ok(link);
            }
            self.links.lock().await.remove(registration_id);
        }
        let registration = self
            .registry
            .get_internal(registration_id)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("no host registration '{registration_id}'"))?;
        let max_attempts = self.policy.max_attempts.max(1);
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.connect(&registration).await {
                Ok(link) => {
                    self.links
                        .lock()
                        .await
                        .insert(registration_id.to_string(), link.clone());
                    return Ok(link);
                }
                Err(ConnectError::Retryable(message)) if attempt < max_attempts => {
                    tokio::time::sleep(self.policy.backoff_for_retry(attempt - 1)).await;
                    let _ = message;
                }
                Err(error) => return Err(error.message()),
            }
        }
    }

    /// Connect (or reuse) and report destination identity + link grants.
    pub async fn probe(&self, registration_id: &str) -> Result<Value, String> {
        let link = self.link_for(registration_id).await?;
        Ok(json!({
            "registrationId": registration_id,
            "serverId": link.server_id,
            "permissions": link.permissions,
            "status": "connected",
        }))
    }

    /// Forward one allowlisted dotted RPC. Caller must hold the RPC's
    /// permission; the destination enforces the link principal's.
    pub async fn call(
        &self,
        registration_id: &str,
        rpc: &str,
        params: Value,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value, String> {
        let required = forwarded_rpc_permission(rpc)
            .ok_or_else(|| format!("RPC '{rpc}' is not forwardable to a connected host"))?;
        if !caller_permissions.contains(required) {
            return Err(format!(
                "permission_denied: caller lacks '{required}' required by '{rpc}'"
            ));
        }
        let link = self.link_for(registration_id).await?;
        let request_id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        link.pending.lock().await.insert(request_id.clone(), tx);
        let mut message = json!({
            "type": format!("{rpc}.request"),
            "requestId": request_id,
        });
        if let (Some(obj), Some(params_obj)) = (message.as_object_mut(), params.as_object()) {
            for (key, value) in params_obj {
                obj.insert(key.clone(), value.clone());
            }
        }
        if link
            .tx
            .send(Message::Text(message.to_string().into()))
            .is_err()
        {
            link.pending.lock().await.remove(&request_id);
            *link.alive.lock().await = false;
            return Err("host link lost before send (outcome unknown)".to_string());
        }
        match tokio::time::timeout(CALL_TIMEOUT, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err("host link lost (outcome unknown)".to_string()),
            Err(_) => {
                link.pending.lock().await.remove(&request_id);
                Err(format!("host RPC '{rpc}' timed out (outcome unknown)"))
            }
        }
    }

    pub async fn disconnect_all(&self) {
        self.links.lock().await.clear();
    }

    /// Resolve a learned destination `serverId` (pinned on first
    /// connection, see `probe`) to its registration id. Consumers
    /// select hosts by `serverId`; management uses `registrationId`.
    /// Unknown ids are an error — never a silent local fallback.
    pub fn resolve_registration_id(&self, server_id: &str) -> Result<String, String> {
        if server_id == self.self_server_id {
            return Err("serverId selects this daemon; omit it for local calls".to_string());
        }
        let hosts = self.registry.list().map_err(|e| e.to_string())?;
        hosts
            .into_iter()
            .find(|h| h.server_id.as_deref() == Some(server_id))
            .map(|h| h.registration_id)
            .ok_or_else(|| {
                format!(
                    "no connected host with serverId '{server_id}'; \
                     register and probe it first (host.probe pins the identity), \
                     then discover ids with list_hosts"
                )
            })
    }

    /// Forward one allowlisted RPC to the host selected by learned
    /// `serverId`. Same authority intersection as [`Self::call`].
    pub async fn call_by_server_id(
        &self,
        server_id: &str,
        rpc: &str,
        params: Value,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value, String> {
        let registration_id = self.resolve_registration_id(server_id)?;
        self.call(&registration_id, rpc, params, caller_permissions)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agents_core::{HostRegistry, HostTarget};

    fn manager(home: &std::path::Path) -> HostLinkManager {
        HostLinkManager::new(Arc::new(HostRegistry::new(home)), "self-server".to_string())
    }

    #[test]
    fn resolve_by_pinned_server_id() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let view = registry
            .add(
                "producer",
                "dest",
                None,
                HostTarget {
                    kind: "direct".into(),
                    url: "ws://127.0.0.1:9".into(),
                    credential: None,
                    auth_kind: None,
                },
                false,
            )
            .unwrap();
        let links = manager(home.path());
        // Not probed yet: identity not learned, resolution fails
        // explicitly instead of falling back to local.
        assert!(links.resolve_registration_id("dest-server").is_err());
        registry
            .pin_server_id(&view.registration_id, "dest-server", false)
            .unwrap();
        assert_eq!(
            links.resolve_registration_id("dest-server").unwrap(),
            view.registration_id
        );
        assert!(links.resolve_registration_id("unknown").is_err());
        assert!(links.resolve_registration_id("self-server").is_err());
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let policy = ReconnectPolicy::default();
        assert_eq!(policy.backoff_for_retry(0), Duration::from_millis(250));
        assert_eq!(policy.backoff_for_retry(1), Duration::from_millis(500));
        assert_eq!(policy.backoff_for_retry(2), Duration::from_secs(1));
        assert_eq!(policy.backoff_for_retry(3), Duration::from_secs(2));
        assert_eq!(policy.backoff_for_retry(4), Duration::from_secs(4));
        assert_eq!(policy.backoff_for_retry(5), Duration::from_secs(5));
        assert_eq!(policy.backoff_for_retry(30), Duration::from_secs(5));
    }

    #[derive(Clone, Copy, PartialEq)]
    enum FakeMode {
        DropFirst,
        RejectHello,
        Keepalive,
    }

    /// Minimal destination daemon: hello -> server_info, plus the
    /// failure/keepalive behavior under test. Events report ping /
    /// pong frames the fake peer observes.
    async fn fake_host(
        mode: FakeMode,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        mpsc::UnboundedReceiver<&'static str>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let counter = connections.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let seen = counter.fetch_add(1, Ordering::SeqCst) + 1;
                let events = events_tx.clone();
                tokio::spawn(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    if mode == FakeMode::DropFirst && seen == 1 {
                        return; // transient failure: drop before hello
                    }
                    // Read hello.
                    let _ = ws.next().await;
                    if mode == FakeMode::RejectHello {
                        let _ = ws
                            .send(Message::Text(
                                json!({"type":"hello.rejected","payload":{"reason":"bad credential"}})
                                    .to_string()
                                    .into(),
                            ))
                            .await;
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        return;
                    }
                    let info = json!({
                        "type": "session",
                        "message": {"payload": {
                            "status": "server_info",
                            "serverId": "dest-server",
                            "features": {"dottedRpc": true},
                            "permissions": ["workspace.read"],
                        }}
                    });
                    if ws
                        .send(Message::Text(info.to_string().into()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    if mode == FakeMode::Keepalive {
                        let _ = ws.send(Message::Ping(b"probe".to_vec().into())).await;
                    }
                    while let Some(Ok(frame)) = ws.next().await {
                        match frame {
                            Message::Ping(payload) => {
                                let _ = events.send("ping");
                                let _ = ws.send(Message::Pong(payload)).await;
                            }
                            Message::Pong(_) => {
                                let _ = events.send("pong");
                            }
                            Message::Close(_) => break,
                            _ => {}
                        }
                    }
                });
            }
        });
        (url, connections, events_rx)
    }

    fn fast_manager(home: &std::path::Path, url: String) -> (HostLinkManager, String) {
        let registry = Arc::new(HostRegistry::new(home));
        let view = registry
            .add(
                "producer",
                "dest",
                None,
                HostTarget {
                    kind: "direct".into(),
                    url,
                    credential: None,
                    auth_kind: None,
                },
                false,
            )
            .unwrap();
        let policy = ReconnectPolicy {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
            keepalive_interval: Duration::from_millis(20),
            keepalive_timeout: Duration::from_secs(5),
        };
        (
            HostLinkManager::with_policy(registry, "self-server".to_string(), policy),
            view.registration_id,
        )
    }

    #[tokio::test]
    async fn transient_connect_failure_retries_with_backoff() {
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::DropFirst).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let probe = links.probe(&registration_id).await.unwrap();
        assert_eq!(probe["serverId"], "dest-server");
        assert_eq!(connections.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn hello_rejection_does_not_retry() {
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::RejectHello).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let err = links.probe(&registration_id).await.unwrap_err();
        assert!(err.contains("bad credential"), "unexpected error: {err}");
        // Give a wrong retry loop a chance to show itself.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(connections.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn keepalive_ping_and_pong_reply() {
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, mut events) = fake_host(FakeMode::Keepalive).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        links.probe(&registration_id).await.unwrap();
        // Peer ping must be answered with pong, and our keepalive
        // timer must ping the peer, both promptly.
        let mut saw_ping = false;
        let mut saw_pong = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !(saw_ping && saw_pong) {
            let event = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("keepalive event timed out")
                .expect("event channel closed");
            match event {
                "ping" => saw_ping = true,
                "pong" => saw_pong = true,
                _ => {}
            }
        }
        links.disconnect_all().await;
    }

    #[test]
    fn forwarded_rpc_allowlist_refuses_second_hop() {
        assert_eq!(
            forwarded_rpc_permission("agent.list"),
            Some("workspace.read")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.create"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("workspace.list"),
            Some("workspace.read")
        );
        assert_eq!(
            forwarded_rpc_permission("workspace.create"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.prompt"),
            Some("workspace.write")
        );
        assert_eq!(forwarded_rpc_permission("host.call"), None);
        assert_eq!(forwarded_rpc_permission("host.add"), None);
        assert_eq!(forwarded_rpc_permission("daemon.auth.password.set"), None);
    }
}
