//! Physical host link (issue #3, second slice): one WebSocket
//! connection per enabled registration, hello/auth with the stored
//! credential, capability + pinned-identity checks, and forwarded
//! dotted RPCs with request-id correlation.
//!
//! Authority is intersected twice: the caller session must hold the
//! permission the forwarded RPC requires (allowlist below), and the
//! destination enforces the link principal's own grants. A routed call
//! cannot select a second hop: `host.*` RPCs are not forwardable.
//! Multiplexed virtual sessions, reconnect/backoff, SSH, and relay
//! are later slices; a dropped link fails pending calls and the next
//! call reconnects.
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

/// Forwardable RPCs and the caller permission each requires. Anything
/// not listed is refused locally before it reaches the destination.
pub fn forwarded_rpc_permission(rpc: &str) -> Option<&'static str> {
    match rpc {
        "agent.list" | "agent.logs" | "agent.subscribe" => Some("workspace.read"),
        "agent.create" | "agent.run" | "agent.stop" | "agent.archive" | "agent.delete" => {
            Some("workspace.write")
        }
        "server.info" | "plugin.list" | "plugin.logs" | "agent.skills.get_status" => {
            Some("daemon.read")
        }
        _ => None,
    }
}

struct Link {
    tx: mpsc::UnboundedSender<String>,
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>,
    server_id: String,
    permissions: Vec<String>,
    alive: Mutex<bool>,
}

pub struct HostLinkManager {
    registry: Arc<HostRegistry>,
    self_server_id: String,
    links: Mutex<HashMap<String, Arc<Link>>>,
}

impl HostLinkManager {
    pub fn new(registry: Arc<HostRegistry>, self_server_id: String) -> Self {
        HostLinkManager {
            registry,
            self_server_id,
            links: Mutex::new(HashMap::new()),
        }
    }

    async fn connect(&self, registration: &HostRegistration) -> Result<Arc<Link>, String> {
        if !registration.enabled {
            return Err(format!("host '{}' is disabled", registration.source_key));
        }
        let (ws, _) = tokio::time::timeout(
            CONNECT_TIMEOUT,
            tokio_tungstenite::connect_async(&registration.target.url),
        )
        .await
        .map_err(|_| "host connect timed out".to_string())?
        .map_err(|e| format!("host connect failed: {e}"))?;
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
            .map_err(|e| format!("host hello failed: {e}"))?;
        // Wait for server_info (session-wrapped) or rejection/close.
        let info = tokio::time::timeout(CONNECT_TIMEOUT, async {
            while let Some(frame) = read.next().await {
                match frame {
                    Ok(Message::Text(text)) => {
                        let value: Value = serde_json::from_str(&text)
                            .map_err(|e| format!("host sent invalid JSON: {e}"))?;
                        if value["type"] == "session"
                            && value["message"]["payload"]["status"] == "server_info"
                        {
                            return Ok(value["message"]["payload"].clone());
                        }
                        if value["type"] == "hello.rejected" {
                            return Err(format!(
                                "host rejected hello: {}",
                                value["payload"]["reason"].as_str().unwrap_or("unknown")
                            ));
                        }
                    }
                    Ok(Message::Close(frame)) => {
                        return Err(format!("host closed during hello: {frame:?}"));
                    }
                    Ok(_) => continue,
                    Err(e) => return Err(format!("host read failed: {e}")),
                }
            }
            Err("host closed during hello".to_string())
        })
        .await
        .map_err(|_| "host hello timed out".to_string())??;
        let server_id = info["serverId"]
            .as_str()
            .ok_or_else(|| "host server_info has no serverId".to_string())?
            .to_string();
        if server_id == self.self_server_id {
            return Err("host registration points at this daemon (self)".to_string());
        }
        // Capability check: destination must speak dotted RPCs.
        if info["features"]["dottedRpc"] != true {
            return Err(
                "host does not advertise dottedRpc; update the destination daemon".to_string(),
            );
        }
        // Pin or verify identity.
        self.registry
            .pin_server_id(&registration.registration_id, &server_id, false)
            .map_err(|e| e.to_string())?;
        let permissions: Vec<String> = info["permissions"]
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        let link = Arc::new(Link {
            tx,
            pending: Mutex::new(HashMap::new()),
            server_id,
            permissions,
            alive: Mutex::new(true),
        });
        let writer_link = link.clone();
        tokio::spawn(async move {
            while let Some(text) = rx.recv().await {
                if write.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
            *writer_link.alive.lock().await = false;
        });
        let reader_link = link.clone();
        tokio::spawn(async move {
            while let Some(frame) = read.next().await {
                let Ok(Message::Text(text)) = frame else {
                    break;
                };
                let Ok(value) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                let Some(request_id) = value["requestId"].as_str().map(str::to_string) else {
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
        let registration = self
            .registry
            .get_internal(registration_id)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("no host registration '{registration_id}'"))?;
        let link = self.connect(&registration).await?;
        self.links
            .lock()
            .await
            .insert(registration_id.to_string(), link.clone());
        Ok(link)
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
        if link.tx.send(message.to_string()).is_err() {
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
}
