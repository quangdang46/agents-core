//! Generic ACP provider (Agent Client Protocol, agentclientprotocol.com).
//!
//! Port of `packages/server/src/server/agent/providers/generic-acp-agent.ts`
//! and `acp-agent.ts`: an ACP agent is a subprocess speaking newline-delimited
//! JSON-RPC over stdio. The client sends `initialize`, `session/new`, and
//! `session/prompt`; the agent streams `session/update` notifications back
//! (agent message chunks, thought chunks, tool calls) and may raise
//! `session/request_permission` requests the client answers.
//!
//! v1 implements the prompt/update/permission loop over stdio. Provider
//! specifics (Cursor, Kimi, Kiro, Trae) differ only in binary + args and
//! are configured through `AcpSpec`.

use crate::jsonrpc::{JsonRpcIncoming, JsonRpcTransport};
use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentModelDefinition, AgentPermissionRequest,
    AgentPermissionResponse, AgentRunResult, AgentSession, AgentSessionConfig, AgentStreamEvent,
    ProviderCatalog,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// Static spec for one ACP agent binary.
#[derive(Debug, Clone)]
pub struct AcpSpec {
    pub id: &'static str,
    pub label: &'static str,
    pub binary: &'static str,
    pub args: Vec<&'static str>,
    /// Extra env from a custom-provider override.
    pub env: HashMap<String, String>,
    /// Extra argv from a custom-provider override.
    pub extra_args: Vec<String>,
}

pub fn builtin_acp_specs() -> Vec<AcpSpec> {
    vec![
        AcpSpec {
            id: "cursor",
            label: "Cursor (ACP)",
            binary: "cursor-agent",
            args: vec!["acp"],
            env: HashMap::new(),
            extra_args: Vec::new(),
        },
        AcpSpec {
            id: "kimi",
            label: "Kimi (ACP)",
            binary: "kimi",
            args: vec!["acp"],
            env: HashMap::new(),
            extra_args: Vec::new(),
        },
        AcpSpec {
            id: "kiro",
            label: "Kiro (ACP)",
            binary: "kiro",
            args: vec!["acp"],
            env: HashMap::new(),
            extra_args: Vec::new(),
        },
        AcpSpec {
            id: "trae",
            label: "Trae (ACP)",
            binary: "trae",
            args: vec!["acp"],
            env: HashMap::new(),
            extra_args: Vec::new(),
        },
        // GitHub Copilot CLI over its official ACP mode (`copilot --acp`).
        // TS: `providers/copilot-acp-agent.ts`
        // (`defaultCommand: ["copilot", "--acp"]`); modes agent/plan/allow-all
        // are ACP session modes, not CLI flags.
        AcpSpec {
            id: "copilot",
            label: "GitHub Copilot (ACP)",
            binary: "copilot",
            args: vec!["--acp"],
            env: HashMap::new(),
            extra_args: Vec::new(),
        },
        // Antigravity over the official `agy acp` CLI (docs/providers.md,
        // public-docs/supported-providers/antigravity.md; the TS adapter
        // is the `antigravity-provider` plugin, which drives ACP).
        // Known quirk, handled by the TS plugin and NOT normalized here:
        // agy 1.5.13–1.5.19 reports an internal executor failure as
        // assistant text framed "\n⚠ <message>\n" while still ending the
        // turn with end_turn.
        AcpSpec {
            id: "antigravity",
            label: "Antigravity (ACP)",
            binary: "agy",
            args: vec!["acp"],
            env: HashMap::new(),
            extra_args: Vec::new(),
        },
    ]
}

/// One incoming server-side message that is not a response to our request.
#[derive(Debug, Clone)]
pub enum AcpIncoming {
    Notification {
        method: String,
        params: Value,
    },
    Request {
        id: Value,
        method: String,
        params: Value,
    },
}

/// Newline-delimited JSON-RPC transport over a child process's stdio.
///
/// Thin wrapper over the shared [`JsonRpcTransport`] (`jsonrpc.rs`) that
/// maps its incoming messages to [`AcpIncoming`].
pub struct AcpTransport {
    inner: Arc<JsonRpcTransport>,
}

impl AcpTransport {
    /// Spawn the ACP agent process and start the reader task.
    pub async fn spawn_with_env(
        binary: &PathBuf,
        args: &[String],
        cwd: &str,
        env: &HashMap<String, String>,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<AcpIncoming>)> {
        let (inner, mut rx) =
            JsonRpcTransport::spawn_with_env(binary, args, cwd, "acp", env).await?;
        let (tx, incoming_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                let mapped = match msg {
                    JsonRpcIncoming::Notification { method, params } => {
                        AcpIncoming::Notification { method, params }
                    }
                    JsonRpcIncoming::Request { id, method, params } => {
                        AcpIncoming::Request { id, method, params }
                    }
                };
                if tx.send(mapped).is_err() {
                    break;
                }
            }
        });
        Ok((Arc::new(AcpTransport { inner }), incoming_rx))
    }

    /// Send a request and await its result.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value> {
        self.inner.request(method, params).await
    }

    /// Answer a server request (e.g. `session/request_permission`).
    pub async fn respond(&self, id: &Value, result: Value) -> Result<()> {
        self.inner.respond(id, result).await
    }

    /// Fire-and-forget notification.
    pub async fn notify(&self, method: &str, params: Value) -> Result<()> {
        self.inner.notify(method, params).await
    }
}

/// ACP provider client.
pub struct AcpClient {
    spec: AcpSpec,
    capabilities: AgentCapabilityFlags,
    binary_path: Option<PathBuf>,
}

impl AcpClient {
    pub fn new(spec: AcpSpec) -> Self {
        let binary_path = crate::process::find_binary(spec.binary);
        AcpClient {
            spec,
            capabilities: AgentCapabilityFlags {
                supports_session_persistence: true,
                supports_dynamic_modes: false,
                ..Default::default()
            },
            binary_path,
        }
    }
}

impl AcpClient {
    async fn spawn_initialized(
        &self,
        config: &AgentSessionConfig,
    ) -> Result<(Arc<AcpTransport>, mpsc::UnboundedReceiver<AcpIncoming>)> {
        let binary = self.binary_path.clone().ok_or_else(|| {
            AgentsError::ProviderUnavailable(format!(
                "ACP agent binary '{}' not found on PATH",
                self.spec.binary
            ))
        })?;
        let mut args: Vec<String> = self.spec.args.iter().map(|s| s.to_string()).collect();
        args.extend(self.spec.extra_args.iter().cloned());
        let (transport, incoming) =
            AcpTransport::spawn_with_env(&binary, &args, &config.cwd, &self.spec.env).await?;
        transport
            .request(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientCapabilities": { "fs": { "readTextFile": true, "writeTextFile": true }, "terminal": false },
                    "clientInfo": { "name": "agents-core", "version": "0.1.0" },
                }),
            )
            .await?;
        Ok((transport, incoming))
    }

    /// Test constructor with an explicit binary path.
    pub fn with_binary(spec: AcpSpec, binary_path: PathBuf) -> Self {
        AcpClient {
            spec,
            capabilities: AgentCapabilityFlags {
                supports_session_persistence: true,
                supports_dynamic_modes: false,
                ..Default::default()
            },
            binary_path: Some(binary_path),
        }
    }
}

#[async_trait]
impl AgentClient for AcpClient {
    fn provider(&self) -> &str {
        self.spec.id
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        &self.capabilities
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        let (transport, incoming) = self.spawn_initialized(config).await?;
        let new_session = transport
            .request(
                "session/new",
                json!({
                    "cwd": config.cwd,
                    "mcpServers": config
                        .mcp_servers
                        .as_ref()
                        .map(agents_core::provider::mcp_servers_acp)
                        .unwrap_or_else(|| json!([])),
                }),
            )
            .await?;
        let session_id = new_session
            .get("sessionId")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                AgentsError::provider(self.spec.id, "ACP session/new gave no sessionId")
            })?
            .to_string();
        Ok(Arc::new(AcpSession {
            provider: self.spec.id.to_string(),
            session_id,
            transport,
            incoming: Mutex::new(Some(incoming)),
            cancelled: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            pending_permissions: Mutex::new(Vec::new()),
            server_requests: Mutex::new(HashMap::new()),
            turn_counter: AtomicU64::new(0),
        }))
    }

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        // ACP `session/load` replays the previous session. On failure
        // the error propagates; the orchestrator falls back to a fresh
        // session (ensure_session), so a stale handle never wedges an
        // agent.
        let session_id = handle
            .native_handle
            .clone()
            .unwrap_or_else(|| handle.session_id.clone());
        if session_id.is_empty() {
            return Err(AgentsError::provider(
                self.spec.id,
                "ACP resume handle has no session id",
            ));
        }
        let (transport, incoming) = self.spawn_initialized(overrides).await?;
        transport
            .request(
                "session/load",
                json!({
                    "sessionId": session_id,
                    "cwd": overrides.cwd,
                    "mcpServers": overrides
                        .mcp_servers
                        .as_ref()
                        .map(agents_core::provider::mcp_servers_acp)
                        .unwrap_or_else(|| json!([])),
                }),
            )
            .await?;
        Ok(Arc::new(AcpSession {
            provider: self.spec.id.to_string(),
            session_id,
            transport,
            incoming: Mutex::new(Some(incoming)),
            cancelled: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            pending_permissions: Mutex::new(Vec::new()),
            server_requests: Mutex::new(HashMap::new()),
            turn_counter: AtomicU64::new(0),
        }))
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        Ok(ProviderCatalog {
            models: vec![AgentModelDefinition {
                provider: self.spec.id.into(),
                id: format!("{}-default", self.spec.id),
                aliases: None,
                is_selectable: Some(true),
                label: self.spec.label.into(),
                description: None,
                is_default: Some(true),
                context_window_max_tokens: None,
                thinking_options: None,
                default_thinking_option_id: None,
                legacy: None,
            }],
            modes: vec![AgentMode {
                id: "default".into(),
                label: "Default".into(),
                description: None,
                icon: None,
                color_tier: None,
                is_unattended: Some(false),
            }],
            default_mode_id: Some("default".into()),
            incomplete: Some(true),
        })
    }

    async fn is_available(&self) -> bool {
        self.binary_path.is_some()
    }
}

/// One ACP session.
pub struct AcpSession {
    provider: String,
    session_id: String,
    transport: Arc<AcpTransport>,
    incoming: Mutex<Option<mpsc::UnboundedReceiver<AcpIncoming>>>,
    cancelled: AtomicBool,
    closed: AtomicBool,
    pending_permissions: Mutex<Vec<AgentPermissionRequest>>,
    server_requests: Mutex<HashMap<String, Value>>, // request id -> request id value
    turn_counter: AtomicU64,
}

impl AcpSession {
    /// Handle one incoming server message: accumulate assistant text into
    /// `final_text` and map updates / permission requests to stream events.
    fn handle_incoming(
        &self,
        msg: AcpIncoming,
        turn_id: &str,
        events: &mpsc::UnboundedSender<AgentStreamEvent>,
        final_text: &mut String,
    ) {
        match msg {
            AcpIncoming::Notification { method, params } => {
                if method == "session/update" {
                    if let Some(update) = params.get("update") {
                        // Accumulate assistant text for the run result.
                        if update.get("sessionUpdate").and_then(|v| v.as_str())
                            == Some("agent_message_chunk")
                        {
                            if let Some(text) = update
                                .get("content")
                                .and_then(|c| c.get("text"))
                                .and_then(|t| t.as_str())
                            {
                                final_text.push_str(text);
                            }
                        }
                        self.map_update_to_event(update, turn_id, events);
                    }
                }
            }
            AcpIncoming::Request { id, method, params } => {
                if method == "session/request_permission" {
                    let request_id = params
                        .get("requestId")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let name = params
                        .get("toolCall")
                        .and_then(|t| t.get("title"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("tool")
                        .to_string();
                    self.pending_permissions
                        .lock()
                        .unwrap()
                        .push(AgentPermissionRequest {
                            id: request_id.clone(),
                            provider: self.provider.clone(),
                            name,
                            kind: "tool".into(),
                            title: None,
                            description: None,
                            input: None,
                            detail: None,
                        });
                    self.server_requests.lock().unwrap().insert(request_id, id);
                    let _ = events.send(AgentStreamEvent::PermissionRequested {
                        provider: self.provider.clone(),
                        request: self
                            .pending_permissions
                            .lock()
                            .unwrap()
                            .last()
                            .cloned()
                            .unwrap(),
                        turn_id: Some(turn_id.to_string()),
                    });
                }
            }
        }
    }

    fn map_update_to_event(
        &self,
        update: &Value,
        turn_id: &str,
        events: &mpsc::UnboundedSender<AgentStreamEvent>,
    ) {
        let kind = update.get("sessionUpdate").and_then(|v| v.as_str());
        match kind {
            Some("agent_message_chunk") => {
                if let Some(text) = update
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(|t| t.as_str())
                {
                    let _ = events.send(AgentStreamEvent::Timeline {
                        item: agents_core::TimelineItem::new(
                            Some(turn_id.to_string()),
                            agents_core::TimelineKind::AssistantMessage {
                                message_id: format!("{turn_id}-msg"),
                                text: text.to_string(),
                            },
                        ),
                        provider: self.provider.clone(),
                        turn_id: Some(turn_id.to_string()),
                        timestamp: None,
                        turn_metrics: None,
                    });
                }
            }
            Some("agent_thought_chunk") => {
                if let Some(text) = update
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(|t| t.as_str())
                {
                    let _ = events.send(AgentStreamEvent::Timeline {
                        item: agents_core::TimelineItem::new(
                            Some(turn_id.to_string()),
                            agents_core::TimelineKind::Reasoning {
                                text: text.to_string(),
                            },
                        ),
                        provider: self.provider.clone(),
                        turn_id: Some(turn_id.to_string()),
                        timestamp: None,
                        turn_metrics: None,
                    });
                }
            }
            Some("tool_call") | Some("tool_call_update") => {
                let call_id = update
                    .get("toolCallId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let name = update
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("tool")
                    .to_string();
                let status = update
                    .get("status")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let _ = events.send(AgentStreamEvent::Timeline {
                    item: agents_core::TimelineItem::new(
                        Some(turn_id.to_string()),
                        agents_core::TimelineKind::ToolCall {
                            call_id,
                            name,
                            input: update.get("rawInput").cloned(),
                            status,
                            error: None,
                        },
                    ),
                    provider: self.provider.clone(),
                    turn_id: Some(turn_id.to_string()),
                    timestamp: None,
                    turn_metrics: None,
                });
            }
            _ => {}
        }
    }
}

#[async_trait]
impl AgentSession for AcpSession {
    fn provider(&self) -> &str {
        &self.provider
    }

    fn id(&self) -> Option<&str> {
        Some(&self.session_id)
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        static CAPS: std::sync::OnceLock<AgentCapabilityFlags> = std::sync::OnceLock::new();
        CAPS.get_or_init(AgentCapabilityFlags::default)
    }

    async fn run(
        &self,
        prompt: &str,
        events: &mpsc::UnboundedSender<AgentStreamEvent>,
    ) -> Result<AgentRunResult> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(&self.provider, "session is closed"));
        }
        self.cancelled.store(false, Ordering::SeqCst);
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = format!("acp-turn-{turn_no}");
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.provider.clone(),
            turn_id: Some(turn_id.clone()),
        });
        let mut incoming = self.incoming.lock().unwrap().take().ok_or_else(|| {
            AgentsError::provider(&self.provider, "ACP session already has a running turn")
        })?;
        let session_id = self.session_id.clone();
        let prompt_value = json!({
            "sessionId": session_id,
            "prompt": [{ "type": "text", "text": prompt }],
        });
        let response_fut = self.transport.request("session/prompt", prompt_value);
        tokio::pin!(response_fut);
        let mut final_text = String::new();
        let mut outcome: Result<Value> = Err(AgentsError::provider(&self.provider, "no result"));
        loop {
            tokio::select! {
                incoming_msg = incoming.recv() => {
                    match incoming_msg {
                        Some(msg) => self.handle_incoming(msg, &turn_id, events, &mut final_text),
                        None => {
                            outcome = Err(AgentsError::provider(&self.provider, "ACP process ended mid-turn"));
                            break;
                        }
                    }
                }
                // Tick so interrupt() is honoured even when the
                // agent sends nothing (silent turn).
                _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}
                result = &mut response_fut => {
                    outcome = result;
                    // The response can win the select while updates that
                    // arrived just before it are still queued; drain them
                    // so the run result keeps the assistant text.
                    while let Ok(msg) = incoming.try_recv() {
                        self.handle_incoming(msg, &turn_id, events, &mut final_text);
                    }
                    break;
                }
            }
            if self.cancelled.load(Ordering::SeqCst) {
                let _ = self
                    .transport
                    .request("session/cancel", json!({ "sessionId": session_id }))
                    .await;
                break;
            }
        }
        // Return the receiver so the next turn can listen again.
        *self.incoming.lock().unwrap() = Some(incoming);
        match outcome {
            Ok(result) => {
                let stop = result
                    .get("stopReason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("end_turn");
                if stop == "cancelled" || self.cancelled.load(Ordering::SeqCst) {
                    let _ = events.send(AgentStreamEvent::TurnCanceled {
                        provider: self.provider.clone(),
                        reason: "cancelled".into(),
                        turn_id: Some(turn_id),
                    });
                    Ok(AgentRunResult {
                        session_id: self.session_id.clone(),
                        final_text,
                        usage: None,
                        timeline: Vec::new(),
                        canceled: true,
                    })
                } else {
                    let _ = events.send(AgentStreamEvent::TurnCompleted {
                        provider: self.provider.clone(),
                        usage: None,
                        turn_id: Some(turn_id),
                        metrics: None,
                    });
                    Ok(AgentRunResult {
                        session_id: self.session_id.clone(),
                        final_text,
                        usage: None,
                        timeline: Vec::new(),
                        canceled: false,
                    })
                }
            }
            Err(e) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.provider.clone(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                Err(e)
            }
        }
    }

    async fn start_turn(&self, _prompt: &str) -> Result<String> {
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(format!("acp-turn-{turn_no}"))
    }

    async fn steer_active_turn(&self, _prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        Ok(false) // ACP prompt is one-shot per turn in v1
    }

    async fn interrupt(&self) -> Result<()> {
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        Ok(RuntimeInfo {
            provider: self.provider.clone(),
            session_id: Some(self.session_id.clone()),
            model: None,
            thinking_option_id: None,
            mode_id: Some("default".into()),
            extra: None,
        })
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(vec![AgentMode {
            id: "default".into(),
            label: "Default".into(),
            description: None,
            icon: None,
            color_tier: None,
            is_unattended: Some(false),
        }])
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some("default".into()))
    }

    async fn set_mode(&self, _mode_id: &str) -> Result<()> {
        Ok(())
    }

    async fn set_model(&self, _model_id: Option<&str>) -> Result<()> {
        Ok(())
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest> {
        self.pending_permissions.lock().unwrap().clone()
    }

    async fn respond_to_permission(
        &self,
        request_id: &str,
        response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        let id = self.server_requests.lock().unwrap().remove(request_id);
        if let Some(id) = id {
            let outcome = match response {
                AgentPermissionResponse::Allow { .. } => {
                    json!({ "outcome": { "outcome": "approved" } })
                }
                AgentPermissionResponse::Deny { .. } => {
                    json!({ "outcome": { "outcome": "denied" } })
                }
            };
            self.transport.respond(&id, outcome).await?;
        }
        self.pending_permissions
            .lock()
            .unwrap()
            .retain(|r| r.id != request_id);
        Ok(None)
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        Some(PersistenceHandle {
            provider: self.provider.clone(),
            session_id: self.session_id.clone(),
            native_handle: None,
            metadata: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acp_specs_are_known_binaries() {
        let ids: Vec<&str> = builtin_acp_specs().iter().map(|s| s.id).collect();
        assert!(ids.contains(&"cursor"));
        assert!(ids.contains(&"kimi"));
        assert!(ids.contains(&"kiro"));
        assert!(ids.contains(&"trae"));
        assert!(ids.contains(&"copilot"));
        assert!(ids.contains(&"antigravity"));
        let copilot = builtin_acp_specs()
            .into_iter()
            .find(|s| s.id == "copilot")
            .unwrap();
        assert_eq!(copilot.binary, "copilot");
        assert_eq!(copilot.args, vec!["--acp"]);
        let antigravity = builtin_acp_specs()
            .into_iter()
            .find(|s| s.id == "antigravity")
            .unwrap();
        assert_eq!(antigravity.binary, "agy");
        assert_eq!(antigravity.args, vec!["acp"]);
    }

    /// Full ACP loop against a mock agent (shell script speaking ACP):
    /// initialize → session/new → session/prompt with streamed
    /// agent_message_chunk + tool_call updates → end_turn.
    #[tokio::test]
    async fn acp_session_run_against_mock_agent() {
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\"}}"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Hello "}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"tool_call","toolCallId":"tc1","title":"Read","status":"completed","rawInput":{"path":"/x"}}}}'
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-mock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);

        let spec = AcpSpec {
            id: "mock-acp",
            label: "Mock ACP",
            binary: Box::leak(script.to_string_lossy().into_owned().into_boxed_str()),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
        };
        let client = AcpClient::new(spec);
        assert!(client.is_available().await);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(session.id(), Some("acp-sess-1"));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "Hello ");
        assert_eq!(result.session_id, "acp-sess-1");
        assert!(!result.canceled);
        drop(tx);
        let mut saw_text = false;
        let mut saw_tool_call = false;
        let mut saw_completed = false;
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::Timeline { item, .. } => match item.kind {
                    agents_core::TimelineKind::AssistantMessage { text, .. } => {
                        assert_eq!(text, "Hello ");
                        saw_text = true;
                    }
                    agents_core::TimelineKind::ToolCall { call_id, name, .. } => {
                        assert_eq!(call_id, "tc1");
                        assert_eq!(name, "Read");
                        saw_tool_call = true;
                    }
                    _ => {}
                },
                AgentStreamEvent::TurnCompleted { .. } => saw_completed = true,
                _ => {}
            }
        }
        assert!(saw_text && saw_tool_call && saw_completed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_resume_uses_session_load() {
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1}}"
      ;;
    *'"method":"session/load"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      case "$line" in
        *'"sessionId":"acp-sess-9"'*)
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
          ;;
        *)
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{\"code\":-32602,\"message\":\"unknown session\"}}"
          ;;
      esac
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-resume-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let spec = AcpSpec {
            id: "mock-acp",
            label: "Mock ACP",
            binary: "mock-acp",
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
        };
        let client = AcpClient::with_binary(spec, script);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let handle = PersistenceHandle {
            provider: "mock-acp".into(),
            session_id: "acp-sess-9".into(),
            native_handle: None,
            metadata: None,
        };
        let session = client.resume_session(&handle, &config).await.unwrap();
        assert_eq!(session.id(), Some("acp-sess-9"));
        let bad = PersistenceHandle {
            session_id: "nope".into(),
            ..handle
        };
        assert!(client.resume_session(&bad, &config).await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
