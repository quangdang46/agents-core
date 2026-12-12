//! Pi provider over Pi's own JSONL RPC (`pi --mode rpc`).
//!
//! Port of `packages/server/src/server/agent/providers/pi/`
//! (`runtime.ts`, `cli-runtime.ts`, `rpc-types.ts`) and the shared
//! `providers/jsonl-rpc-process.ts`.
//!
//! Pi is NOT ACP and has no one-shot mode: the daemon launches
//! `pi --mode rpc` (plus `--model`, `--thinking`, `--session` /
//! `--no-session`, `--mcp-config`, `--extension` as configured) and
//! speaks newline-delimited JSON frames over stdio. A frame is either a
//! command (`{ id, type: "prompt" | "steer" | "abort" | "get_state" | ...,
//! ... }`), its response (`{ type: "response", id, success, data?, error? }`)
//! or an event (`{ type: "message_update" | "tool_execution_start" |
//! "tool_execution_end" | "agent_end" | "agent_settled" | ... }`).
//!
//! Turn flow (TS `PiCliRuntime`):
//!
//! ```text
//! -> { id, type: "prompt", message, streamingBehavior? }   (no timeout: the
//!      response arrives when the turn ends)
//! <- { type: "message_update", assistantMessageEvent: { type: "text_delta", delta } }
//! <- { type: "tool_execution_start", toolCallId, toolName, args }
//! <- { type: "tool_execution_end", toolCallId, toolName, result, isError? }
//! <- { type: "agent_end" } / { type: "agent_settled" }
//! <- { type: "response", id, success: true, data }
//! -> { id, type: "steer", message }                        (steer the live turn)
//! -> { id, type: "abort" }                                 (interrupt; Pi clears
//!      its queue first, inside a 5s budget)
//! ```
//!
//! Resume plumbing is ported (`--session <handle>` + `get_state`
//! liveness, resumed handle echoed via `describe_persistence`), but
//! capturing the handle of a *new* session is not: the repo does not
//! record the `get_state.data` shape, so `supports_session_persistence`
//! stays `false` until a real Pi sample settles it (capability
//! honesty, `docs/providers.md`). NOT ported yet: session import
//! from `~/.pi/agent/sessions`
//! (`history-mapper.ts`, `transcript.ts`), extension UI answers
//! (`extension_ui_request` / `extension_ui_response`), MCP config
//! passthrough, usage polling (`usage-poller.ts`), and the `rpc-ui`
//! protocol mode (same framing, richer UI events).

use crate::process::find_binary;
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
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{timeout, Duration};

/// Default wall-clock timeout for control-plane RPCs (TS
/// `JSONL_RPC_DEFAULT_TIMEOUT_MS`).
/// 60s per `docs/custom-providers.md` (`options.rpcTimeoutMs`
/// default); options plumbing is not wired yet.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
/// Tick for re-checking the cancel flag while a turn runs.
const RECV_TICK_MS: u64 = 100;

/// Pi's `--mode` values (TS `PiStartSessionInput.protocolMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PiProtocolMode {
    Rpc,
    RpcUi,
}

impl PiProtocolMode {
    pub fn as_arg(&self) -> &'static str {
        match self {
            PiProtocolMode::Rpc => "rpc",
            PiProtocolMode::RpcUi => "rpc-ui",
        }
    }
}

/// Build the `pi` launch argv (TS `buildPiLaunch` / `appendPiLaunchArgs`).
/// `session` is a Pi session name to resume (`--session <name>`); `None`
/// with `no_session` unset lets Pi pick its own session.
pub fn pi_launch_args(
    mode: PiProtocolMode,
    model: Option<&str>,
    thinking: Option<&str>,
    session: Option<&str>,
    no_session: bool,
) -> Vec<String> {
    let mut argv = vec!["--mode".to_string(), mode.as_arg().to_string()];
    if let Some(model) = model {
        argv.push("--model".to_string());
        argv.push(model.to_string());
    }
    if let Some(thinking) = thinking {
        argv.push("--thinking".to_string());
        argv.push(thinking.to_string());
    }
    if no_session {
        argv.push("--no-session".to_string());
    } else if let Some(session) = session {
        argv.push("--session".to_string());
        argv.push(session.to_string());
    }
    argv
}

/// One incoming Pi event frame (anything that is not a `response`).
pub type PiEvent = Value;

/// JSONL-RPC transport over a Pi child process's stdio.
pub struct PiTransport {
    stdin: tokio::sync::Mutex<ChildStdin>,
    next_id: AtomicU64,
    pending: Mutex<HashMap<String, oneshot::Sender<std::result::Result<Value, String>>>>,
    events_tx: mpsc::UnboundedSender<PiEvent>,
    _child: Mutex<Option<Child>>,
}

impl PiTransport {
    /// Spawn the Pi process and start the reader task.
    pub async fn spawn(
        binary: &PathBuf,
        args: &[String],
        cwd: &str,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<PiEvent>)> {
        let mut child = crate::process::spawn_retrying_etxtbsy(|| {
            let mut cmd = Command::new(binary);
            cmd.args(args)
                .current_dir(cwd)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
            crate::process::strip_child_secret_env(&mut cmd);
            crate::process::configure_provider_child(&mut cmd);
            cmd
        })
        .await
        .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
        crate::process::drain_child_stderr(&mut child);
        let stdin = child.stdin.take().ok_or_else(|| {
            AgentsError::provider(binary.to_string_lossy(), "no stdin on Pi process")
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            AgentsError::provider(binary.to_string_lossy(), "no stdout on Pi process")
        })?;
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let transport = Arc::new(PiTransport {
            stdin: tokio::sync::Mutex::new(stdin),
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            events_tx: events_tx.clone(),
            _child: Mutex::new(Some(child)),
        });
        let reader = transport.clone();
        tokio::spawn(async move {
            let mut reader_io = BufReader::new(stdout);
            loop {
                match agents_core::line_reader::read_line_bounded(
                    &mut reader_io,
                    agents_core::line_reader::MAX_STDIO_LINE_BYTES,
                )
                .await
                {
                    Ok(agents_core::line_reader::BoundedLine::Line(line)) => {
                        if line.trim().is_empty() {
                            continue;
                        }
                        reader.handle_line(&line);
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        // Oversized line: kill the child rather
                        // than buffering without bound; pending
                        // requests fail below as on EOF.
                        if let Some(child) = reader._child.lock().unwrap().as_mut() {
                            crate::process::kill_child_group(child);
                        }
                        break;
                    }
                    _ => break, // EOF or error: process ended
                }
            }
            let mut pending = reader.pending.lock().unwrap();
            for (_, tx) in pending.drain() {
                let _ = tx.send(Err("Pi process ended".to_string()));
            }
        });
        Ok((transport, events_rx))
    }

    fn handle_line(&self, line: &str) {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return;
        };
        if value.get("type").and_then(|t| t.as_str()) == Some("response") {
            if let Some(id) = value.get("id").and_then(|v| v.as_str()) {
                let tx = self.pending.lock().unwrap().remove(id);
                if let Some(tx) = tx {
                    let out = if value
                        .get("success")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false)
                    {
                        Ok(value.get("data").cloned().unwrap_or(Value::Null))
                    } else {
                        Err(value
                            .get("error")
                            .and_then(|e| e.as_str())
                            .unwrap_or("Pi RPC error")
                            .to_string())
                    };
                    let _ = tx.send(out);
                    return;
                }
            }
        }
        let _ = self.events_tx.send(value);
    }

    /// Send a command and await its response. `wait_timeout` of `None`
    /// waits indefinitely (turns); `Some` bounds control-plane calls.
    pub async fn request(&self, command: Value, wait_timeout: Option<Duration>) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst).to_string();
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id.clone(), tx);
        let mut frame = command;
        if let Some(obj) = frame.as_object_mut() {
            obj.insert("id".to_string(), Value::String(id));
        }
        self.send_frame(&frame).await?;
        let wait = async {
            rx.await
                .map_err(|_| AgentsError::provider("pi", "Pi RPC request canceled"))?
                .map_err(|e| AgentsError::provider("pi", e))
        };
        match wait_timeout {
            Some(limit) => timeout(limit, wait)
                .await
                .map_err(|_| AgentsError::provider("pi", "Pi RPC request timed out"))?,
            None => wait.await,
        }
    }

    /// Fire-and-forget frame (e.g. `extension_ui_response`).
    pub async fn send(&self, frame: Value) -> Result<()> {
        self.send_frame(&frame).await
    }

    async fn send_frame(&self, frame: &Value) -> Result<()> {
        let mut line = serde_json::to_string(frame).map_err(AgentsError::Serde)?;
        line.push('\n');
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| AgentsError::provider("pi", e.to_string()))?;
        stdin
            .flush()
            .await
            .map_err(|e| AgentsError::provider("pi", e.to_string()))?;
        Ok(())
    }
}

/// A Pi client.
pub struct PiClient {
    binary: Option<PathBuf>,
    args: Vec<String>,
}

impl PiClient {
    // new() scans PATH/env for the provider binary; Default would hide that.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        PiClient {
            binary: find_binary("pi"),
            args: vec![],
        }
    }

    /// Build a client around an explicit command (tests use a mock script).
    pub fn with_command(binary: PathBuf, args: Vec<String>) -> Self {
        PiClient {
            binary: Some(binary),
            args,
        }
    }

    /// Shared create/resume spawn: launch argv carries
    /// `--session <handle>` on resume, then a `get_state` liveness
    /// check must answer before the session is handed out.
    async fn spawn_session(
        &self,
        config: &AgentSessionConfig,
        resume: Option<PersistenceHandle>,
    ) -> Result<Arc<dyn AgentSession>> {
        let binary = self.binary.clone().ok_or_else(|| {
            AgentsError::ProviderUnavailable(
                "provider 'pi' CLI binary 'pi' not found on PATH".to_string(),
            )
        })?;
        let session_arg = resume.as_ref().map(|handle| {
            handle
                .native_handle
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| handle.session_id.clone())
        });
        let mut args = self.args.clone();
        args.extend(pi_launch_args(
            PiProtocolMode::Rpc,
            config.model.as_deref(),
            None,
            session_arg.as_deref(),
            false,
        ));
        let (transport, events) = PiTransport::spawn(&binary, &args, &config.cwd).await?;
        transport
            .request(json!({ "type": "get_state" }), Some(DEFAULT_TIMEOUT))
            .await?;
        Ok(Arc::new(PiSession {
            transport,
            events: Mutex::new(Some(events)),
            cancelled: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(config.model.clone()),
            persistence: resume,
        }))
    }
}

#[async_trait]
impl AgentClient for PiClient {
    fn provider(&self) -> &str {
        "pi"
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        static CAPS: std::sync::OnceLock<AgentCapabilityFlags> = std::sync::OnceLock::new();
        CAPS.get_or_init(|| AgentCapabilityFlags {
            supports_session_persistence: false,
            supports_reasoning_stream: true,
            ..Default::default()
        })
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        self.spawn_session(config, None).await
    }

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        if handle.provider != "pi" {
            return Err(AgentsError::ProviderUnavailable(format!(
                "Pi cannot resume a '{}' session handle",
                handle.provider
            )));
        }
        let session = handle
            .native_handle
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(handle.session_id.as_str());
        if session.trim().is_empty() {
            return Err(AgentsError::ProviderUnavailable(
                "Pi resume handle is empty; start a fresh Pi session".to_string(),
            ));
        }
        self.spawn_session(overrides, Some(handle.clone())).await
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        Ok(ProviderCatalog {
            models: vec![AgentModelDefinition {
                provider: "pi".to_string(),
                id: "pi-default".to_string(),
                aliases: None,
                is_selectable: Some(true),
                label: "Pi (default model)".to_string(),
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
        self.binary.is_some()
    }
}

/// One Pi RPC session.
pub struct PiSession {
    transport: Arc<PiTransport>,
    events: Mutex<Option<mpsc::UnboundedReceiver<PiEvent>>>,
    cancelled: AtomicBool,
    closed: AtomicBool,
    turn_counter: AtomicU64,
    model: Mutex<Option<String>>,
    /// Handle this session was resumed from, echoed back so the
    /// orchestrator keeps persisting the same native session.
    persistence: Option<PersistenceHandle>,
}

impl PiSession {
    fn timeline_event(&self, turn_id: &str, kind: agents_core::TimelineKind) -> AgentStreamEvent {
        AgentStreamEvent::Timeline {
            item: agents_core::TimelineItem::new(Some(turn_id.to_string()), kind),
            provider: "pi".to_string(),
            turn_id: Some(turn_id.to_string()),
            timestamp: None,
            turn_metrics: None,
        }
    }

    /// Map one Pi event frame to core events, accumulating assistant text.
    fn map_event(
        &self,
        event: &Value,
        turn_id: &str,
        events: &mpsc::UnboundedSender<AgentStreamEvent>,
        final_text: &mut String,
    ) {
        let Some(kind) = event.get("type").and_then(|t| t.as_str()) else {
            return;
        };
        match kind {
            "message_update" => {
                let Some(update) = event.get("assistantMessageEvent") else {
                    return;
                };
                let update_kind = update.get("type").and_then(|t| t.as_str());
                let delta = update.get("delta").and_then(|v| v.as_str());
                match (update_kind, delta) {
                    (Some("text_delta"), Some(delta)) => {
                        final_text.push_str(delta);
                        let _ = events.send(self.timeline_event(
                            turn_id,
                            agents_core::TimelineKind::AssistantMessage {
                                message_id: format!("{turn_id}-msg"),
                                text: delta.to_string(),
                            },
                        ));
                    }
                    (Some("thinking_delta"), Some(delta)) => {
                        let _ = events.send(self.timeline_event(
                            turn_id,
                            agents_core::TimelineKind::Reasoning {
                                text: delta.to_string(),
                            },
                        ));
                    }
                    _ => {}
                }
            }
            "tool_execution_start" => {
                let call_id = event
                    .get("toolCallId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let name = event
                    .get("toolName")
                    .and_then(|v| v.as_str())
                    .unwrap_or("tool")
                    .to_string();
                let _ = events.send(self.timeline_event(
                    turn_id,
                    agents_core::TimelineKind::ToolCall {
                        call_id,
                        name,
                        input: event.get("args").cloned(),
                        status: Some("running".to_string()),
                        error: None,
                    },
                ));
            }
            "tool_execution_end" => {
                let call_id = event
                    .get("toolCallId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let is_error = event
                    .get("isError")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let _ = events.send(self.timeline_event(
                    turn_id,
                    agents_core::TimelineKind::ToolResult {
                        call_id,
                        output: event.get("result").cloned(),
                        status: Some(if is_error {
                            "error".to_string()
                        } else {
                            "completed".to_string()
                        }),
                    },
                ));
            }
            // agent_start / turn_start / message_start / message_end /
            // compaction_* / auto_retry_* / agent_end / agent_settled /
            // extension_ui_request / command_output: no direct timeline
            // mapping in v1 (agent_end/agent_settled only gate the run
            // loop indirectly via the prompt response).
            _ => {}
        }
    }
}

#[async_trait]
impl AgentSession for PiSession {
    fn provider(&self) -> &str {
        "pi"
    }

    fn id(&self) -> Option<&str> {
        self.persistence.as_ref().map(|h| h.session_id.as_str())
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
            return Err(AgentsError::provider("pi", "session is closed"));
        }
        self.cancelled.store(false, Ordering::SeqCst);
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = format!("pi-turn-{turn_no}");
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: "pi".to_string(),
            turn_id: Some(turn_id.clone()),
        });
        let mut incoming =
            self.events.lock().unwrap().take().ok_or_else(|| {
                AgentsError::provider("pi", "Pi session already has a running turn")
            })?;
        // The prompt response arrives when the turn ends; events stream in
        // meanwhile on the same channel.
        let response_fut = self
            .transport
            .request(json!({ "type": "prompt", "message": prompt }), None);
        tokio::pin!(response_fut);
        let mut final_text = String::new();
        let outcome: Result<Value>;
        loop {
            if self.cancelled.load(Ordering::SeqCst) {
                // Pi clears its queue before aborting (TS STOP_WORK_TIMEOUT_MS).
                let _ = self
                    .transport
                    .request(json!({ "type": "abort" }), Some(Duration::from_secs(5)))
                    .await;
                outcome = Err(AgentsError::provider("pi", "turn interrupted"));
                break;
            }
            tokio::select! {
                incoming_msg = incoming.recv() => {
                    match incoming_msg {
                        Some(event) => self.map_event(&event, &turn_id, events, &mut final_text),
                        None => {
                            outcome = Err(AgentsError::provider("pi", "Pi process ended mid-turn"));
                            break;
                        }
                    }
                }
                result = &mut response_fut => {
                    outcome = result;
                    // The response can win the select while events that
                    // arrived just before it are still queued; drain them
                    // so the run keeps the streamed text and tool calls.
                    while let Ok(event) = incoming.try_recv() {
                        self.map_event(&event, &turn_id, events, &mut final_text);
                    }
                    break;
                }
                _ = tokio::time::sleep(Duration::from_millis(RECV_TICK_MS)) => {
                    // Tick: re-check the cancel flag.
                }
            }
        }
        *self.events.lock().unwrap() = Some(incoming);
        match outcome {
            Ok(_) => {
                let _ = events.send(AgentStreamEvent::TurnCompleted {
                    provider: "pi".to_string(),
                    usage: None,
                    turn_id: Some(turn_id),
                    metrics: None,
                });
                Ok(AgentRunResult {
                    session_id: String::new(),
                    final_text,
                    usage: None,
                    timeline: Vec::new(),
                    canceled: false,
                })
            }
            Err(e) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: "pi".to_string(),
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
        Ok(format!("pi-turn-{turn_no}"))
    }

    async fn steer_active_turn(&self, prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        // Pi steers by sending a follow-up prompt into the live turn; when
        // no turn is live the request fails and the caller queues instead.
        match self
            .transport
            .request(
                json!({ "type": "steer", "message": prompt }),
                Some(DEFAULT_TIMEOUT),
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(_) => Ok(false),
        }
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
            provider: "pi".to_string(),
            session_id: None,
            model: self.model.lock().unwrap().clone(),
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

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        *self.model.lock().unwrap() = model_id.map(str::to_string);
        Ok(())
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest> {
        Vec::new()
    }

    async fn respond_to_permission(
        &self,
        _request_id: &str,
        _response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        self.persistence.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launch_args_match_ts() {
        assert_eq!(
            pi_launch_args(PiProtocolMode::Rpc, None, None, None, false),
            vec!["--mode", "rpc"]
        );
        assert_eq!(
            pi_launch_args(
                PiProtocolMode::Rpc,
                Some("m1"),
                Some("high"),
                Some("sess-1"),
                false
            ),
            vec![
                "--mode",
                "rpc",
                "--model",
                "m1",
                "--thinking",
                "high",
                "--session",
                "sess-1"
            ]
        );
        assert_eq!(
            pi_launch_args(PiProtocolMode::RpcUi, None, None, None, true),
            vec!["--mode", "rpc-ui", "--no-session"]
        );
    }

    /// Full Pi loop against a mock `pi` (shell script speaking Pi's JSONL
    /// RPC): get_state → prompt with streamed text + tool execution →
    /// response.
    #[tokio::test]
    async fn pi_run_against_mock() {
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"type":"get_state"'*)
      id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{}}"
      ;;
    *'"type":"prompt"'*)
      id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
      printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Hello "}}'
      printf '%s\n' '{"type":"tool_execution_start","toolCallId":"tc1","toolName":"read","args":{"path":"/x"}}'
      printf '%s\n' '{"type":"tool_execution_end","toolCallId":"tc1","toolName":"read","result":"contents"}'
      printf '%s\n' '{"type":"agent_end","messages":[]}'
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-pi-mock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-pi.sh", MOCK_SCRIPT);

        let client = PiClient::with_command(script.clone(), vec![]);
        assert!(client.is_available().await);
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "Hello ");
        drop(tx);
        let mut saw_text = false;
        let mut saw_tool_call = false;
        let mut saw_tool_result = false;
        let mut saw_completed = false;
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::Timeline { item, .. } => match item.kind {
                    agents_core::TimelineKind::AssistantMessage { text, .. } => {
                        assert_eq!(text, "Hello ");
                        saw_text = true;
                    }
                    agents_core::TimelineKind::ToolCall { name, .. } => {
                        assert_eq!(name, "read");
                        saw_tool_call = true;
                    }
                    agents_core::TimelineKind::ToolResult { .. } => {
                        saw_tool_result = true;
                    }
                    _ => {}
                },
                AgentStreamEvent::TurnCompleted { .. } => saw_completed = true,
                _ => {}
            }
        }
        assert!(saw_text && saw_tool_call && saw_tool_result && saw_completed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pi_resume_against_mock_and_handle_validation() {
        let dir = std::env::temp_dir().join(format!("agents-pi-resume-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let argv_file = dir.join("argv.txt");
        let script_body = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nwhile IFS= read -r line; do\n  id=$(printf '%s' \"$line\" | grep -o '\"id\":\"[^\"]*\"' | sed 's/\"id\":\"//;s/\"//')\n  printf '%s\\n' \"{{\\\"type\\\":\\\"response\\\",\\\"id\\\":\\\"$id\\\",\\\"success\\\":true,\\\"data\\\":{{}}}}\"\ndone\n",
            argv_file.display()
        );
        let script = crate::write_mock_script(&dir, "mock-pi.sh", &script_body);
        let client = PiClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        // Wrong-provider and empty handles fail before any spawn.
        let wrong = PersistenceHandle {
            provider: "codex".into(),
            session_id: "s1".into(),
            native_handle: None,
            metadata: None,
        };
        assert!(client.resume_session(&wrong, &config).await.is_err());
        let empty = PersistenceHandle {
            provider: "pi".into(),
            session_id: String::new(),
            native_handle: Some("  ".into()),
            metadata: None,
        };
        assert!(client.resume_session(&empty, &config).await.is_err());
        assert!(!argv_file.exists(), "invalid handles must not spawn");

        let handle = PersistenceHandle {
            provider: "pi".into(),
            session_id: "sess-9".into(),
            native_handle: Some("/tmp/pi-session.jsonl".into()),
            metadata: None,
        };
        let session = client.resume_session(&handle, &config).await.unwrap();
        let argv = std::fs::read_to_string(&argv_file).unwrap();
        assert!(argv.contains("--session\n/tmp/pi-session.jsonl"), "{argv}");
        assert_eq!(session.id(), Some("sess-9"));
        assert_eq!(
            session
                .describe_persistence()
                .unwrap()
                .native_handle
                .as_deref(),
            Some("/tmp/pi-session.jsonl")
        );
        // Capability honesty: new-session handle capture is unproven.
        assert!(!client.capabilities().supports_session_persistence);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
