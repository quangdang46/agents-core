//! OpenCode provider over `opencode serve` HTTP + SSE.
//!
//! Port of `packages/server/src/server/agent/providers/opencode/`
//! (`server-manager.ts`, `runtime-client.ts`, `v2/`). OpenCode is a
//! client-server system, not just a CLI: `opencode serve` runs a headless
//! HTTP server (OpenAPI 3.1 served live at `/doc`) with plain-HTTP
//! request/response for commands and Server-Sent Events for streaming.
//! There is no WebSocket.
//!
//! ```text
//! opencode serve [--port <n> --hostname 127.0.0.1]   (server; one shared process)
//! GET  /global/health                  -> { healthy: true, version }
//! POST /session { parentID?, title? }  -> Session { id, ... }
//! POST /session/:id/message { parts: [{ type: "text", text }], model? }
//!                                      -> { info, parts } (blocks until the turn ends)
//! POST /session/:id/prompt_async { ... } -> 204 (results arrive via SSE)
//! POST /session/:id/abort
//! GET  /event                          -> text/event-stream (server.connected first)
//! POST /permission/:requestID/reply
//! ```
//!
//! Auth: when `OPENCODE_SERVER_PASSWORD` is set the server expects
//! `Authorization: Basic base64("opencode:<password>")`; requests are
//! scoped to a project with the `x-opencode-directory` header.
//! The SSE stream must be opened BEFORE sending the prompt, or early
//! events are lost.
//!
//! Event mapping (bus events, `properties` carry the payload):
//! `message.part.delta` (text deltas) and `message.part.updated` stream
//! assistant text; `tool` parts become tool calls; `permission.asked`
//! becomes a permission request; `session.idle` ends the turn for the
//! async flow; `session.error` fails it.
//!
//! The HTTP client here is hand-rolled over `tokio` TCP (localhost,
//! plain HTTP, no TLS): the workspace has no HTTP client crate, and
//! adding `reqwest` is a dependency decision for the coordinator
//! (see the note in the draft). Chunked and Content-Length bodies are
//! both supported. The one-shot `opencode run` path stays in `cli.rs`.

use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentPermissionRequest, AgentPermissionResponse,
    AgentRunResult, AgentSession, AgentSessionConfig, AgentStreamEvent, ProviderCatalog,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::{timeout, Duration};

/// Budget for the OpenCode HTTP server to become usable after spawn
/// (TS `OPENCODE_SERVER_STARTUP_TIMEOUT_MS`).
pub const SERVER_STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
/// Default timeout for non-turn HTTP calls.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Minimal base64 (standard alphabet, padded) for Basic auth.
/// No `base64` crate is available in this workspace.
pub fn base64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0] as u32,
            *chunk.get(1).unwrap_or(&0) as u32,
            *chunk.get(2).unwrap_or(&0) as u32,
        ];
        let n = ((b[0] << 16) | (b[1] << 8) | b[2]) as usize;
        out.push(ALPHABET[(n >> 18) & 63] as char);
        out.push(ALPHABET[(n >> 12) & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n & 63] as char
        } else {
            '='
        });
    }
    out
}

/// One OpenCode bus event, as delivered over SSE.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenCodeEvent {
    /// Bus event type, e.g. `message.part.delta`, `session.idle`.
    pub event_type: String,
    /// `properties.sessionID` when present.
    pub session_id: Option<String>,
    /// The `properties` object (the bus payload).
    pub properties: Value,
    /// `directory` when present.
    pub directory: Option<String>,
}

impl OpenCodeEvent {
    pub fn from_value(value: &Value) -> Option<Self> {
        let event_type = value.get("type")?.as_str()?.to_string();
        let properties = value.get("properties").cloned().unwrap_or(Value::Null);
        Some(OpenCodeEvent {
            session_id: properties
                .get("sessionID")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            directory: value
                .get("directory")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            event_type,
            properties,
        })
    }
}

/// Parse one SSE event block (lines up to the blank line) into an
/// [`OpenCodeEvent`]. Handles `data:` lines (joined with `\n`) and an
/// `event:` line as the type fallback.
pub fn parse_sse_block(block: &str) -> Option<OpenCodeEvent> {
    let mut event_name: Option<String> = None;
    let mut data = String::new();
    for line in block.lines() {
        if let Some(rest) = line.strip_prefix("data:") {
            let rest = rest.strip_prefix(' ').unwrap_or(rest);
            if !data.is_empty() {
                data.push('\n');
            }
            data.push_str(rest);
        } else if let Some(rest) = line.strip_prefix("event:") {
            event_name = Some(rest.trim().to_string());
        }
    }
    if data.is_empty() {
        return None;
    }
    let value: Value = serde_json::from_str(&data).ok()?;
    let mut event = OpenCodeEvent::from_value(&value)?;
    if let Some(name) = event_name {
        if event.event_type.is_empty() {
            event.event_type = name;
        }
    }
    Some(event)
}

/// Minimal HTTP client for a localhost OpenCode server.
#[derive(Debug, Clone)]
pub struct OpenCodeHttp {
    pub host: String,
    pub port: u16,
    /// `opencode:<password>` Basic auth, when the server has a password.
    pub password: Option<String>,
    /// Project directory for the `x-opencode-directory` header.
    pub directory: Option<String>,
}

impl OpenCodeHttp {
    pub fn new(host: &str, port: u16) -> Self {
        OpenCodeHttp {
            host: host.to_string(),
            port,
            password: None,
            directory: None,
        }
    }

    fn auth_header(&self) -> Option<String> {
        self.password.as_ref().map(|password| {
            format!(
                "Basic {}",
                base64_encode(format!("opencode:{password}").as_bytes())
            )
        })
    }

    async fn connect(&self) -> Result<TcpStream> {
        TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| AgentsError::provider("opencode", e.to_string()))
    }

    /// One request/response round trip. Returns `(status, body)`.
    pub async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        wait_timeout: Option<Duration>,
    ) -> Result<(u16, Value)> {
        let work = async {
            let mut stream = self.connect().await?;
            let body_bytes = body
                .as_ref()
                .map(|b| serde_json::to_vec(b).map_err(AgentsError::Serde))
                .transpose()?
                .unwrap_or_default();
            let mut head = format!(
                "{method} {path} HTTP/1.1\r\nHost: {}:{}\r\nAccept: application/json\r\nConnection: close\r\n",
                self.host, self.port
            );
            if let Some(auth) = self.auth_header() {
                head.push_str(&format!("Authorization: {auth}\r\n"));
            }
            if let Some(dir) = &self.directory {
                head.push_str(&format!("x-opencode-directory: {dir}\r\n"));
            }
            if body.is_some() {
                head.push_str("Content-Type: application/json\r\n");
            }
            head.push_str(&format!("Content-Length: {}\r\n\r\n", body_bytes.len()));
            stream
                .write_all(head.as_bytes())
                .await
                .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
            stream
                .write_all(&body_bytes)
                .await
                .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
            let (status, _, body) = read_http_response(&mut stream).await?;
            let value = if body.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&body).unwrap_or(Value::Null)
            };
            Ok((status, value))
        };
        match wait_timeout {
            Some(limit) => timeout(limit, work)
                .await
                .map_err(|_| AgentsError::provider("opencode", "HTTP request timed out"))?,
            None => work.await,
        }
    }

    /// Open the SSE event stream. The caller reads [`OpenCodeEvent`]s
    /// from the returned reader until it ends.
    pub async fn event_stream(&self) -> Result<OpenCodeSseStream> {
        let mut stream = self.connect().await?;
        let mut head = format!(
            "GET /event HTTP/1.1\r\nHost: {}:{}\r\nAccept: text/event-stream\r\n",
            self.host, self.port
        );
        if let Some(auth) = self.auth_header() {
            head.push_str(&format!("Authorization: {auth}\r\n"));
        }
        if let Some(dir) = &self.directory {
            head.push_str(&format!("x-opencode-directory: {dir}\r\n"));
        }
        head.push_str("\r\n");
        stream
            .write_all(head.as_bytes())
            .await
            .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader
            .read_line(&mut status_line)
            .await
            .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
        if !status_line.contains(" 200") {
            return Err(AgentsError::provider(
                "opencode",
                format!("event stream rejected: {}", status_line.trim()),
            ));
        }
        // Skip headers.
        loop {
            let mut line = String::new();
            reader
                .read_line(&mut line)
                .await
                .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
            if line.trim().is_empty() {
                break;
            }
        }
        Ok(OpenCodeSseStream { reader })
    }

    /// Wait until the server answers `GET /global/health`.
    pub async fn wait_ready(&self, deadline: Duration) -> Result<()> {
        let start = tokio::time::Instant::now();
        loop {
            match self
                .request("GET", "/global/health", None, Some(Duration::from_secs(2)))
                .await
            {
                Ok((status, _)) if (200..300).contains(&status) => return Ok(()),
                _ => {
                    if start.elapsed() >= deadline {
                        return Err(AgentsError::provider(
                            "opencode",
                            "OpenCode server did not become ready",
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }
}

/// A live SSE stream over an OpenCode server.
pub struct OpenCodeSseStream {
    reader: BufReader<TcpStream>,
}

impl OpenCodeSseStream {
    /// Read the next event block. `Ok(None)` means the stream ended.
    pub async fn next_event(&mut self) -> Result<Option<OpenCodeEvent>> {
        let mut block = String::new();
        loop {
            let mut line = String::new();
            let n = self
                .reader
                .read_line(&mut line)
                .await
                .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
            if n == 0 {
                return Ok(if block.trim().is_empty() {
                    None
                } else {
                    parse_sse_block(&block)
                });
            }
            if line.trim().is_empty() {
                return Ok(parse_sse_block(&block));
            }
            block.push_str(&line);
        }
    }
}

/// Read one HTTP/1.1 response: `(status, headers, body)`.
/// Supports `Content-Length` and `chunked` bodies.
async fn read_http_response(
    stream: &mut TcpStream,
) -> Result<(u16, HashMap<String, String>, Vec<u8>)> {
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader
        .read_line(&mut status_line)
        .await
        .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            AgentsError::provider("opencode", format!("bad HTTP status line: {status_line}"))
        })?;
    let mut headers = HashMap::new();
    loop {
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .await
            .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let mut body = Vec::new();
    if headers
        .get("transfer-encoding")
        .map(|v| v.contains("chunked"))
        .unwrap_or(false)
    {
        loop {
            let mut size_line = String::new();
            reader
                .read_line(&mut size_line)
                .await
                .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
            let size = usize::from_str_radix(size_line.trim(), 16)
                .map_err(|_| AgentsError::provider("opencode", "bad chunked size"))?;
            if size == 0 {
                break;
            }
            let mut chunk = vec![0u8; size];
            reader
                .read_exact(&mut chunk)
                .await
                .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
            body.extend_from_slice(&chunk);
            let mut crlf = [0u8; 2];
            reader
                .read_exact(&mut crlf)
                .await
                .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
        }
    } else if let Some(len) = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
    {
        let mut buf = vec![0u8; len];
        reader
            .read_exact(&mut buf)
            .await
            .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
        body = buf;
    } else {
        // No length: read until close (Connection: close responses).
        reader
            .read_to_end(&mut body)
            .await
            .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
    }
    Ok((status, headers, body))
}

/// Spawn `opencode serve` on a free localhost port and wait for it.
/// Returns the HTTP client for the server. The child is kept alive by
/// the returned handle; dropping it does not kill the server (the TS
/// manager refcounts a shared server instead — that ownership lives
/// with the daemon milestone).
pub async fn spawn_server(
    binary: &PathBuf,
    cwd: &str,
) -> Result<(OpenCodeHttp, tokio::process::Child)> {
    let port = free_port().await?;
    let port_arg = port.to_string();
    let mut child = crate::process::spawn_retrying_etxtbsy(|| {
        let mut cmd = tokio::process::Command::new(binary);
        cmd.args(["serve", "--port", &port_arg, "--hostname", "127.0.0.1"])
            .current_dir(cwd)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        cmd
    })
    .await
    .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    let http = OpenCodeHttp::new("127.0.0.1", port);
    match http.wait_ready(SERVER_STARTUP_TIMEOUT).await {
        Ok(()) => Ok((http, child)),
        Err(e) => {
            let _ = child.kill().await;
            Err(e)
        }
    }
}

async fn free_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
    Ok(listener.local_addr().map(|a| a.port()).unwrap_or(0))
}

/// An OpenCode client bound to one server.
pub struct OpenCodeClient {
    http: OpenCodeHttp,
}

impl OpenCodeClient {
    pub fn new(http: OpenCodeHttp) -> Self {
        OpenCodeClient { http }
    }

    /// Build a client for an already-running server.
    pub fn for_server(host: &str, port: u16) -> Self {
        OpenCodeClient::new(OpenCodeHttp::new(host, port))
    }
}

#[async_trait]
impl AgentClient for OpenCodeClient {
    fn provider(&self) -> &str {
        "opencode"
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        static CAPS: std::sync::OnceLock<AgentCapabilityFlags> = std::sync::OnceLock::new();
        CAPS.get_or_init(|| AgentCapabilityFlags {
            supports_session_persistence: true,
            supports_dynamic_modes: true,
            supports_reasoning_stream: true,
            ..Default::default()
        })
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        let http = self.http.clone();
        let mut http = http;
        http.directory = Some(config.cwd.clone());
        let (_status, value) = http
            .request("POST", "/session", Some(json!({})), Some(DEFAULT_TIMEOUT))
            .await?;
        let session_id = value
            .get("id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AgentsError::provider("opencode", "session create gave no id"))?
            .to_string();
        Ok(Arc::new(OpenCodeSession {
            session_id,
            http,
            cancelled: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(config.model.clone()),
            mode: Mutex::new(
                config
                    .mode_id
                    .clone()
                    .unwrap_or_else(|| "default".to_string()),
            ),
        }))
    }

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        let mut http = self.http.clone();
        http.directory = Some(overrides.cwd.clone());
        let (status, _value) = http
            .request(
                "GET",
                &format!("/session/{}", handle.session_id),
                None,
                Some(DEFAULT_TIMEOUT),
            )
            .await?;
        if !(200..300).contains(&status) {
            return Err(AgentsError::provider(
                "opencode",
                format!(
                    "session {} no longer exists (HTTP {status})",
                    handle.session_id
                ),
            ));
        }
        Ok(Arc::new(OpenCodeSession {
            session_id: handle.session_id.clone(),
            http,
            cancelled: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(overrides.model.clone()),
            mode: Mutex::new(
                overrides
                    .mode_id
                    .clone()
                    .unwrap_or_else(|| "default".to_string()),
            ),
        }))
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        // The TS client lists providers + models + agents from the server;
        // v1 reports the modes and an incomplete model list.
        Ok(ProviderCatalog {
            models: vec![],
            modes: vec![
                AgentMode {
                    id: "default".into(),
                    label: "Build".into(),
                    description: None,
                    icon: None,
                    color_tier: None,
                    is_unattended: Some(false),
                },
                AgentMode {
                    id: "plan".into(),
                    label: "Plan".into(),
                    description: None,
                    icon: None,
                    color_tier: None,
                    is_unattended: Some(false),
                },
            ],
            default_mode_id: Some("default".into()),
            incomplete: Some(true),
        })
    }

    async fn is_available(&self) -> bool {
        // Availability is the server, not the binary: probe health.
        self.http
            .request("GET", "/global/health", None, Some(Duration::from_secs(2)))
            .await
            .map(|(status, _)| (200..300).contains(&status))
            .unwrap_or(false)
    }
}

/// One OpenCode session.
pub struct OpenCodeSession {
    session_id: String,
    http: OpenCodeHttp,
    cancelled: AtomicBool,
    closed: AtomicBool,
    turn_counter: AtomicU64,
    model: Mutex<Option<String>>,
    mode: Mutex<String>,
}

impl OpenCodeSession {
    fn timeline_event(&self, turn_id: &str, kind: agents_core::TimelineKind) -> AgentStreamEvent {
        AgentStreamEvent::Timeline {
            item: agents_core::TimelineItem::new(Some(turn_id.to_string()), kind),
            provider: "opencode".to_string(),
            turn_id: Some(turn_id.to_string()),
            timestamp: None,
            turn_metrics: None,
        }
    }

    /// Map one bus event to core events, accumulating assistant text.
    /// Returns true when the turn is over (`session.idle` for this
    /// session).
    fn map_event(
        &self,
        event: &OpenCodeEvent,
        turn_id: &str,
        events: &mpsc::UnboundedSender<AgentStreamEvent>,
        final_text: &mut String,
    ) -> bool {
        if event.session_id.as_deref() != Some(self.session_id.as_str())
            && !matches!(
                event.event_type.as_str(),
                "server.connected" | "server.heartbeat"
            )
        {
            return false;
        }
        match event.event_type.as_str() {
            "message.part.delta" | "message.part.updated" => {
                let part = event.properties.get("part");
                let part_type = part.and_then(|p| p.get("type")).and_then(|v| v.as_str());
                match part_type {
                    Some("text") => {
                        // Delta events carry the increment; updated events
                        // carry the whole part so far — only deltas stream.
                        if event.event_type == "message.part.delta" {
                            if let Some(text) =
                                part.and_then(|p| p.get("text")).and_then(|v| v.as_str())
                            {
                                final_text.push_str(text);
                                let _ = events.send(self.timeline_event(
                                    turn_id,
                                    agents_core::TimelineKind::AssistantMessage {
                                        message_id: format!("{turn_id}-msg"),
                                        text: text.to_string(),
                                    },
                                ));
                            }
                        }
                    }
                    Some("reasoning") => {
                        if event.event_type == "message.part.delta" {
                            if let Some(text) =
                                part.and_then(|p| p.get("text")).and_then(|v| v.as_str())
                            {
                                let _ = events.send(self.timeline_event(
                                    turn_id,
                                    agents_core::TimelineKind::Reasoning {
                                        text: text.to_string(),
                                    },
                                ));
                            }
                        }
                    }
                    Some("tool") => {
                        // Tool part shape: { type: "tool", tool, state:
                        // { status, input?, output?, title? } }.
                        let state = part.and_then(|p| p.get("state"));
                        let status = state
                            .and_then(|s| s.get("status"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let tool = part
                            .and_then(|p| p.get("tool"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("tool")
                            .to_string();
                        let call_id = part
                            .and_then(|p| p.get("id"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        match status {
                            "running" | "pending" => {
                                let _ = events.send(self.timeline_event(
                                    turn_id,
                                    agents_core::TimelineKind::ToolCall {
                                        call_id,
                                        name: tool,
                                        input: state.and_then(|s| s.get("input")).cloned(),
                                        status: Some("running".to_string()),
                                        error: None,
                                    },
                                ));
                            }
                            "completed" | "error" => {
                                let _ = events.send(self.timeline_event(
                                    turn_id,
                                    agents_core::TimelineKind::ToolResult {
                                        call_id,
                                        output: state.and_then(|s| s.get("output")).cloned(),
                                        status: Some(status.to_string()),
                                    },
                                ));
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                }
                false
            }
            "message.updated" => {
                // The final message carries the complete parts; take the
                // text parts as the authoritative final text when we have
                // no streamed deltas.
                if final_text.is_empty() {
                    if let Some(parts) = event
                        .properties
                        .get("info")
                        .and_then(|i| i.get("parts"))
                        .and_then(|p| p.as_array())
                    {
                        for part in parts {
                            if part.get("type").and_then(|v| v.as_str()) == Some("text") {
                                if let Some(text) = part.get("text").and_then(|v| v.as_str()) {
                                    final_text.push_str(text);
                                }
                            }
                        }
                    }
                }
                false
            }
            "session.idle" => true,
            "session.error" => false,
            _ => false,
        }
    }
}

#[async_trait]
impl AgentSession for OpenCodeSession {
    fn provider(&self) -> &str {
        "opencode"
    }

    fn id(&self) -> Option<&str> {
        None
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
            return Err(AgentsError::provider("opencode", "session is closed"));
        }
        self.cancelled.store(false, Ordering::SeqCst);
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = format!("opencode-turn-{turn_no}");
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: "opencode".to_string(),
            turn_id: Some(turn_id.clone()),
        });
        // Open the SSE stream BEFORE sending the prompt (early events
        // are otherwise lost).
        let mut stream = self.http.event_stream().await?;
        let session_id = self.session_id.clone();
        let http = self.http.clone();
        let mut body = json!({ "parts": [{ "type": "text", "text": prompt }] });
        if let Some(model) = self.model.lock().unwrap().clone() {
            body["model"] = json!({ "modelID": model });
        }
        // The blocking /message call runs in the background while the
        // SSE stream is drained on this task.
        let message_path = format!("/session/{session_id}/message");
        let message_fut = http.request("POST", &message_path, Some(body), None);
        tokio::pin!(message_fut);
        let mut final_text = String::new();
        let mut outcome: Result<()> = Ok(());
        loop {
            if self.cancelled.load(Ordering::SeqCst) {
                let _ = http
                    .request(
                        "POST",
                        &format!("/session/{session_id}/abort"),
                        None,
                        Some(DEFAULT_TIMEOUT),
                    )
                    .await;
                outcome = Err(AgentsError::provider("opencode", "turn interrupted"));
                break;
            }
            tokio::select! {
                next = stream.next_event() => {
                    match next {
                        Ok(Some(event)) => {
                            if event.event_type == "session.error"
                                && event.session_id.as_deref() == Some(session_id.as_str())
                            {
                                outcome = Err(AgentsError::provider(
                                    "opencode",
                                    event.properties.get("error")
                                        .and_then(|e| e.get("message"))
                                        .and_then(|m| m.as_str())
                                        .unwrap_or("session error"),
                                ));
                                break;
                            }
                            if self.map_event(&event, &turn_id, events, &mut final_text) {
                                break;
                            }
                        }
                        Ok(None) => {
                            outcome = Err(AgentsError::provider(
                                "opencode",
                                "event stream ended mid-turn",
                            ));
                            break;
                        }
                        Err(e) => {
                            outcome = Err(e);
                            break;
                        }
                    }
                }
                result = &mut message_fut => {
                    match result {
                        Ok((status, value)) => {
                            if !(200..300).contains(&status) {
                                outcome = Err(AgentsError::provider(
                                    "opencode",
                                    format!("POST /session/:id/message failed with HTTP {status}"),
                                ));
                                break;
                            }
                            // The blocking call returns the final message;
                            // take its text parts when the stream gave none.
                            if final_text.is_empty() {
                                if let Some(parts) = value.get("parts").and_then(|p| p.as_array()) {
                                    for part in parts {
                                        if part.get("type").and_then(|v| v.as_str()) == Some("text") {
                                            if let Some(text) = part.get("text").and_then(|v| v.as_str()) {
                                                final_text.push_str(text);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            outcome = Err(e);
                            break;
                        }
                    }
                    break;
                }
            }
        }
        match outcome {
            Ok(()) => {
                let _ = events.send(AgentStreamEvent::TurnCompleted {
                    provider: "opencode".to_string(),
                    usage: None,
                    turn_id: Some(turn_id),
                    metrics: None,
                });
                Ok(AgentRunResult {
                    session_id: session_id.clone(),
                    final_text,
                    usage: None,
                    timeline: Vec::new(),
                    canceled: false,
                })
            }
            Err(e) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: "opencode".to_string(),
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
        Ok(format!("opencode-turn-{turn_no}"))
    }

    async fn steer_active_turn(&self, prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        // Queue a follow-up via prompt_async; the SSE stream picks it up.
        match self
            .http
            .request(
                "POST",
                &format!("/session/{}/prompt_async", self.session_id),
                Some(json!({ "parts": [{ "type": "text", "text": prompt }] })),
                Some(DEFAULT_TIMEOUT),
            )
            .await
        {
            Ok((status, _)) if (200..300).contains(&status) => Ok(true),
            _ => Ok(false),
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
            provider: "opencode".to_string(),
            session_id: Some(self.session_id.clone()),
            model: self.model.lock().unwrap().clone(),
            thinking_option_id: None,
            mode_id: Some(self.mode.lock().unwrap().clone()),
            extra: None,
        })
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(vec![
            AgentMode {
                id: "default".into(),
                label: "Build".into(),
                description: None,
                icon: None,
                color_tier: None,
                is_unattended: Some(false),
            },
            AgentMode {
                id: "plan".into(),
                label: "Plan".into(),
                description: None,
                icon: None,
                color_tier: None,
                is_unattended: Some(false),
            },
        ])
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some(self.mode.lock().unwrap().clone()))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        *self.mode.lock().unwrap() = mode_id.to_string();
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
        Some(PersistenceHandle {
            provider: "opencode".to_string(),
            session_id: self.session_id.clone(),
            native_handle: None,
            metadata: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[test]
    fn base64_matches_known_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"opencode:secret"), "b3BlbmNvZGU6c2VjcmV0");
    }

    #[test]
    fn sse_blocks_parse() {
        let event = parse_sse_block(
            "event: message.part.delta\ndata: {\"type\":\"message.part.delta\",\"properties\":{\"sessionID\":\"ses_1\",\"part\":{\"type\":\"text\",\"text\":\"Hi\"}}}\n",
        )
        .unwrap();
        assert_eq!(event.event_type, "message.part.delta");
        assert_eq!(event.session_id.as_deref(), Some("ses_1"));
        let event =
            parse_sse_block("data: {\"type\":\"server.connected\",\"properties\":{}}\n").unwrap();
        assert_eq!(event.event_type, "server.connected");
        assert!(parse_sse_block("event: server.heartbeat\n").is_none());
        assert!(parse_sse_block("").is_none());
    }

    /// Spin a mock OpenCode server on localhost and run a full turn
    /// against it: session create → SSE stream → blocking /message →
    /// streamed deltas → session.idle.
    #[tokio::test]
    async fn opencode_run_against_mock_server() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut socket);
                    let mut request_line = String::new();
                    if reader.read_line(&mut request_line).await.is_err() {
                        return;
                    }
                    // Read headers; capture content-length.
                    let mut content_length = 0usize;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        if line.trim().is_empty() {
                            break;
                        }
                        if let Some((name, value)) = line.trim().split_once(':') {
                            if name.trim().eq_ignore_ascii_case("content-length") {
                                content_length = value.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if content_length > 0 {
                        let mut buf = vec![0u8; content_length];
                        let _ = reader.read_exact(&mut buf).await;
                    }
                    let stream = reader.into_inner();
                    if request_line.starts_with("GET /event") {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n\r\n",
                            )
                            .await;
                        let _ = stream
                            .write_all(
                                b"data: {\"type\":\"server.connected\",\"properties\":{}}\n\n",
                            )
                            .await;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        let _ = stream
                            .write_all(b"data: {\"type\":\"message.part.delta\",\"properties\":{\"sessionID\":\"ses_1\",\"part\":{\"type\":\"text\",\"text\":\"Hello \"}}}\n\n")
                            .await;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        let _ = stream
                            .write_all(b"data: {\"type\":\"session.idle\",\"properties\":{\"sessionID\":\"ses_1\"}}\n\n")
                            .await;
                        // Hold the stream open until the client goes away.
                        let mut buf = [0u8; 1];
                        let _ = stream.read(&mut buf).await;
                    } else if request_line.starts_with("POST /session")
                        && request_line.contains("/message")
                    {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        let body =
                            r#"{"info":{"id":"msg_1"},"parts":[{"type":"text","text":"Hello "}]}"#;
                        let _ = stream
                            .write_all(
                                format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    body.len(),
                                    body
                                )
                                .as_bytes(),
                            )
                            .await;
                    } else if request_line.starts_with("POST /session") {
                        let body = r#"{"id":"ses_1","title":"test"}"#;
                        let _ = stream
                            .write_all(
                                format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    body.len(),
                                    body
                                )
                                .as_bytes(),
                            )
                            .await;
                    } else if request_line.starts_with("GET /global/health") {
                        let body = r#"{"healthy":true,"version":"test"}"#;
                        let _ = stream
                            .write_all(
                                format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    body.len(),
                                    body
                                )
                                .as_bytes(),
                            )
                            .await;
                    } else {
                        let _ = stream
                            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                });
            }
        });

        let http = OpenCodeHttp::new("127.0.0.1", port);
        http.wait_ready(Duration::from_secs(5)).await.unwrap();
        let client = OpenCodeClient::new(http);
        assert!(client.is_available().await);
        let config = AgentSessionConfig {
            provider: "opencode".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "Hello ");
        assert_eq!(result.session_id, "ses_1");
        drop(tx);
        let mut saw_text = false;
        let mut saw_completed = false;
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::Timeline { item, .. } => {
                    if let agents_core::TimelineKind::AssistantMessage { text, .. } = item.kind {
                        assert_eq!(text, "Hello ");
                        saw_text = true;
                    }
                }
                AgentStreamEvent::TurnCompleted { .. } => saw_completed = true,
                _ => {}
            }
        }
        assert!(saw_text && saw_completed);
    }
}
