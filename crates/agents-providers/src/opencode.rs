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
//! opencode serve --port 0 --hostname 127.0.0.1   (server; one shared process)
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
//! plain HTTP, no TLS): the workspace has no HTTP client crate.
//! Chunked and Content-Length bodies are both supported.
//!
//! Registered default for `opencode` (dogfood loop 3, 2026-12-13):
//! per-spawn `OPENCODE_SERVER_PASSWORD` (unauthenticated health is
//! 401), prompt in the HTTP body (never argv), model split into
//! providerID/modelID, session memory across turns proven against
//! opencode 1.19.6 with a custom provider endpoint. The one-shot
//! `opencode run` path stays in `cli.rs` unregistered.
//!
//! Endpoint identity: serve is spawned with `--port 0` and the
//! bound address is parsed from the child's own stdout
//! (`opencode server listening on http://127.0.0.1:<port>`;
//! verified on 1.19.6, which tries 4096 first and falls back to
//! an ephemeral port when that is taken). No port is probed
//! free-then-released, so a local squatter cannot win a
//! predetermined port and harvest the `Authorization` header or
//! a prompt: the first health probe to the printed address is
//! unauthenticated and must answer 401 before any credential is
//! sent, and a 200 to that probe refuses startup outright.
//!
//! Modes: `plan` runs the serve `plan` agent, `build` the
//! `build` agent and surfaces every `permission.asked` for a
//! human answer, and `full-access` also runs `build` but
//! auto-replies each permission request `once` (never `always`:
//! a persistent grant would leak into a later `build` turn).
//! Switching to `full-access` mid-turn also answers permissions
//! already pending. `providerOptions.agent` overrides the
//! mode's agent at create/resume, so a live `set_mode` it
//! would undo refuses naming the key (an `agent` equal to
//! the target mode's agent passes) instead of stamping the
//! requested mode or auto-replying pending permissions. An auto-reply that fails on the wire falls
//! back to surfacing the request instead of dropping it.
//!
//! SSE event data and HTTP response bodies charge their
//! estimated JSON parse expansion to the shared parse budget
//! before parsing (the 100 MiB body/block caps alone let a
//! number-dense payload expand many times past its raw size,
//! per serve). The guard travels with the event / response
//! value and releases when the consumer drops it; refusal in
//! the turn loop kills the serve child group (next turn
//! respawns) instead of parsing unadmitted.
//!
//! MCP: serve has no per-session MCP surface — servers come from
//! the global/project `opencode.json` (`mcp` config) shared by
//! every session on the server, so per-session paseo injection
//! (with caller identity) cannot be offered honestly here and
//! `supports_mcp_servers` is false. `opencode acp` does accept
//! `mcpServers` on session/new; that route is the generic ACP
//! client, not this driver.

use crate::cli::ProviderSpec;
use agents_core::parse_budget::{ParseBudget, ParseGuard};
use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentEventSink, AgentPermissionRequest,
    AgentPermissionResponse, AgentRunResult, AgentSession, AgentSessionConfig, AgentStreamEvent,
    AgentUsage, ProviderCatalog,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
#[cfg(test)]
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::time::{timeout, Duration};

/// Budget for the OpenCode HTTP server to become usable after spawn
/// (TS `OPENCODE_SERVER_STARTUP_TIMEOUT_MS`).
pub const SERVER_STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
/// Default timeout for non-turn HTTP calls.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Minimal base64 (standard alphabet, padded) for Basic auth.
/// Delegates to the contract-tested kernel codec.
pub fn base64_encode(data: &[u8]) -> String {
    agents_text::base64_codec::from_byte_array(data)
}

/// Parse-budget refusal message (SSE data / HTTP body).
/// The turn loop matches it to kill the serve child: the
/// reader that refused owns no child handle, the session's
/// shared server handle does.
const PARSE_REFUSAL: &str = "parse expansion exceeded shared budget";

fn is_parse_refusal(error: &AgentsError) -> bool {
    error.to_string().contains(PARSE_REFUSAL)
}

/// One OpenCode bus event, as delivered over SSE. `guard`
/// is the event data's parse-expansion charge, held while
/// the event queues in the turn channel and while the
/// consumer maps `properties`; `None` only for synthetic
/// events constructed in tests.
#[derive(Debug)]
pub struct OpenCodeEvent {
    /// Bus event type, e.g. `message.part.delta`, `session.idle`.
    pub event_type: String,
    /// `properties.sessionID` when present.
    pub session_id: Option<String>,
    /// The `properties` object (the bus payload).
    pub properties: Value,
    /// `directory` when present.
    pub directory: Option<String>,
    pub guard: Option<ParseGuard>,
}

impl OpenCodeEvent {
    pub fn from_value(value: Value) -> Option<Self> {
        let event_type = value.get("type")?.as_str()?.to_string();
        let mut obj = match value {
            Value::Object(obj) => obj,
            _ => return None,
        };
        // Move `properties`/`directory` out by value instead
        // of cloning the payload tree.
        let properties = obj.remove("properties").unwrap_or(Value::Null);
        Some(OpenCodeEvent {
            session_id: properties
                .get("sessionID")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            directory: obj
                .remove("directory")
                .and_then(|v| v.as_str().map(str::to_string)),
            event_type,
            properties,
            guard: None,
        })
    }
}

/// Parse one SSE event block (lines up to the blank line) into an
/// [`OpenCodeEvent`]. Handles `data:` lines (joined with `\n`) and an
/// `event:` line as the type fallback. The joined data charges
/// its parse expansion to `parse_budget` before parsing; the
/// guard travels with the event. Refusal is an error (the
/// caller kills the serve child), unparseable/heartbeat
/// blocks are `Ok(None)`.
pub fn parse_sse_block(
    block: &str,
    parse_budget: &Arc<ParseBudget>,
) -> Result<Option<OpenCodeEvent>> {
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
        return Ok(None);
    }
    let guard = parse_budget
        .try_acquire_json(data.as_bytes())
        .ok_or_else(|| provider_err(PARSE_REFUSAL))?;
    let Ok(value) = serde_json::from_str::<Value>(&data) else {
        return Ok(None);
    };
    let Some(mut event) = OpenCodeEvent::from_value(value) else {
        return Ok(None);
    };
    if let Some(name) = event_name {
        if event.event_type.is_empty() {
            event.event_type = name;
        }
    }
    event.guard = Some(guard);
    Ok(Some(event))
}

/// Caps for the hand-rolled HTTP client: header block 64 KiB
/// (settled auxiliary cap), body / SSE block the settled 100 MiB
/// message limit. Declared lengths are checked before allocating.
const MAX_HTTP_HEADER_BYTES: usize = 64 * 1024;
const MAX_HTTP_BODY_BYTES: usize = agents_core::line_reader::MAX_STDIO_LINE_BYTES;

/// Chunk-size line: hex, optional `;extension` (RFC 9112).
fn parse_chunk_size(line: &str) -> Option<usize> {
    let hex = line.trim().split(';').next()?.trim();
    if hex.is_empty() {
        return None;
    }
    usize::from_str_radix(hex, 16).ok()
}

/// Transfer-Encoding carries the exact `chunked` token
/// (not a substring like `xchunked`).
fn is_chunked_te(value: &str) -> bool {
    value
        .split(',')
        .any(|token| token.trim().eq_ignore_ascii_case("chunked"))
}

fn provider_err(message: impl Into<String>) -> AgentsError {
    AgentsError::provider("opencode", message.into())
}

/// Bounded excerpt of a non-2xx response body for error
/// messages. Serve wraps upstream failures in an HTTP 500
/// whose body carries the real cause (dogfood loop 35: an
/// upstream 410 deprecated-endpoint answer inside the body
/// surfaced only as "HTTP 500"). Extract `error` / `message`
/// (and sibling code/status/name) fields wherever they nest
/// (`error.data.message`, `info.error`, ...); with none
/// present, fall back to the compact JSON / plain text.
/// Truncated to ~500 chars, control characters flattened so a
/// hostile body cannot inject terminal escapes into logs.
/// Only the body the server already sent is quoted — request
/// headers/credentials never enter the excerpt.
fn http_error_excerpt(value: &Value) -> Option<String> {
    fn truncate(text: &str) -> String {
        // An upstream echoing the request auth header must not
        // leak it into the error/timeline: redact before
        // truncating (a cut could split a token past the
        // redactor's shape checks).
        // Bound work before redact/flatten: only ~500 chars
        // survive, 64Ki chars of prefix is ample margin for
        // redaction shape checks and leading whitespace.
        let prefix: String = text.chars().take(64 * 1024).collect();
        let text = &agents_core::redact::redact_free_text(&prefix);
        let flat: String = text
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        let flat = flat.trim();
        if flat.chars().count() <= 500 {
            flat.to_string()
        } else {
            let head: String = flat.chars().take(497).collect();
            format!("{head}...")
        }
    }
    fn collect(
        value: &Value,
        out: &mut Vec<String>,
        seen: &mut std::collections::HashSet<String>,
        budget: &mut usize,
        depth: usize,
    ) {
        // Budget-aware: stop once enough for the 500-char
        // excerpt; a hostile 100MiB body must not clone/dedup
        // every message quadratically.
        if depth > 6 || *budget == 0 {
            return;
        }
        match value {
            Value::Object(map) => {
                for key in [
                    "message",
                    "error",
                    "name",
                    "code",
                    "status",
                    "statusCode",
                    "detail",
                    "details",
                    "title",
                ] {
                    match map.get(key) {
                        Some(Value::String(text)) if !text.trim().is_empty() => {
                            let bounded: String = text.chars().take(4096).collect();
                            if seen.insert(bounded.clone()) {
                                *budget = budget.saturating_sub(bounded.chars().count());
                                out.push(bounded);
                            }
                        }
                        Some(Value::Number(number)) => {
                            let text = format!("{key} {number}");
                            if seen.insert(text.clone()) {
                                *budget = budget.saturating_sub(text.len());
                                out.push(text);
                            }
                        }
                        Some(nested @ (Value::Object(_) | Value::Array(_))) => {
                            collect(nested, out, seen, budget, depth + 1);
                        }
                        _ => {}
                    }
                }
                // Containers the error detail nests under.
                for key in ["data", "info", "cause"] {
                    if let Some(nested) = map.get(key) {
                        collect(nested, out, seen, budget, depth + 1);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    if *budget == 0 {
                        break;
                    }
                    collect(item, out, seen, budget, depth + 1);
                }
            }
            _ => {}
        }
    }
    match value {
        Value::Null => None,
        Value::String(text) => {
            let excerpt = truncate(text);
            (!excerpt.is_empty()).then_some(excerpt)
        }
        other => {
            let mut parts = Vec::new();
            let mut seen = std::collections::HashSet::new();
            let mut budget = 600usize;
            collect(other, &mut parts, &mut seen, &mut budget, 0);
            let excerpt = if parts.is_empty() {
                // Capped serialize instead of whole-Value to_string.
                struct CapWriter(Vec<u8>);
                impl std::io::Write for CapWriter {
                    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                        let room = 4096usize.saturating_sub(self.0.len());
                        self.0.extend_from_slice(&buf[..buf.len().min(room)]);
                        Ok(buf.len())
                    }
                    fn flush(&mut self) -> std::io::Result<()> {
                        Ok(())
                    }
                }
                let mut writer = CapWriter(Vec::new());
                let _ = serde_json::to_writer(&mut writer, other);
                truncate(&String::from_utf8_lossy(&writer.0))
            } else {
                truncate(&parts.join("; "))
            };
            // An empty object/array body carries no cause.
            (!excerpt.is_empty() && excerpt != "{}" && excerpt != "[]").then_some(excerpt)
        }
    }
}

/// `"<action> failed with HTTP <status>"` plus the bounded
/// body excerpt when the server sent one.
fn http_status_error(action: &str, status: u16, value: &Value) -> String {
    match http_error_excerpt(value) {
        Some(excerpt) => format!("{action} failed with HTTP {status}: {excerpt}"),
        None => format!("{action} failed with HTTP {status}"),
    }
}

/// Reject anything that could split the request line or inject a
/// header. `directory` comes from a workspace cwd, which may
/// legally contain CR/LF on Unix — that cwd cannot be represented
/// in a header, so it is an explicit error, never injection.
fn validate_http_parts(
    method: &str,
    path: &str,
    host: &str,
    directory: Option<&str>,
) -> Result<()> {
    if !matches!(method, "GET" | "POST") {
        return Err(provider_err(format!("unsupported HTTP method '{method}'")));
    }
    if !path.starts_with('/') || path.chars().any(|c| c.is_control() || c == ' ') {
        return Err(provider_err("invalid HTTP path"));
    }
    if host.is_empty()
        || host
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '@' | '/' | '?' | '#'))
    {
        return Err(provider_err("invalid HTTP host"));
    }
    if let Some(dir) = directory {
        if dir.chars().any(|c| c.is_control()) {
            return Err(provider_err(
                "workspace directory contains control characters and cannot be sent as a header",
            ));
        }
    }
    Ok(())
}

fn host_header(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Session ids come from the server / persisted records; encode
/// them as one path segment so `/`, `?`, CR/LF cannot smuggle a
/// different endpoint.
fn session_path(session_id: &str, suffix: &str) -> String {
    format!(
        "/session/{}{}",
        agents_js::js_text::encode_uri_component(session_id),
        suffix
    )
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    cap: usize,
) -> Result<Option<String>> {
    match agents_core::line_reader::read_line_bounded(reader, cap)
        .await
        .map_err(|e| provider_err(e.to_string()))?
    {
        agents_core::line_reader::BoundedLine::Line(line) => Ok(Some(line)),
        agents_core::line_reader::BoundedLine::TooLong => {
            Err(provider_err("HTTP line exceeds size cap"))
        }
        agents_core::line_reader::BoundedLine::Eof => Ok(None),
    }
}

/// Minimal HTTP client for a localhost OpenCode server.
#[derive(Clone)]
pub struct OpenCodeHttp {
    /// Owning provider id (custom providers extending opencode
    /// keep their own name in errors, not bare `opencode`).
    pub provider: String,
    pub host: String,
    pub port: u16,
    /// `opencode:<password>` Basic auth, when the server has a password.
    pub password: Option<String>,
    /// Project directory for the `x-opencode-directory` header.
    pub directory: Option<String>,
    /// Parse-expansion account for response bodies and SSE
    /// event data (shared in production; tests inject small).
    parse_budget: Arc<ParseBudget>,
}

impl std::fmt::Debug for OpenCodeHttp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenCodeHttp")
            .field("provider", &self.provider)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("password", &self.password.as_ref().map(|_| "[redacted]"))
            .field("directory", &self.directory)
            .finish()
    }
}

impl OpenCodeHttp {
    pub fn new(host: &str, port: u16) -> Self {
        OpenCodeHttp {
            provider: "opencode".to_string(),
            host: host.to_string(),
            port,
            password: None,
            directory: None,
            parse_budget: agents_core::parse_budget::shared_parse_budget(),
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
            .map_err(|e| AgentsError::provider(self.provider.clone(), e.to_string()))
    }

    /// One request/response round trip. Returns
    /// `(status, body, guard)`: the guard is the body's
    /// parse-expansion charge and travels with the value —
    /// hold it (a named binding, not `_`) for as long as the
    /// parsed tree is retained. `None` only for an empty
    /// body, which parsed nothing.
    pub async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        wait_timeout: Option<Duration>,
    ) -> Result<(u16, Value, Option<ParseGuard>)> {
        validate_http_parts(method, path, &self.host, self.directory.as_deref())?;
        let work = async {
            let mut stream = self.connect().await?;
            let body_bytes = body
                .as_ref()
                .map(|b| serde_json::to_vec(b).map_err(AgentsError::Serde))
                .transpose()?
                .unwrap_or_default();
            let mut head = format!(
                "{method} {path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nConnection: close\r\n",
                host_header(&self.host, self.port)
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
            // Charge parse expansion before parsing; refusal
            // is an error the turn loop turns into a serve
            // kill. A non-JSON body is preserved as text, not
            // dropped to Null: on a non-2xx it is often the
            // only place the real upstream cause is stated.
            let (value, guard) = if body.is_empty() {
                (Value::Null, None)
            } else {
                let guard = self
                    .parse_budget
                    .try_acquire_json(&body)
                    .ok_or_else(|| provider_err(PARSE_REFUSAL))?;
                let value = serde_json::from_slice(&body)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&body).into_owned()));
                (value, Some(guard))
            };
            Ok((status, value, guard))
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
        validate_http_parts("GET", "/event", &self.host, self.directory.as_deref())?;
        let mut stream = self.connect().await?;
        let mut head = format!(
            "GET /event HTTP/1.1\r\nHost: {}\r\nAccept: text/event-stream\r\n",
            host_header(&self.host, self.port)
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
        let status_line = read_bounded_line(&mut reader, MAX_HTTP_HEADER_BYTES)
            .await?
            .unwrap_or_default();
        if !status_line.contains(" 200") {
            return Err(AgentsError::provider(
                "opencode",
                format!("event stream rejected: {}", status_line.trim()),
            ));
        }
        // Headers (bounded total). Real opencode serve answers
        // SSE with Transfer-Encoding: chunked — the stream must
        // dechunk or chunk-size lines corrupt every event block
        // (dogfood loop 3: "event stream ended mid-turn").
        let mut header_bytes = status_line.len();
        let mut chunked = false;
        loop {
            let line = read_bounded_line(&mut reader, MAX_HTTP_HEADER_BYTES)
                .await?
                .unwrap_or_default();
            header_bytes += line.len();
            if header_bytes > MAX_HTTP_HEADER_BYTES {
                return Err(provider_err("HTTP headers exceed size cap"));
            }
            if line.trim().is_empty() {
                break;
            }
            if let Some((name, value)) = line.trim().split_once(':') {
                if name.trim().eq_ignore_ascii_case("transfer-encoding") && is_chunked_te(value) {
                    chunked = true;
                }
            }
        }
        Ok(OpenCodeSseStream {
            reader,
            chunked,
            chunk_remaining: 0,
            pending: Vec::new(),
            pending_start: 0,
            pending_scan: 0,
            parse_budget: self.parse_budget.clone(),
        })
    }

    /// Wait until the server answers `GET /global/health`.
    pub async fn wait_ready(&self, deadline: Duration) -> Result<()> {
        let start = tokio::time::Instant::now();
        loop {
            match self
                .request("GET", "/global/health", None, Some(Duration::from_secs(2)))
                .await
            {
                Ok((status, _, _)) if (200..300).contains(&status) => return Ok(()),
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

/// A live SSE stream over an OpenCode server, dechunking
/// `Transfer-Encoding: chunked` bodies line by line.
pub struct OpenCodeSseStream {
    reader: BufReader<TcpStream>,
    chunked: bool,
    chunk_remaining: usize,
    pending: Vec<u8>,
    /// First unconsumed byte in `pending`. Consumed lines
    /// advance this instead of draining the front (a drain
    /// memmoves the whole remainder per line: quadratic on a
    /// chunk holding many lines); compaction runs only once
    /// the consumed prefix is at least half the buffer, so
    /// each byte moves O(1) times.
    pending_start: usize,
    /// First byte in `pending` not yet scanned for `\n`.
    /// Without it every 8 KiB read rescanned the buffered
    /// partial line from byte 0: quadratic on the long
    /// cumulative-part lines serve emits.
    pending_scan: usize,
    parse_budget: Arc<ParseBudget>,
}

impl OpenCodeSseStream {
    /// Next dechunked line (without newline), `None` at stream end.
    async fn next_line(&mut self) -> Result<Option<String>> {
        if !self.chunked {
            return read_bounded_line(&mut self.reader, MAX_HTTP_BODY_BYTES).await;
        }
        loop {
            if let Some(rel) = self.pending[self.pending_scan..]
                .iter()
                .position(|b| *b == b'\n')
            {
                let pos = self.pending_scan + rel;
                let line = String::from_utf8_lossy(&self.pending[self.pending_start..pos])
                    .trim_end()
                    .to_string();
                self.pending_start = pos + 1;
                self.pending_scan = self.pending_start;
                if self.pending_start == self.pending.len() {
                    self.pending.clear();
                    self.pending_start = 0;
                    self.pending_scan = 0;
                    if self.pending.capacity() > 1024 * 1024 {
                        self.pending.shrink_to_fit();
                    }
                } else if self.pending_start >= 8192 && self.pending_start * 2 >= self.pending.len()
                {
                    self.pending.drain(..self.pending_start);
                    self.pending_scan -= self.pending_start;
                    self.pending_start = 0;
                }
                return Ok(Some(line));
            }
            self.pending_scan = self.pending.len();
            if self.pending.len() - self.pending_start > MAX_HTTP_BODY_BYTES {
                return Err(provider_err("SSE line exceeds size cap"));
            }
            if self.chunk_remaining == 0 {
                let size_line = read_bounded_line(&mut self.reader, MAX_HTTP_HEADER_BYTES)
                    .await?
                    .unwrap_or_default();
                let size = parse_chunk_size(&size_line)
                    .ok_or_else(|| provider_err("bad chunked size in event stream"))?;
                if size == 0 {
                    let rest = &self.pending[self.pending_start..];
                    return Ok(if rest.is_empty() {
                        None
                    } else {
                        Some(String::from_utf8_lossy(rest).to_string())
                    });
                }
                if size > MAX_HTTP_BODY_BYTES {
                    return Err(provider_err("SSE chunk exceeds size cap"));
                }
                self.chunk_remaining = size;
            }
            let want = self.chunk_remaining.min(8192);
            let mut buf = vec![0u8; want];
            let read = self
                .reader
                .read(&mut buf)
                .await
                .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
            if read == 0 {
                return Ok(None);
            }
            buf.truncate(read);
            self.chunk_remaining -= read;
            self.pending.extend_from_slice(&buf);
            if self.chunk_remaining == 0 {
                // Consume the CRLF after the chunk.
                let mut crlf = [0u8; 2];
                let _ = self.reader.read_exact(&mut crlf).await;
            }
        }
    }

    /// Read the next event block. `Ok(None)` means the stream ended.
    /// Unparseable blocks (heartbeats, comments) are skipped, not
    /// reported as stream end.
    pub async fn next_event(&mut self) -> Result<Option<OpenCodeEvent>> {
        loop {
            let mut block = String::new();
            loop {
                let line = match self.next_line().await? {
                    Some(line) => line,
                    None => {
                        return if block.trim().is_empty() {
                            Ok(None)
                        } else {
                            parse_sse_block(&block, &self.parse_budget)
                        };
                    }
                };
                if line.trim().is_empty() {
                    break;
                }
                if block.len() + line.len() + 1 > MAX_HTTP_BODY_BYTES {
                    return Err(provider_err("SSE event exceeds size cap"));
                }
                block.push_str(&line);
                block.push('\n');
            }
            if let Some(event) = parse_sse_block(&block, &self.parse_budget)? {
                return Ok(Some(event));
            }
            // Heartbeat/comment block: keep reading.
        }
    }
}

/// Read one HTTP/1.1 response: `(status, headers, body)`.
/// Supports `Content-Length` and `chunked` bodies. Header block,
/// declared lengths, and accumulated body are all capped before
/// allocating (a server declaring gigabytes cannot OOM the daemon).
async fn read_http_response(
    stream: &mut TcpStream,
) -> Result<(u16, HashMap<String, String>, Vec<u8>)> {
    let mut reader = BufReader::new(stream);
    let status_line = read_bounded_line(&mut reader, MAX_HTTP_HEADER_BYTES)
        .await?
        .unwrap_or_default();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            AgentsError::provider("opencode", format!("bad HTTP status line: {status_line}"))
        })?;
    let mut headers = HashMap::new();
    let mut header_bytes = status_line.len();
    loop {
        let line = read_bounded_line(&mut reader, MAX_HTTP_HEADER_BYTES)
            .await?
            .unwrap_or_default();
        header_bytes += line.len();
        if header_bytes > MAX_HTTP_HEADER_BYTES {
            return Err(provider_err("HTTP headers exceed size cap"));
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_string();
            // Conflicting duplicate Content-Length is a
            // smuggling shape; identical repeats are tolerated.
            if name == "content-length" {
                if let Some(prev) = headers.get(&name) {
                    if *prev != value {
                        return Err(provider_err("conflicting content-length headers"));
                    }
                }
            }
            headers.insert(name, value);
        }
    }
    if headers.contains_key("content-length")
        && headers
            .get("transfer-encoding")
            .map(|v| is_chunked_te(v))
            .unwrap_or(false)
    {
        return Err(provider_err(
            "both content-length and chunked transfer-encoding",
        ));
    }
    let mut body = Vec::new();
    if headers
        .get("transfer-encoding")
        .map(|v| is_chunked_te(v))
        .unwrap_or(false)
    {
        loop {
            let size_line = read_bounded_line(&mut reader, MAX_HTTP_HEADER_BYTES)
                .await?
                .unwrap_or_default();
            let size = parse_chunk_size(&size_line)
                .ok_or_else(|| AgentsError::provider("opencode", "bad chunked size"))?;
            if size == 0 {
                break;
            }
            if body.len().saturating_add(size) > MAX_HTTP_BODY_BYTES {
                return Err(provider_err("HTTP body exceeds size cap"));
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
    } else if let Some(raw_len) = headers.get("content-length") {
        let len: usize = raw_len
            .parse()
            .map_err(|_| provider_err("bad content-length"))?;
        if len > MAX_HTTP_BODY_BYTES {
            return Err(provider_err("HTTP body exceeds size cap"));
        }
        let mut buf = vec![0u8; len];
        reader
            .read_exact(&mut buf)
            .await
            .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
        body = buf;
    } else {
        // No length: read until close (Connection: close responses),
        // capped at cap+1 so overflow is detected, not buffered.
        let mut limited =
            tokio::io::AsyncReadExt::take(&mut reader, (MAX_HTTP_BODY_BYTES + 1) as u64);
        limited
            .read_to_end(&mut body)
            .await
            .map_err(|e| AgentsError::provider("opencode", e.to_string()))?;
        if body.len() > MAX_HTTP_BODY_BYTES {
            return Err(provider_err("HTTP body exceeds size cap"));
        }
    }
    Ok((status, headers, body))
}

/// Spawn `opencode serve --port 0`, parse its announced
/// loopback address from stdout, and verify it before use.
/// Returns the HTTP client for the server. The child is kept alive by
/// the returned handle; dropping it kills the server process group
/// (the TS manager refcounts a shared server instead — that
/// ownership lives with the daemon milestone).
/// Per-spawn server password: two UUIDv4 values as 64 hex
/// chars (244 bits of OS randomness). Never logged; only the
/// child env and this process's HTTP client hold it.
///
/// There is deliberately no fallback entropy: the old code
/// read `/dev/urandom` and, when that failed, derived the
/// password from pid + wall-clock time — a seed a local
/// attacker can brute-force against the loopback server this
/// password exists to protect (and `/dev/urandom` does not
/// exist at all on some platforms). `Uuid::new_v4` draws
/// from the OS RNG on every platform and fails closed
/// (panics) rather than minting a predictable password when
/// the OS RNG is unavailable, so a spawn that cannot get
/// real randomness never starts an authenticated-by-guess
/// server.
fn generate_server_password() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

/// Caps for `{env:NAME}` diagnosis (loop 81). A project config
/// is repo-controlled and each source is read up to 1 MiB, so
/// without caps one config could force unbounded name
/// allocation, quadratic dedup, retained missing names, and
/// one stderr warning per name at every spawn. The warning is
/// best-effort diagnosis only — serve loads the config either
/// way — so past the caps names are simply not diagnosed.
/// Name bytes are checked before the character scan, so a
/// near-1 MiB "name" costs a length check, not a scan or a
/// clone; real env var names are far below 256 bytes.
const MAX_ENV_TEMPLATES: usize = 64;
const MAX_ENV_TEMPLATE_NAME_BYTES: usize = 256;
const MAX_MISSING_ENV_TEMPLATES: usize = 64;
const MAX_MISSING_ENV_WARNINGS: usize = 8;

/// `{env:NAME}` templates in an OpenCode config text, in order,
/// deduplicated, borrowed from the text (no clone per name;
/// only names retained as missing are cloned, by the caller).
/// At most [`MAX_ENV_TEMPLATES`] distinct names of at most
/// [`MAX_ENV_TEMPLATE_NAME_BYTES`] bytes are returned.
/// OpenCode substitutes these from the serve
/// child's environment at config load; a name the child does not
/// receive substitutes empty, which surfaces upstream only as
/// `Unauthorized: API key required` with no hint which variable
/// was missing (loop29 audit B: a project `opencode.json` found
/// by walking up from the workspace overrode the operator
/// config's `apiKey` template to a variable the secret-env strip
/// had removed from the child).
fn env_templates(text: &str) -> Vec<&str> {
    let mut out: Vec<&str> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    let mut rest = text;
    while out.len() < MAX_ENV_TEMPLATES {
        let Some(start) = rest.find("{env:") else {
            break;
        };
        rest = &rest[start + 5..];
        let Some(end) = rest.find('}') else { break };
        let name = &rest[..end];
        if !name.is_empty()
            && name.len() <= MAX_ENV_TEMPLATE_NAME_BYTES
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            && seen.insert(name)
        {
            out.push(name);
        }
        rest = &rest[end + 1..];
    }
    out
}

/// Will the serve child actually receive `name`? Explicit
/// provider env wins; otherwise inheritance survives only when
/// the secret-env strip keeps it (provider API keys by exact
/// name). `OPENCODE_SERVER_PASSWORD` is set per-spawn by us.
fn child_receives_env(name: &str, extra_env: &HashMap<String, String>) -> bool {
    child_receives_env_with(
        name,
        extra_env,
        std::env::var_os(name).is_some_and(|v| !v.is_empty()),
    )
}

/// [`child_receives_env`] with the inherited-presence fact
/// injected, so tests never mutate process-global env.
fn child_receives_env_with(
    name: &str,
    extra_env: &HashMap<String, String>,
    inherited_present: bool,
) -> bool {
    if name == "OPENCODE_SERVER_PASSWORD" {
        return true;
    }
    if extra_env.get(name).is_some_and(|v| !v.is_empty()) {
        return true;
    }
    inherited_present
        && (!agents_core::is_secret_env_key(name)
            || agents_core::PROVIDER_API_KEY_ENV_KEYS.contains(&name))
}

/// One missing-`{env:NAME}` warning. The fix differs by why
/// the child will not receive the variable, and the wording
/// must not tell an operator who already declared it to
/// declare it:
/// - declared in `envPassThrough` but no usable value arrived
///   (unset/empty in the daemon environment, or refused as a
///   daemon secret): set a value, declaration is already done;
/// - never declared and present in the daemon environment:
///   stripped as a secret until declared;
/// - never declared and unset: declare it *and* set it;
/// - an explicit empty provider `env` entry wins over
///   pass-through and substitutes empty.
fn missing_env_template_warning(
    source: &str,
    name: &str,
    declared: bool,
    daemon_present: bool,
    explicit_empty: bool,
) -> String {
    let head = format!(
        "opencode serve: config {source} references {{env:{name}}}, but the serve \
         child will not receive {name}"
    );
    let tail = "the substitution will be empty and the provider will likely answer \
                Unauthorized.";
    if explicit_empty {
        format!(
            "{head} (the provider env sets it to an empty value, which wins over \
             envPassThrough); {tail} Give it a non-empty value in the provider env, \
             or remove that entry so a declared pass-through can deliver it."
        )
    } else if declared {
        format!(
            "{head} (it is declared in the provider's envPassThrough, but no usable \
             value arrived: unset or empty in the daemon environment, or refused as \
             a daemon secret); {tail} Set {name} in the daemon environment or in the \
             provider env — declaring it again will not help."
        )
    } else if daemon_present {
        format!(
            "{head} (it is set in the daemon environment but not declared in the \
             provider's envPassThrough, so it is stripped as a secret); {tail} \
             Declare it in the provider's envPassThrough or set it in the provider \
             env to pass it deliberately."
        )
    } else {
        format!(
            "{head} (it is not declared in the provider's envPassThrough and is \
             unset in the daemon environment); {tail} Declare it in the provider's \
             envPassThrough and set it in the daemon environment, or set it in the \
             provider env."
        )
    }
}

/// `{env:NAME}` templates in the configs serve will load —
/// operator `OPENCODE_CONFIG` / `OPENCODE_CONFIG_CONTENT`,
/// the global config under the child's HOME, and project
/// `opencode.json` files walking up from the workspace —
/// whose variable the child will not receive, as
/// `(source, name)` deduplicated by name and capped at
/// [`MAX_MISSING_ENV_TEMPLATES`] retained entries (scanning
/// stops at the cap). Computed at spawn
/// (when the child's env is decided) and retained for the
/// no-progress error hint, so a later daemon-env change
/// cannot rewrite what the running child actually got.
fn missing_env_templates(cwd: &str, extra_env: &HashMap<String, String>) -> Vec<(String, String)> {
    let mut sources: Vec<(String, String)> = Vec::new();
    if let Some(content) = extra_env.get("OPENCODE_CONFIG_CONTENT") {
        sources.push(("OPENCODE_CONFIG_CONTENT".to_string(), content.clone()));
    }
    if let Some(path) = extra_env.get("OPENCODE_CONFIG") {
        if let Ok(text) =
            agents_core::read_to_string_capped(std::path::Path::new(path), 1024 * 1024)
        {
            sources.push((path.clone(), text));
        }
    }
    let home = extra_env
        .get("HOME")
        .map(std::path::PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(std::path::PathBuf::from));
    if let Some(home) = home {
        for name in ["opencode.json", "opencode.jsonc", "config.json"] {
            let path = home.join(".config/opencode").join(name);
            if let Ok(text) = agents_core::read_to_string_capped(&path, 1024 * 1024) {
                sources.push((path.display().to_string(), text));
            }
        }
    }
    let mut dir = Some(std::path::Path::new(cwd));
    while let Some(current) = dir {
        for name in ["opencode.json", "opencode.jsonc"] {
            let path = current.join(name);
            if let Ok(text) = agents_core::read_to_string_capped(&path, 1024 * 1024) {
                sources.push((path.display().to_string(), text));
            }
        }
        dir = current.parent();
    }
    // Borrowed dedup across sources: names borrow from the
    // source texts, so only the capped retained entries are
    // cloned into owned strings at the end. A name is marked
    // seen whether or not the child receives it — receipt
    // cannot differ between sources within one spawn — so a
    // received name is also checked only once.
    let mut seen: HashSet<&str> = HashSet::new();
    let mut missing: Vec<(&str, &str)> = Vec::new();
    'sources: for (source, text) in &sources {
        for name in env_templates(text) {
            if missing.len() >= MAX_MISSING_ENV_TEMPLATES {
                break 'sources;
            }
            if !seen.insert(name) || child_receives_env(name, extra_env) {
                continue;
            }
            missing.push((source.as_str(), name));
        }
    }
    missing
        .into_iter()
        .map(|(source, name)| (source.to_string(), name.to_string()))
        .collect()
}

/// Warn (never auto-pass: a repo-controlled project config
/// must not be able to pull arbitrary daemon secrets into
/// the child by naming them in a template) about missing
/// `{env:NAME}` templates. `declared` is the provider's
/// `envPassThrough` names, so the warning can tell
/// declared-but-unset apart from never-declared; it names
/// the variable and the file so the upstream `Unauthorized`
/// is diagnosable.
fn warn_missing_env_templates(
    missing: &[(String, String)],
    extra_env: &HashMap<String, String>,
    declared: &[String],
) {
    for warning in missing_env_template_warnings(missing, extra_env, declared, &|name| {
        std::env::var_os(name).is_some_and(|v| !v.is_empty())
    }) {
        eprintln!("{warning}");
    }
}

/// The warning lines for [`warn_missing_env_templates`], with
/// the daemon-environment lookup injected so tests never read
/// (or mutate) process-global env. At most
/// [`MAX_MISSING_ENV_WARNINGS`] variables are named; the rest
/// collapse into one summary line that counts them without
/// echoing their names, so a config naming many variables
/// cannot flood stderr at every spawn.
fn missing_env_template_warnings(
    missing: &[(String, String)],
    extra_env: &HashMap<String, String>,
    declared: &[String],
    daemon_present: &dyn Fn(&str) -> bool,
) -> Vec<String> {
    let declared: HashSet<&str> = declared.iter().map(String::as_str).collect();
    let mut warnings: Vec<String> = missing
        .iter()
        .take(MAX_MISSING_ENV_WARNINGS)
        .map(|(source, name)| {
            missing_env_template_warning(
                source,
                name,
                declared.contains(name.as_str()),
                daemon_present(name),
                extra_env.get(name).is_some_and(|v| v.is_empty()),
            )
        })
        .collect();
    if missing.len() > MAX_MISSING_ENV_WARNINGS {
        warnings.push(format!(
            concat!(
                "opencode serve: {} more missing {{env:...}} template variables ",
                "not shown ({} recorded, first {} shown); each substitutes empty ",
                "and can cause Unauthorized — declare/set them via ",
                "envPassThrough or the provider env as above."
            ),
            missing.len() - MAX_MISSING_ENV_WARNINGS,
            missing.len(),
            MAX_MISSING_ENV_WARNINGS,
        ));
    }
    warnings
}

/// Env var names the serve child is known to be missing a
/// usable value for: missing `{env:NAME}` template variables,
/// plus known provider API-key names the provider env sets
/// explicitly empty (which substitutes empty exactly like an
/// unset template variable). Names only, never values.
/// Retained names are capped like the missing list itself
/// ([`MAX_MISSING_ENV_TEMPLATES`] entries of at most
/// [`MAX_ENV_TEMPLATE_NAME_BYTES`] bytes, deduplicated with a
/// borrowed set), since this list is retained per server and
/// echoed into error details.
fn missing_env_names(
    missing_templates: &[(String, String)],
    extra_env: &HashMap<String, String>,
) -> Vec<String> {
    let mut seen: HashSet<&str> = HashSet::new();
    let mut names: Vec<String> = Vec::new();
    for (_, name) in missing_templates {
        if names.len() >= MAX_MISSING_ENV_TEMPLATES {
            return names;
        }
        if name.len() <= MAX_ENV_TEMPLATE_NAME_BYTES && seen.insert(name.as_str()) {
            names.push(name.clone());
        }
    }
    for (name, value) in extra_env {
        if names.len() >= MAX_MISSING_ENV_TEMPLATES {
            break;
        }
        if value.is_empty()
            && name.len() <= MAX_ENV_TEMPLATE_NAME_BYTES
            && (agents_core::PROVIDER_API_KEY_ENV_KEYS.contains(&name.as_str())
                || name.ends_with("_API_KEY"))
            && seen.insert(name.as_str())
        {
            names.push(name.clone());
        }
    }
    names
}

/// Detail suffix for the no-progress abort error. Upstream
/// can report the retry error as a bare `<none>` (no 401
/// detail at all), leaving the abort undiagnosable; when the
/// child is known to be missing an env var (see
/// [`missing_env_names`]), name it and the likely
/// `Unauthorized` instead of only echoing `<none>`. With no
/// known missing var the reported detail is kept as-is.
fn no_progress_detail(stall_detail: Option<&str>, missing: &[String]) -> String {
    let mut detail = stall_detail
        .map(|detail| format!("; last reported error: {detail}"))
        .unwrap_or_default();
    if !missing.is_empty() {
        let names: Vec<String> = missing
            .iter()
            .take(8)
            .map(|name| format!("{{env:{name}}}"))
            .collect();
        detail.push_str(&format!(
            "; likely Unauthorized (401): the serve child did not receive {} \
             (unset, empty, or stripped as a secret), so the config substitution \
             is empty; set the variable in the daemon environment and declare it \
             in the provider's envPassThrough, or set it in the provider env",
            names.join(", ")
        ));
    }
    detail
}

pub async fn spawn_server(
    binary: &std::path::Path,
    cwd: &str,
) -> Result<(
    OpenCodeHttp,
    tokio::process::Child,
    crate::process::StderrTail,
    Vec<String>,
)> {
    spawn_server_with_env(binary, cwd, &HashMap::new(), &[]).await
}

pub async fn spawn_server_with_env(
    binary: &std::path::Path,
    cwd: &str,
    extra_env: &HashMap<String, String>,
    extra_args: &[String],
) -> Result<(
    OpenCodeHttp,
    tokio::process::Child,
    crate::process::StderrTail,
    Vec<String>,
)> {
    spawn_server_with_env_and_declared(binary, cwd, extra_env, extra_args, &[]).await
}

/// [`spawn_server_with_env`] plus the provider's declared
/// `envPassThrough` names, for the missing-`{env:NAME}`
/// warning wording (declared-but-unset vs never-declared).
pub async fn spawn_server_with_env_and_declared(
    binary: &std::path::Path,
    cwd: &str,
    extra_env: &HashMap<String, String>,
    extra_args: &[String],
    declared_env_pass_through: &[String],
) -> Result<(
    OpenCodeHttp,
    tokio::process::Child,
    crate::process::StderrTail,
    Vec<String>,
)> {
    let missing_templates = missing_env_templates(cwd, extra_env);
    warn_missing_env_templates(&missing_templates, extra_env, declared_env_pass_through);
    let missing_names = missing_env_names(&missing_templates, extra_env);
    let password = generate_server_password();
    let child = crate::process::spawn_retrying_etxtbsy(|| {
        let mut cmd = tokio::process::Command::new(binary);
        // `--port 0`: serve binds a port itself (4096, else an
        // ephemeral fallback) and prints the bound address on
        // stdout. Probing a free port, releasing it, and handing
        // the number to serve instead left a TOCTOU window in
        // which a local squatter could bind that port first and
        // receive the Authorization header and prompts meant for
        // serve; a port serve chose and announced over its own
        // stdout pipe has no such window.
        cmd.args(extra_args)
            .args(["serve", "--port", "0", "--hostname", "127.0.0.1"])
            .current_dir(cwd)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        crate::process::strip_child_secret_env(&mut cmd);
        for (key, value) in extra_env {
            cmd.env(key, value);
        }
        // Per-spawn password wins over any inherited/configured one:
        // an unauthenticated loopback server would accept prompts
        // from any local process that finds the port.
        cmd.env("OPENCODE_SERVER_PASSWORD", &password);
        crate::process::configure_provider_child(&mut cmd);
        cmd
    })
    .await
    .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    // Guarded until readiness transfers ownership to the
    // caller: aborting this future during the address/health
    // wait group-kills serve + grandchildren instead of the
    // leader-only kill_on_drop orphaning them.
    let mut guard = crate::process::SpawnGuard::new(child);
    // Tail returned to the caller (stored with the serve
    // child): startup and mid-turn serve deaths append it
    // instead of reporting a blind exit status.
    let (mut stderr_task, stderr_tail) = crate::process::drain_child_stderr(guard.child_mut());
    guard.track(&stderr_task);
    let ready = async {
        let deadline = tokio::time::Instant::now() + SERVER_STARTUP_TIMEOUT;
        let stdout = guard.child_mut().stdout.take().ok_or_else(|| {
            provider_err("OpenCode server stdout was not piped at spawn")
        })?;
        let mut reader = BufReader::new(stdout);
        // Phase 1: the bound address, from the child's stdout
        // only. Bounded scan: a child flooding stdout (or never
        // announcing) fails startup instead of growing memory or
        // hanging past the deadline.
        let mut scanned = 0usize;
        let port = loop {
            // Pin one read future per line and `select!` it
            // against the 250ms liveness/deadline tick.
            // `read_line_bounded` is not cancel-safe: it consumes
            // partial bytes into a buffer inside the future, so
            // wrapping it in `timeout(wait, ..)` dropped that
            // prefix whenever serve flushed the announcement in
            // pieces pausing >250ms mid-line, and the remainder
            // never parsed as the listening address. The pinned
            // future survives tick wins; only the sleep is
            // dropped. `biased` polls the read first so a line
            // ready at the deadline is taken, not raced away.
            let mut read_line = Box::pin(agents_core::line_reader::read_line_bounded(
                &mut reader,
                MAX_LISTENING_LINE_BYTES,
            ));
            let result = loop {
                check_serve_alive(&mut guard)?;
                let remaining =
                    deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(provider_err(
                        "OpenCode server did not report its listening address",
                    ));
                }
                let wait = remaining.min(Duration::from_millis(250));
                tokio::select! {
                    biased;
                    result = &mut read_line => break result,
                    // Poll liveness/deadline, then keep reading
                    // the same pinned future.
                    _ = tokio::time::sleep(wait) => {}
                }
            };
            match result {
                Ok(agents_core::line_reader::BoundedLine::Line(line)) => {
                    scanned += line.len() + 1;
                    if scanned > MAX_PRE_LISTENING_BYTES {
                        return Err(provider_err(
                            "OpenCode server flooded stdout before reporting its listening address",
                        ));
                    }
                    if let Some(port) = parse_listening_port(&line) {
                        break port;
                    }
                }
                Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                    return Err(provider_err(
                        "OpenCode server stdout line exceeds size cap before its listening address",
                    ));
                }
                Ok(agents_core::line_reader::BoundedLine::Eof) => {
                    // Stdout closed before the address: usually
                    // the child just exited; give its status a
                    // bounded moment to land so the error names
                    // it (stderr tail appended by the caller).
                    let settle = deadline
                        .min(tokio::time::Instant::now() + Duration::from_secs(2));
                    loop {
                        check_serve_alive(&mut guard)?;
                        if tokio::time::Instant::now() >= settle {
                            return Err(provider_err(
                                "OpenCode server closed stdout before reporting its listening address",
                            ));
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                    // Invalid UTF-8 line, consumed: count it
                    // against the scan bound and keep looking.
                    scanned += MAX_LISTENING_LINE_BYTES;
                    if scanned > MAX_PRE_LISTENING_BYTES {
                        return Err(provider_err(
                            "OpenCode server flooded stdout before reporting its listening address",
                        ));
                    }
                }
                Err(e) => {
                    return Err(provider_err(format!(
                        "reading OpenCode server stdout: {e}"
                    )));
                }
            }
        };
        // Drain the rest of stdout for the child's lifetime so a
        // chatty serve cannot deadlock on a full pipe; tracked
        // by the guard (aborted on failed startup, detached by
        // `into_child` like the stderr drain on success).
        let stdout_drain = tokio::spawn(async move {
            loop {
                match agents_core::line_reader::read_line_bounded(
                    &mut reader,
                    agents_core::line_reader::MAX_LOG_LINE_BYTES,
                )
                .await
                {
                    Ok(agents_core::line_reader::BoundedLine::Line(_)) => {}
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        if agents_core::line_reader::discard_until_newline(&mut reader)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(agents_core::line_reader::BoundedLine::Eof) => break,
                    Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {}
                    Err(_) => break,
                }
            }
        });
        guard.track(&stdout_drain);
        let mut http = OpenCodeHttp::new("127.0.0.1", port);
        http.password = Some(password);
        // Phase 2: identity before credentials. The first probe
        // carries no Authorization: our serve (per-spawn
        // password set) must answer 401, and only then is the
        // authenticated health check sent. A 2xx to the
        // unauthenticated probe means the endpoint is not
        // password-protected serve — refuse outright rather
        // than hand it the password or a prompt. Child
        // liveness is polled throughout and re-checked after
        // the authenticated 200.
        let mut probe = http.clone();
        probe.password = None;
        loop {
            check_serve_alive(&mut guard)?;
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(provider_err("OpenCode server did not become ready"));
            }
            let wait = remaining.min(Duration::from_secs(2));
            match probe.request("GET", "/global/health", None, Some(wait)).await {
                Ok((401, _, _)) => {
                    let remaining =
                        deadline.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(provider_err("OpenCode server did not become ready"));
                    }
                    let wait = remaining.min(Duration::from_secs(2));
                    match http.request("GET", "/global/health", None, Some(wait)).await {
                        Ok((status, _, _)) if (200..300).contains(&status) => {
                            check_serve_alive(&mut guard)?;
                            return Ok(http);
                        }
                        Err(e) if is_parse_refusal(&e) => return Err(e),
                        _ => {}
                    }
                }
                Ok((status, _, _)) if (200..300).contains(&status) => {
                    return Err(provider_err(
                        "OpenCode server answered health without authentication; \
                         refusing to send credentials or prompts to an unverified endpoint",
                    ));
                }
                Err(e) if is_parse_refusal(&e) => return Err(e),
                _ => {}
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(provider_err("OpenCode server did not become ready"));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    .await;
    match ready {
        Ok(http) => Ok((http, guard.into_child(), stderr_tail, missing_names)),
        Err(e) => {
            // Kill the whole group, not just the leader: serve
            // grandchildren must not outlive a failed startup.
            crate::process::kill_child_group(guard.child_mut());
            let _ = timeout(Duration::from_secs(5), guard.child_mut().wait()).await;
            // Settle stderr (bounded) so the startup error
            // carries serve's own diagnostic, redacted/bounded
            // like Claude's, not just the exit status.
            crate::process::settle_stderr_tail(&mut stderr_task).await;
            let suffix = crate::process::stderr_suffix(&stderr_tail);
            // Disarm after the reap attempt: dropping the
            // guard would re-kill a possibly reused pid.
            // Tracked drains still abort on guard drop, so a
            // grandchild holding stdout/stderr open cannot park
            // them past failed startup.
            guard.disarm_kill();
            drop(guard);
            Err(match e {
                AgentsError::Provider {
                    provider, message, ..
                } if !suffix.is_empty() => {
                    AgentsError::provider(provider, format!("{message}{suffix}"))
                }
                other => other,
            })
        }
    }
}

/// Cap on one stdout line while scanning for serve's listening
/// announcement (the real line is ~50 bytes).
const MAX_LISTENING_LINE_BYTES: usize = 4096;
/// Cap on stdout scanned before the listening announcement:
/// plugin/log chatter ahead of it is tolerated, a flood is not.
const MAX_PRE_LISTENING_BYTES: usize = 64 * 1024;

/// Parse serve's listening announcement,
/// `opencode server listening on http://127.0.0.1:<port>`, as
/// printed by opencode 1.19.6 for `--port 0 --hostname
/// 127.0.0.1`. Strict on purpose: only the loopback host we
/// asked for, a bare non-zero port, nothing else on the line —
/// anything else is not an address we will send credentials to.
fn parse_listening_port(line: &str) -> Option<u16> {
    let rest = line
        .trim()
        .strip_prefix("opencode server listening on http://127.0.0.1:")?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match rest.parse::<u16>() {
        Ok(port) if port != 0 => Some(port),
        _ => None,
    }
}

/// Fail startup if the serve child already exited: whatever
/// answers on the printed port after that is not our child.
fn check_serve_alive(guard: &mut crate::process::SpawnGuard) -> Result<()> {
    if let Ok(Some(status)) = guard.child_mut().try_wait() {
        return Err(AgentsError::provider(
            "opencode",
            format!("OpenCode server exited during startup: {status}"),
        ));
    }
    Ok(())
}

/// Model body for /message: the API requires providerID+modelID
/// (verified 400 with modelID alone, opencode 1.19.6). This is
/// only the pure `provider/model` split: a bare or malformed id
/// yields `None` here, and every caller that accepts a requested
/// model must go through [`resolve_model_body`] /
/// [`validate_model_shape`] so an unresolvable selection fails
/// explicitly instead of being omitted while serve runs its
/// default under the requested model's stamp.
pub fn model_body(model: Option<&str>) -> Option<Value> {
    let model = model?;
    let (provider, id) = model.split_once('/')?;
    if provider.is_empty() || id.is_empty() {
        return None;
    }
    Some(json!({ "providerID": provider, "modelID": id }))
}

/// Shape gate shared by create/resume/set/turn: `None` (serve
/// default), a bare id (resolved against serve providers by
/// [`resolve_model_body`]), and `provider/model` (the model
/// side may itself contain `/`) are well-formed; an empty id
/// or a `/` with an empty side is malformed and rejects
/// instead of silently dropping to the serve default.
fn validate_model_shape(provider_id: &str, model: Option<&str>) -> Result<()> {
    match model {
        None => Ok(()),
        Some(id) if id.trim().is_empty() => Err(AgentsError::provider(
            provider_id,
            "model id is empty; use 'provider/model', a bare model id a serve \
                provider offers, or clear the model to use the serve default",
        )),
        Some(id) => match id.split_once('/') {
            Some((provider, model)) if provider.is_empty() || model.is_empty() => {
                Err(AgentsError::provider(
                    provider_id,
                    format!(
                        "model '{id}' is malformed for OpenCode (empty provider or \
                            model side); use 'provider/model', a bare model id a serve \
                            provider offers, or clear the model to use the serve default"
                    ),
                ))
            }
            _ => Ok(()),
        },
    }
}

/// Resolve a requested model to the `{providerID, modelID}`
/// prompt-body shape. `None` stays `None` (the serve default
/// applies, and runtime info stamps no model). `provider/model`
/// passes through. A bare id resolves to the serve provider
/// offering it via `/config/providers` (fallback `/provider`),
/// cached when a cache slot is given; a bare id no serve
/// provider offers — or whose lookup itself fails — is an
/// explicit error, never an omission that lets serve run its
/// default while the session stamps the requested model.
async fn resolve_model_body(
    provider_id: &str,
    http: &OpenCodeHttp,
    model: Option<&str>,
    cache: Option<&Mutex<Option<(String, Value)>>>,
) -> Result<Option<Value>> {
    validate_model_shape(provider_id, model)?;
    let Some(model) = model else {
        return Ok(None);
    };
    if let Some(body) = model_body(Some(model)) {
        return Ok(Some(body));
    }
    // Bare id: only serve knows which provider offers it.
    if let Some(cache) = cache {
        if let Some((cached_id, cached_body)) = cache.lock().unwrap().clone() {
            if cached_id == model {
                return Ok(Some(cached_body));
            }
        }
    }
    let mut saw_catalog = false;
    let mut lookup_failures: Vec<String> = Vec::new();
    for path in ["/config/providers", "/provider"] {
        match http
            .request("GET", path, None, Some(Duration::from_secs(5)))
            .await
        {
            Ok((status, value, _parse_guard)) if (200..300).contains(&status) => {
                saw_catalog = true;
                if let Some(provider) = provider_for_bare_model(&value, model, 0) {
                    let body = json!({ "providerID": provider, "modelID": model });
                    if let Some(cache) = cache {
                        *cache.lock().unwrap() = Some((model.to_string(), body.clone()));
                    }
                    return Ok(Some(body));
                }
            }
            Ok((status, value, _parse_guard)) => {
                lookup_failures.push(http_status_error(&format!("GET {path}"), status, &value));
            }
            Err(e) => lookup_failures.push(format!("GET {path}: {e}")),
        }
    }
    if saw_catalog {
        Err(AgentsError::provider(
            provider_id,
            format!(
                "model '{}' could not be resolved: no OpenCode serve provider \
                    offers it (/config/providers and /provider checked); use \
                    'provider/model', configure the model on serve, or clear the \
                    model to use the serve default",
                agents_core::provider::bound_echo_key(model)
            ),
        ))
    } else {
        Err(AgentsError::provider(
            provider_id,
            format!(
                "model '{}' could not be resolved: the serve provider lookup \
                    failed ({}); use 'provider/model' or clear the model to use the \
                    serve default",
                agents_core::provider::bound_echo_key(model),
                lookup_failures.join("; ")
            ),
        ))
    }
}

/// Mode -> serve `agent` name.
pub fn agent_for_mode(mode: Option<&str>) -> &'static str {
    match mode {
        Some("plan") => "plan",
        _ => "build",
    }
}

/// Prompt body for a `provider/model` (or no) model. A bare
/// or malformed model is an explicit error here: bare ids
/// need serve resolution ([`resolve_model_body`], applied by
/// the session turn path), and silently omitting either shape
/// would run the serve default under the requested stamp.
pub fn prompt_body(prompt: &str, model: Option<&str>, mode: Option<&str>) -> Result<Value> {
    prompt_body_with_options(prompt, model, mode, None)
}

/// Prompt body with `providerOptions` (docs/custom-providers.md):
/// `agent` overrides the mode's serve agent, `variant` / `system`
/// / `tools` ride as the same-named body fields. `null` means
/// unset. (`title` is consumed at session creation, not here.)
pub fn prompt_body_with_options(
    prompt: &str,
    model: Option<&str>,
    mode: Option<&str>,
    options: Option<&HashMap<String, Value>>,
) -> Result<Value> {
    prompt_body_with_system_prompt(prompt, model, mode, options, None)
}

/// [`prompt_body_with_options`] plus the composed session
/// system prompt: body `system` carries the composed prompt
/// first and the `system` provider option after it
/// (blank-line separated), so `systemPrompt` /
/// `daemon.appendSystemPrompt` and the provider option merge
/// instead of one replacing the other.
pub fn prompt_body_with_system_prompt(
    prompt: &str,
    model: Option<&str>,
    mode: Option<&str>,
    options: Option<&HashMap<String, Value>>,
    system_prompt: Option<&str>,
) -> Result<Value> {
    use crate::common::option_value;
    validate_model_shape("opencode", model)?;
    if let Some(id) = model.filter(|id| !id.contains('/')) {
        return Err(AgentsError::provider(
            "opencode",
            format!(
                "model '{id}' is a bare model id and cannot be sent to OpenCode \
                    serve unresolved; resolve it against the serve providers or use \
                    'provider/model'"
            ),
        ));
    }
    let agent = option_value(options, "agent")
        .and_then(|v| v.as_str())
        .unwrap_or_else(|| agent_for_mode(mode));
    let mut body = json!({
        "parts": [{ "type": "text", "text": prompt }],
        "agent": agent,
    });
    if let Some(model) = model_body(model) {
        body["model"] = model;
    }
    for key in ["variant", "tools"] {
        if let Some(value) = option_value(options, key) {
            body[key] = value.clone();
        }
    }
    if let Some(system) = crate::common::merge_system_prompt(
        system_prompt,
        option_value(options, "system").and_then(|v| v.as_str()),
    ) {
        body["system"] = Value::String(system);
    }
    Ok(body)
}

/// Usage from a /message response `info.tokens`.
pub fn usage_from_message(value: &Value) -> Option<AgentUsage> {
    let tokens = value.get("info")?.get("tokens")?;
    Some(AgentUsage {
        input_tokens: tokens.get("input").and_then(|v| v.as_u64()),
        cached_input_tokens: tokens
            .get("cache")
            .and_then(|c| c.get("read"))
            .and_then(|v| v.as_u64()),
        output_tokens: tokens.get("output").and_then(|v| v.as_u64()),
        ..Default::default()
    })
}

/// Error message from a /message response `info.error` (the API
/// returns HTTP 200 with an embedded error for provider failures).
pub fn message_error(value: &Value) -> Option<String> {
    let error = value.get("info")?.get("error")?;
    if error.is_null() {
        return None;
    }
    // When the error carries status/code/body detail (e.g. an
    // upstream 410 deprecated endpoint nested under data),
    // surface the bounded excerpt of the whole object —
    // data.message alone hid it (same fix as HTTP errors).
    // Plain errors keep their exact message.
    fn has_detail(value: &Value, depth: usize) -> bool {
        if depth > 6 {
            return false;
        }
        match value {
            Value::Object(map) => {
                map.keys().any(|k| {
                    matches!(
                        k.as_str(),
                        "statusCode" | "status" | "code" | "responseBody" | "body"
                    )
                }) || map.values().any(|v| has_detail(v, depth + 1))
            }
            Value::Array(items) => items.iter().any(|v| has_detail(v, depth + 1)),
            _ => false,
        }
    }
    if has_detail(error, 0) {
        if let Some(excerpt) = http_error_excerpt(error) {
            return Some(excerpt);
        }
    }
    Some(
        error
            .get("data")
            .and_then(|d| d.get("message"))
            .and_then(|v| v.as_str())
            .or_else(|| error.get("name").and_then(|v| v.as_str()))
            .unwrap_or("OpenCode provider error")
            .to_string(),
    )
}

/// `session.error` properties -> bounded error text with the
/// upstream body excerpt, not just `error.message`.
fn session_error_message(properties: &Value) -> String {
    if let Some(error) = properties.get("error") {
        // Reuse message_error's detail-aware excerpting.
        if let Some(message) = message_error(&json!({ "info": { "error": error } })) {
            return message;
        }
    }
    http_error_excerpt(properties).unwrap_or_else(|| "session error".to_string())
}

/// Find the serve provider offering bare model `id` in a
/// `/config/providers` or `/provider` payload: provider
/// objects carry `id` plus `models` as an object keyed by
/// model id or an array of ids/objects. Bounded walk.
fn provider_for_bare_model(value: &Value, id: &str, depth: usize) -> Option<String> {
    if depth > 6 {
        return None;
    }
    match value {
        Value::Object(map) => {
            if let (Some(provider), Some(models)) =
                (map.get("id").and_then(|v| v.as_str()), map.get("models"))
            {
                let offers = match models {
                    Value::Object(models) => models.contains_key(id),
                    Value::Array(models) => models.iter().any(|m| {
                        m.as_str() == Some(id) || m.get("id").and_then(|v| v.as_str()) == Some(id)
                    }),
                    _ => false,
                };
                if offers && !provider.is_empty() {
                    return Some(provider.to_string());
                }
            }
            map.values()
                .find_map(|v| provider_for_bare_model(v, id, depth + 1))
        }
        Value::Array(items) => items
            .iter()
            .find_map(|v| provider_for_bare_model(v, id, depth + 1)),
        _ => None,
    }
}

/// An OpenCode client: either bound to a fixed server (tests /
/// operator-run) or lazily spawning its own password-protected
/// `opencode serve` on first use and retaining the child.
pub struct OpenCodeClient {
    id: String,
    fixed_http: Option<OpenCodeHttp>,
    models: Vec<agents_core::provider::AgentModelDefinition>,
    models_configured: bool,
    modes: Vec<AgentMode>,
    server: Option<std::sync::Arc<OpenCodeServer>>,
}

/// Shared `opencode serve` child for one provider. Sessions
/// hold a handle too, so a serve death between turns respawns
/// on the next run instead of bricking the session on a stale
/// port/password, and daemon shutdown can kill the child
/// instead of orphaning it.
pub struct OpenCodeServer {
    id: String,
    binary: crate::common::BinarySlot,
    binary_name: String,
    extra_args: Vec<String>,
    env: HashMap<String, String>,
    env_pass_through: Vec<String>,
    /// Env vars the live serve child is known to be missing
    /// (captured at spawn, see `missing_env_names`): the
    /// no-progress abort names them as the likely
    /// `Unauthorized` cause when upstream reports only
    /// `<none>`. Retained across kill/respawn until the next
    /// spawn recomputes it.
    missing_env: Mutex<Vec<String>>,
    server: tokio::sync::Mutex<
        Option<(
            OpenCodeHttp,
            tokio::process::Child,
            crate::process::StderrTail,
        )>,
    >,
    /// Set by shutdown: ensure_http must not queue a spawn
    /// behind (or resurrect after) shutdown, and shutdown must
    /// not queue behind an in-flight spawn holding `server`.
    shutdown: std::sync::atomic::AtomicBool,
    /// Install counter: bumped under `server` each time a
    /// serve child is installed, so a deferred kill can name
    /// the generation it targeted.
    generation: AtomicU64,
    /// Generation a timed-out `kill_child` still owes a kill
    /// for (0 = none). `ensure_http` honors it before
    /// returning that generation's child for reuse; a latch
    /// naming an older generation is stale (that child is
    /// already gone) and clears without killing its fresh
    /// replacement.
    kill_pending_generation: AtomicU64,
}

impl OpenCodeServer {
    async fn ensure_http(&self, cwd: &str) -> Result<OpenCodeHttp> {
        if self.shutdown.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.id,
                "OpenCode server is shut down",
            ));
        }
        let mut guard = self.server.lock().await;
        let generation = self.generation.load(Ordering::SeqCst);
        let kill_pending = self.kill_pending_generation.load(Ordering::SeqCst);
        let mut clear_slot = false;
        let mut honor_kill = false;
        if let Some((http, child, _stderr_tail)) = guard.as_mut() {
            if child.try_wait().ok().flatten().is_none() {
                if kill_pending != 0 && kill_pending == generation {
                    // A kill_child that timed out on this lock
                    // latched this generation: kill it here
                    // instead of handing the wedged serve back
                    // out as if the kill had landed.
                    clear_slot = true;
                    honor_kill = true;
                } else {
                    if kill_pending != 0 {
                        // Stale latch for an already-replaced
                        // generation; never kill the fresh
                        // child for it.
                        let _ = self.kill_pending_generation.compare_exchange(
                            kill_pending,
                            0,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        );
                    }
                    let mut http = http.clone();
                    http.directory = Some(cwd.to_string());
                    return Ok(http);
                }
            } else {
                clear_slot = true; // server died; respawn below
                if kill_pending != 0 {
                    let _ = self.kill_pending_generation.compare_exchange(
                        kill_pending,
                        0,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    );
                }
            }
        }
        if clear_slot {
            if let Some((_http, mut child, _stderr_tail)) = guard.take() {
                if honor_kill {
                    crate::process::kill_child_group(&mut child);
                    let _ = timeout(Duration::from_secs(5), child.wait()).await;
                    let _ = self.kill_pending_generation.compare_exchange(
                        kill_pending,
                        0,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    );
                }
            }
        }
        // Re-resolve the binary when it was missing at
        // registration (installed since; a bare-name miss is
        // negative-cached briefly — see `common::BinarySlot`)
        // instead of caching the miss forever.
        let binary =
            crate::common::resolve_binary(&self.binary, &self.binary_name).ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "provider '{}' CLI binary '{}' not found on PATH",
                    self.id, self.binary_name
                ))
            })?;
        let spawned = spawn_server_with_env_and_declared(
            &binary,
            cwd,
            &self.env,
            &self.extra_args,
            &self.env_pass_through,
        )
        .await;
        let (mut http, child, stderr_tail, missing_names) = match spawned {
            Ok(pair) => pair,
            Err(_) => {
                // Stale cached path (binary moved/replaced):
                // re-resolve once and retry.
                let fresh = crate::process::find_binary(&self.binary_name);
                match fresh {
                    Some(fresh) if fresh != binary => {
                        self.binary.set(fresh.clone());
                        spawn_server_with_env_and_declared(
                            &fresh,
                            cwd,
                            &self.env,
                            &self.extra_args,
                            &self.env_pass_through,
                        )
                        .await?
                    }
                    _ => spawned?,
                }
            }
        };
        if self.shutdown.load(std::sync::atomic::Ordering::SeqCst) {
            // Shutdown raced the spawn and did not queue behind
            // it; kill the just-spawned group instead of
            // installing a server nobody will shut down.
            let mut child = child;
            crate::process::kill_child_group(&mut child);
            let _ = timeout(Duration::from_secs(5), child.wait()).await;
            return Err(AgentsError::provider(
                &self.id,
                "OpenCode server is shut down",
            ));
        }
        *self
            .missing_env
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = missing_names;
        http.provider = self.id.clone();
        let mut scoped = http.clone();
        scoped.directory = Some(cwd.to_string());
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        let kill_pending = self.kill_pending_generation.load(Ordering::SeqCst);
        if kill_pending != 0 && kill_pending != generation {
            // Latched against the previous generation while
            // this spawn held the lock: that child is gone,
            // so the latch must not kill this fresh one.
            let _ = self.kill_pending_generation.compare_exchange(
                kill_pending,
                0,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        *guard = Some((http, child, stderr_tail));
        Ok(scoped)
    }

    /// Kill + reap the serve child without latching shutdown:
    /// a wedged serve (abort unanswered, first-progress
    /// timeout) must not linger unreaped, and the next
    /// `ensure_http` respawns a fresh one. Returns false when
    /// the server lock stayed held past the timeout (a spawn
    /// or another kill in flight): the kill is then latched
    /// against the current generation and honored by
    /// `ensure_http` before that child is reused, instead of
    /// silently abandoning the wedged child while callers
    /// believe it dead.
    async fn kill_child(&self) -> bool {
        self.kill_child_with_timeout(Duration::from_secs(5)).await
    }

    async fn kill_child_with_timeout(&self, lock_timeout: Duration) -> bool {
        let generation = self.generation.load(Ordering::SeqCst);
        match tokio::time::timeout(lock_timeout, self.server.lock()).await {
            Ok(mut guard) => {
                if let Some((_http, mut child, _stderr_tail)) = guard.take() {
                    crate::process::kill_child_group(&mut child);
                    let _ = timeout(Duration::from_secs(5), child.wait()).await;
                }
                if generation != 0 {
                    let _ = self.kill_pending_generation.compare_exchange(
                        generation,
                        0,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    );
                }
                true
            }
            Err(_) => {
                if generation != 0 {
                    self.kill_pending_generation
                        .store(generation, Ordering::SeqCst);
                }
                eprintln!(
                    "warning: OpenCode provider '{}' serve kill deferred: \
                     server lock held past {lock_timeout:?}; kill latched \
                     for generation {generation} and honored before reuse",
                    self.id
                );
                false
            }
        }
    }

    async fn shutdown(&self) {
        self.shutdown
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.kill_pending_generation.store(0, Ordering::SeqCst);
        // Never queue behind an in-flight spawn (it holds the
        // lock for the whole startup wait): if the lock is
        // contended, the spawning ensure_http observes the flag
        // and kills its child; shutdown returns immediately.
        if let Ok(mut guard) = self.server.try_lock() {
            if let Some((_http, mut child, _stderr_tail)) = guard.take() {
                crate::process::kill_child_group(&mut child);
                let _ = timeout(Duration::from_secs(5), child.wait()).await;
            }
        }
    }

    /// Redacted bounded stderr suffix of the live serve
    /// child for session-level serve-death errors; empty
    /// when no child is installed or the slot is contended
    /// (a spawn in flight owns the diagnostic then).
    fn stderr_suffix(&self) -> String {
        match self.server.try_lock() {
            Ok(guard) => guard
                .as_ref()
                .map(|(_, _, tail)| crate::process::stderr_suffix(tail))
                .unwrap_or_default(),
            Err(_) => String::new(),
        }
    }

    /// Env var names the serve child is known to be missing
    /// (names only), for the no-progress error hint.
    fn missing_env_names(&self) -> Vec<String> {
        self.missing_env
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn binary_available(&self) -> bool {
        crate::common::resolve_binary(&self.binary, &self.binary_name).is_some()
    }
}

impl OpenCodeClient {
    pub fn new(http: OpenCodeHttp) -> Self {
        OpenCodeClient {
            id: std::borrow::Cow::Borrowed("opencode").to_string(),
            fixed_http: Some(http),
            models: Vec::new(),
            models_configured: false,
            modes: crate::cli::builtin_modes("opencode"),
            server: None,
        }
    }

    /// Build a client for an already-running server.
    pub fn for_server(host: &str, port: u16) -> Self {
        OpenCodeClient::new(OpenCodeHttp::new(host, port))
    }

    /// Registered client from the CLI spec: custom providers
    /// extending `opencode` keep id/binary/args/env/models; the
    /// server spawns lazily on first session.
    pub fn from_spec(spec: ProviderSpec) -> Self {
        OpenCodeClient {
            id: spec.id.to_string(),
            fixed_http: None,
            models: spec.models.clone(),
            models_configured: spec.models_configured,
            modes: if spec.modes.is_empty() {
                crate::cli::builtin_modes("opencode")
            } else {
                spec.modes.clone()
            },
            server: Some(std::sync::Arc::new(OpenCodeServer {
                id: spec.id.to_string(),
                binary: crate::common::BinarySlot::new(
                    crate::process::find_binary(&spec.binary),
                    &spec.binary,
                ),
                binary_name: spec.binary.to_string(),
                extra_args: spec.extra_args.clone(),
                env: spec.env.clone(),
                env_pass_through: spec.env_pass_through.clone(),
                missing_env: Mutex::new(Vec::new()),
                server: tokio::sync::Mutex::new(None),
                shutdown: std::sync::atomic::AtomicBool::new(false),
                generation: AtomicU64::new(0),
                kill_pending_generation: AtomicU64::new(0),
            })),
        }
    }

    async fn ensure_http(&self, cwd: &str) -> Result<OpenCodeHttp> {
        if let Some(http) = &self.fixed_http {
            let mut http = http.clone();
            http.provider = self.id.clone();
            http.directory = Some(cwd.to_string());
            return Ok(http);
        }
        match &self.server {
            Some(server) => server.ensure_http(cwd).await,
            None => Err(AgentsError::ProviderUnavailable(format!(
                "provider '{}' has no OpenCode server",
                self.id
            ))),
        }
    }

    /// Effective model create/resume stamps and the next turn
    /// carries: the requested model, else the catalog default,
    /// else `None` (serve default).
    fn effective_model(&self, config: &AgentSessionConfig) -> Option<String> {
        config
            .model
            .clone()
            .or_else(|| crate::common::default_model(&self.models))
    }

    fn session(
        &self,
        config: &AgentSessionConfig,
        session_id: String,
        http: OpenCodeHttp,
        resolved_model_body: Option<(String, Value)>,
    ) -> Arc<OpenCodeSession> {
        Arc::new(OpenCodeSession {
            provider_id: self.id.clone(),
            modes: self.modes.clone(),
            session_id: Mutex::new(session_id),
            http: Mutex::new(http),
            server: self.server.clone(),
            cwd: config.cwd.clone(),
            cancelled: Arc::new(AtomicBool::new(false)),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            dead: Arc::new(AtomicBool::new(false)),
            active: AtomicBool::new(false),
            steer_gate: crate::common::SteerGate::new(),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(self.effective_model(config)),
            default_model: crate::common::default_model(&self.models),
            mode: Mutex::new(
                config
                    .mode_id
                    .clone()
                    .unwrap_or_else(|| "build".to_string()),
            ),
            provider_options: config.provider_options.clone(),
            system_prompt: config.system_prompt.clone(),
            pending_permissions: Arc::new(Mutex::new(Vec::new())),
            assistant_messages: Mutex::new(std::collections::HashSet::new()),
            part_seen: Mutex::new(PartTracker::default()),
            children: Mutex::new(HashMap::new()),
            first_progress_timeout: FIRST_PROGRESS_TIMEOUT,
            resolved_model_body: Mutex::new(resolved_model_body),
        })
    }
}

/// Single capability constructor: client and session advertise
/// the same flags.
fn opencode_caps() -> &'static AgentCapabilityFlags {
    static CAPS: std::sync::OnceLock<AgentCapabilityFlags> = std::sync::OnceLock::new();
    CAPS.get_or_init(|| AgentCapabilityFlags {
        supports_session_persistence: true,
        // Mode is read per prompt (serve agent) and per
        // permission ask (full-access auto-reply), so a
        // live set_mode applies from the next ask/turn.
        supports_dynamic_modes: true,
        supports_reasoning_stream: true,
        supports_mcp_servers: false,
        // Composed system prompt rides the prompt body
        // `system` field, merged with the `system` option.
        supports_system_prompt: Some(true),
        // No proven mapping from thinkingOptionId to the
        // serve prompt body is wired in-tree: `variant` is a
        // proven providerOptions field, but nothing proves
        // its model-specific values are the catalog
        // thinkingOptionIds, so the selection rejects
        // explicitly (use providerOptions.variant directly).
        supports_thinking_option: Some(false),
        // Known option set rides the serve prompt body /
        // session-create title; unknown/ill-typed keys reject.
        supports_provider_options: Some(true),
        supports_rewind_conversation: Some(false),
        supports_fork_current: Some(false),
        // No file-restore rewind, session listing, or
        // native core-tools delivery is wired for any
        // built-in driver (rewind cuts conversation only;
        // core tools ride MCP injection): provable `false`,
        // not unknown (docs/providers.md).
        supports_rewind_files: Some(false),
        supports_rewind_both: Some(false),
        supports_session_listing: Some(false),
        supports_native_agents_tools: Some(false),
        ..Default::default()
    })
}

#[async_trait]
impl AgentClient for OpenCodeClient {
    fn provider(&self) -> &str {
        &self.id
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        opencode_caps()
    }

    fn validate_provider_options(&self, options: Option<&HashMap<String, Value>>) -> Result<()> {
        crate::common::validate_provider_options("opencode", &self.id, options)
    }

    fn validate_set_mode(
        &self,
        mode_id: &str,
        options: Option<&HashMap<String, Value>>,
    ) -> Result<()> {
        crate::common::validate_set_mode_overrides(&self.id, "opencode", mode_id, options)
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        crate::common::validate_provider_options(
            "opencode",
            &self.id,
            config.provider_options.as_ref(),
        )?;
        self.validate_system_prompt(config.system_prompt.as_deref())?;
        self.validate_mcp_servers(config.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            config.thinking_option_id.as_deref(),
            config.model.as_deref(),
            Some(&crate::common::models_catalog(&self.models)),
        )?;
        crate::common::validate_mode(&self.id, &self.modes, config.mode_id.as_deref())?;
        // Malformed model rejects before spawning serve; a bare
        // effective model (requested, or the catalog default
        // create stamps) must resolve to a serve provider
        // before the session exists, or create fails explicitly
        // instead of stamping a model serve would not run.
        let effective_model = self.effective_model(config);
        validate_model_shape(&self.id, effective_model.as_deref())?;
        let http = self.ensure_http(&config.cwd).await?;
        let resolved = resolve_model_body(&self.id, &http, effective_model.as_deref(), None)
            .await?
            .and_then(|body| {
                effective_model
                    .as_ref()
                    .filter(|id| !id.contains('/'))
                    .map(|id| (id.clone(), body))
            });
        // `title` option names the serve session at creation.
        let mut create_body = json!({});
        if let Some(title) = crate::common::option_value(config.provider_options.as_ref(), "title")
        {
            create_body["title"] = title.clone();
        }
        let (status, value, _parse_guard) = http
            .request("POST", "/session", Some(create_body), Some(DEFAULT_TIMEOUT))
            .await?;
        if !(200..300).contains(&status) {
            return Err(AgentsError::provider(
                &self.id,
                http_status_error("POST /session", status, &value),
            ));
        }
        // Byte cap beside the presence check: retained,
        // persisted, and echoed in every session path.
        let session_id = crate::common::capped_provider_id(
            value.get("id"),
            &self.id,
            "OpenCode session create id",
        )?
        .ok_or_else(|| AgentsError::provider(&self.id, "session create gave no id"))?
        .to_string();
        Ok(self.session(config, session_id, http, resolved))
    }

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        crate::common::validate_provider_options(
            "opencode",
            &self.id,
            overrides.provider_options.as_ref(),
        )?;
        self.validate_system_prompt(overrides.system_prompt.as_deref())?;
        self.validate_mcp_servers(overrides.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            overrides.thinking_option_id.as_deref(),
            overrides.model.as_deref(),
            Some(&crate::common::models_catalog(&self.models)),
        )?;
        crate::common::validate_mode(&self.id, &self.modes, overrides.mode_id.as_deref())?;
        // Same model gate as create: malformed pre-spawn, bare
        // effective model resolved against serve before the
        // resumed session is handed out stamped with it.
        let effective_model = self.effective_model(overrides);
        validate_model_shape(&self.id, effective_model.as_deref())?;
        // Foreign/blank handles are stale before serve is
        // spawned for them.
        let session_id =
            crate::common::resume_handle_id(&self.id, Some("opencode"), "OpenCode", handle, false)?;
        let http = self.ensure_http(&overrides.cwd).await?;
        let resolved = resolve_model_body(&self.id, &http, effective_model.as_deref(), None)
            .await?
            .and_then(|body| {
                effective_model
                    .as_ref()
                    .filter(|id| !id.contains('/'))
                    .map(|id| (id.clone(), body))
            });
        let (status, value, _parse_guard) = http
            .request(
                "GET",
                &session_path(&session_id, ""),
                None,
                Some(DEFAULT_TIMEOUT),
            )
            .await?;
        if !(200..300).contains(&status) {
            // Only 404 is a stale handle (fresh fallback);
            // 401/403/5xx are auth/config/server failures and
            // must propagate, not mask as a fresh session —
            // and the wording must not claim the session is
            // gone when serve merely refused or failed.
            let outcome = if status == 404 {
                "no longer exists"
            } else {
                "could not be resumed"
            };
            let message = match http_error_excerpt(&value) {
                Some(excerpt) => {
                    format!("session {session_id} {outcome} (HTTP {status}): {excerpt}")
                }
                None => format!("session {session_id} {outcome} (HTTP {status})"),
            };
            return Err(if status == 404 {
                AgentsError::stale_session_handle(&self.id, message)
            } else {
                AgentsError::provider(&self.id, message)
            });
        }
        Ok(self.session(overrides, session_id, http, resolved))
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        Ok(ProviderCatalog {
            models: self.models.clone(),
            modes: self.modes.clone(),
            default_mode_id: Some("build".into()),
            // Only explicit user-configured `models` are a
            // complete catalog: an `additionalModels`-only
            // list over the empty built-in base is partial
            // (registry sets `models_configured` from
            // `models` alone).
            incomplete: Some(!self.models_configured),
        })
    }

    async fn is_available(&self) -> bool {
        if let Some(http) = &self.fixed_http {
            return http
                .request("GET", "/global/health", None, Some(Duration::from_secs(2)))
                .await
                .map(|(status, _, _)| (200..300).contains(&status))
                .unwrap_or(false);
        }
        self.server
            .as_ref()
            .map(|s| s.binary_available())
            .unwrap_or(false)
    }

    async fn shutdown(&self) -> Result<()> {
        if let Some(server) = &self.server {
            server.shutdown().await;
        }
        Ok(())
    }
}

/// Admitted child sessions: child id -> (parent subagent id,
/// title, terminal). Capped: a serve declaring child sessions
/// forever otherwise grows the map for the session's life.
/// Terminal children prune first at the cap; past it with
/// everything live, new children are refused admission (their
/// events drop as foreign, like unadmitted sessions today).
type ChildSessions = HashMap<String, (Option<String>, Option<String>, bool)>;
const MAX_CHILD_SESSIONS: usize = 512;
const MAX_CHILD_ID_BYTES: usize = 256;
const MAX_CHILD_TITLE_BYTES: usize = 512;
/// Per-turn part/message tracking bounds: a buggy or hostile
/// serve minting distinct part ids with large cumulative text
/// otherwise pins unbounded RAM until the turn ends. Past the
/// caps new parts/messages are not admitted (their events drop).
/// An admitted part that grows past the byte cap emits the
/// suffix that still fits plus [`PART_TRUNCATION_MARKER`] once,
/// then stays silent while it keeps growing: silently stopping
/// mid-part left consumers with truncated text that looked
/// complete. A later shrink/rewrite of that part resumes
/// emitting (the marker already told consumers text was lost).
const MAX_TRACKED_PARTS: usize = 1024;
const MAX_TRACKED_PART_BYTES: usize = 16 * 1024 * 1024;
const MAX_TRACKED_MESSAGES: usize = 4096;
const MAX_TRACKED_ID_BYTES: usize = 256;

/// No meaningful progress within this window after the prompt
/// is sent: surface a bounded error instead of hanging on a
/// serve wedged upstream (dogfood: unauthenticated provider
/// hung >90s with no session.error). Meaningful is assistant
/// text/reasoning, a tool part, a permission ask, or an
/// admitted child session — NOT the events serve emits before
/// the upstream call even answers (`session.status`
/// busy/retry, the user-message echo, the empty assistant
/// placeholder, foreign sessions on the shared serve). Those
/// used to count as progress, disarming this abort on the
/// first retry status while serve retried a 401 internally
/// and the timeout-less POST /message never returned. The
/// same window also bounds a retry/error report that arrives
/// after real progress: meaningful progress clears it, busy
/// does not (each retry attempt re-emits busy). Long tool
/// runs and permission waits are not stall-capped.
const FIRST_PROGRESS_TIMEOUT: Duration = Duration::from_secs(90);

/// One OpenCode session.
pub struct OpenCodeSession {
    provider_id: String,
    modes: Vec<AgentMode>,
    session_id: Mutex<String>,
    http: Mutex<OpenCodeHttp>,
    server: Option<std::sync::Arc<OpenCodeServer>>,
    cwd: String,
    cancelled: Arc<AtomicBool>,
    interrupt_epoch: crate::common::InterruptEpoch,
    closed: Arc<AtomicBool>,
    /// Server death observed mid-turn (event stream ended /
    /// connection failed): the cached http endpoint (port +
    /// per-spawn password) is stale, so the orchestrator must
    /// evict and respawn instead of reusing this session.
    dead: Arc<AtomicBool>,
    active: AtomicBool,
    steer_gate: crate::common::SteerGate,
    turn_counter: AtomicU64,
    model: Mutex<Option<String>>,
    /// Catalog default a clear (`set_model(None)`) returns
    /// to, matching create/resume with no model; `None`
    /// means the serve default (no `model` in the prompt
    /// body).
    default_model: Option<String>,
    mode: Mutex<String>,
    /// Merged `providerOptions` from creation/resume, mapped
    /// into every prompt body.
    provider_options: Option<HashMap<String, Value>>,
    /// Composed system prompt from creation/resume, merged
    /// into every prompt body's `system` field.
    system_prompt: Option<String>,
    pending_permissions: Arc<Mutex<Vec<AgentPermissionRequest>>>,
    assistant_messages: Mutex<std::collections::HashSet<String>>,
    /// Cumulative part text already emitted, by part id. The
    /// full text (not a byte count): a replaced/shrunk part
    /// makes a stored byte offset land inside a multi-byte
    /// character of the new text and slicing panics.
    part_seen: Mutex<PartTracker>,
    /// Admitted child sessions: child id -> (parent subagent id,
    /// title). Admission requires `session.created` linkage
    /// (`info.parentID` is this session or an admitted child);
    /// foreign sessions on the shared server are never admitted.
    children: Mutex<ChildSessions>,
    first_progress_timeout: Duration,
    /// Bare model id -> resolved `{providerID, modelID}` body
    /// (custom provider models[0] is often bare, e.g. `xxx`;
    /// serve requires the provider prefix).
    resolved_model_body: Mutex<Option<(String, Value)>>,
}

/// Marker appended once when an admitted part hits the
/// tracking byte cap (see the cap docs above).
const PART_TRUNCATION_MARKER: &str = "\n[part text truncated at tracking cap]";

struct TrackedPart {
    /// Cumulative text already emitted (the full text, not a
    /// byte count: a replaced/shrunk part makes a stored byte
    /// offset land inside a multi-byte character of the new
    /// text and slicing panics). Grown in place by appending
    /// each suffix, so a part streaming in many cumulative
    /// updates copies each delta once instead of cloning the
    /// whole cumulative text per update (quadratic).
    text: String,
    /// Cap hit and marker emitted; further growth of the same
    /// text emits nothing.
    truncated: bool,
}

/// Per-turn cumulative-part tracker. `total_bytes` is
/// maintained incrementally: summing every retained part on
/// each update was O(parts) per event on top of the clone.
struct PartTracker {
    parts: HashMap<String, TrackedPart>,
    total_bytes: usize,
    byte_cap: usize,
}

impl Default for PartTracker {
    fn default() -> Self {
        PartTracker {
            parts: HashMap::new(),
            total_bytes: 0,
            byte_cap: MAX_TRACKED_PART_BYTES,
        }
    }
}

impl PartTracker {
    fn clear(&mut self) {
        self.parts.clear();
        self.total_bytes = 0;
    }
    #[cfg(test)]
    fn len(&self) -> usize {
        self.parts.len()
    }
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }
}

/// Unseen suffix of a cumulative part text. Normal growth:
/// previous text is a prefix, emit the rest. Replacement /
/// shrink (server rewrote the part): emit only past the
/// common prefix, on a char boundary — never slice at a stale
/// byte offset. Identical/shorter-with-prefix emits nothing.
/// An admitted part crossing the byte cap emits what fits
/// plus [`PART_TRUNCATION_MARKER`] once instead of silently
/// stopping; unadmitted parts past the caps still drop.
fn cumulative_suffix(seen: &mut PartTracker, part_id: &str, text: &str) -> Option<String> {
    if part_id.len() > MAX_TRACKED_ID_BYTES {
        return None;
    }
    let Some(part) = seen.parts.get_mut(part_id) else {
        if seen.parts.len() >= MAX_TRACKED_PARTS
            || text.len() > seen.byte_cap.saturating_sub(seen.total_bytes)
        {
            return None;
        }
        seen.total_bytes += text.len();
        seen.parts.insert(
            part_id.to_string(),
            TrackedPart {
                text: text.to_string(),
                truncated: false,
            },
        );
        return (!text.is_empty()).then(|| text.to_string());
    };
    if part.truncated {
        if text.starts_with(&part.text) {
            return None;
        }
        // Shrunk/rewritten after truncation: resume below.
        part.truncated = false;
    }
    // Common prefix length on a char boundary. The growth
    // fast path is a memcmp; only a rewrite walks chars.
    let common = if text.starts_with(&part.text) {
        part.text.len()
    } else if part.text.starts_with(text) {
        text.len()
    } else {
        let mut common = 0;
        for (a, b) in part.text.char_indices().zip(text.char_indices()) {
            if a.1 != b.1 {
                break;
            }
            common = a.0 + a.1.len_utf8();
        }
        common
    };
    if common == text.len() {
        // Identical, or shrunk to a prefix of what was emitted.
        if text.len() < part.text.len() {
            seen.total_bytes -= part.text.len() - text.len();
            part.text.truncate(text.len());
        }
        return None;
    }
    let suffix = &text[common..];
    let projected = seen.total_bytes - part.text.len() + text.len();
    if projected <= seen.byte_cap {
        seen.total_bytes = projected;
        if common == part.text.len() {
            part.text.push_str(suffix);
        } else {
            part.text.clear();
            part.text.push_str(text);
        }
        return Some(suffix.to_string());
    }
    // Admitted part crossing the byte cap: emit the suffix
    // prefix that still fits (char-boundary backed off) plus
    // the marker, and retain exactly the emitted prefix so
    // later growth is recognised and stays silent.
    let remaining = seen.byte_cap.saturating_sub(seen.total_bytes);
    let mut emit_len = remaining.min(suffix.len());
    while emit_len > 0 && !suffix.is_char_boundary(emit_len) {
        emit_len -= 1;
    }
    let stored_len = common + emit_len;
    seen.total_bytes = seen.total_bytes - part.text.len() + stored_len;
    if common == part.text.len() {
        part.text.push_str(&suffix[..emit_len]);
    } else {
        part.text.clear();
        part.text.push_str(&text[..stored_len]);
    }
    part.truncated = true;
    let mut out = suffix[..emit_len].to_string();
    out.push_str(PART_TRUNCATION_MARKER);
    Some(out)
}

/// Bounded serve abort shared by interrupt/close and the
/// run-abandon guard: an unanswered/failed abort means the
/// serve is wedged, so kill and reap its child group instead
/// of leaving it running the aborted turn unseen (the next
/// turn respawns serve). A fixed operator server is not ours
/// to kill; the abort request is all that reaches it.
async fn abort_turn_bounded(
    http: OpenCodeHttp,
    session_id: String,
    server: Option<Arc<OpenCodeServer>>,
    dead: Arc<AtomicBool>,
) {
    let aborted = http
        .request(
            "POST",
            &session_path(&session_id, "/abort"),
            None,
            Some(Duration::from_secs(5)),
        )
        .await
        .map(|(status, _, _)| (200..300).contains(&status))
        .unwrap_or(false);
    if !aborted {
        dead.store(true, Ordering::SeqCst);
        if let Some(server) = server {
            server.kill_child().await;
        }
    }
}

/// Abandon-posture guard for one `run` turn, armed once the
/// SSE reader task spawns (the prompt is only sent after
/// that). Dropping the turn future — task abort, caller
/// timeout — used to detach the reader (leaked blocked in
/// `next_event` on a silent stream, holding the socket) and
/// leave the session looking reusable while serve kept
/// running the unseen turn, its stale `session.idle` free to
/// settle the next turn. Armed drop aborts the reader,
/// marks the session dead + closed, clears pending
/// permissions, and sends the bounded serve abort detached
/// (Drop cannot await it). Normal exit disarms.
struct OpenCodeRunGuard {
    reader: Option<tokio::task::JoinHandle<()>>,
    armed: bool,
    cancelled: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    dead: Arc<AtomicBool>,
    pending_permissions: Arc<Mutex<Vec<AgentPermissionRequest>>>,
    http: OpenCodeHttp,
    session_id: String,
    server: Option<Arc<OpenCodeServer>>,
}

impl OpenCodeRunGuard {
    /// Stop the reader at turn end; the guard stays armed
    /// until the turn result is settled, so an abort during
    /// the stale-permission rejects still marks dead.
    fn abort_reader(&mut self) {
        if let Some(reader) = self.reader.take() {
            reader.abort();
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.abort_reader();
    }
}

impl Drop for OpenCodeRunGuard {
    fn drop(&mut self) {
        self.abort_reader();
        if !self.armed {
            return;
        }
        self.cancelled.store(true, Ordering::SeqCst);
        self.closed.store(true, Ordering::SeqCst);
        self.dead.store(true, Ordering::SeqCst);
        self.pending_permissions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let http = self.http.clone();
            let session_id = self.session_id.clone();
            let server = self.server.clone();
            let dead = self.dead.clone();
            handle.spawn(abort_turn_bounded(http, session_id, server, dead));
        }
    }
}

/// One event's bearing on the progress deadline.
enum Progress {
    /// Assistant output / tool / permission / child spawn:
    /// disarms the first-progress window and clears any
    /// retry-stall watch.
    Meaningful,
    /// Serve reported it is retrying / errored upstream:
    /// starts (or keeps) the stall watch, with the bounded
    /// detail for the error if the watch expires.
    Stalled(Option<String>),
    /// Heartbeat, busy, user echo, placeholder, foreign
    /// session, anything else: no bearing.
    None,
}

impl OpenCodeSession {
    fn http(&self) -> OpenCodeHttp {
        self.http.lock().unwrap().clone()
    }
    fn session_id(&self) -> String {
        self.session_id.lock().unwrap().clone()
    }

    /// Serve death between turns: health-check the cached
    /// endpoint and respawn through the shared server handle
    /// when it is gone, then rebind the session (the serve
    /// session persists on disk under the same HOME; if it is
    /// gone, create a fresh one rather than failing forever).
    async fn ensure_server_alive(&self) -> Result<()> {
        let Some(server) = &self.server else {
            return Ok(());
        };
        let healthy = self
            .http()
            .request("GET", "/global/health", None, Some(Duration::from_secs(2)))
            .await
            .map(|(status, _, _)| (200..300).contains(&status))
            .unwrap_or(false);
        if healthy {
            self.dead.store(false, Ordering::SeqCst);
            return Ok(());
        }
        let http = server.ensure_http(&self.cwd).await?;
        *self.http.lock().unwrap() = http.clone();
        let session_id = self.session_id();
        let exists = http
            .request(
                "GET",
                &session_path(&session_id, ""),
                None,
                Some(DEFAULT_TIMEOUT),
            )
            .await
            .map(|(status, _, _)| (200..300).contains(&status))
            .unwrap_or(false);
        if !exists {
            let (status, value, _parse_guard) = http
                .request("POST", "/session", Some(json!({})), Some(DEFAULT_TIMEOUT))
                .await?;
            if !(200..300).contains(&status) {
                return Err(AgentsError::provider(
                    &self.provider_id,
                    format!(
                        "{} after serve respawn",
                        http_status_error("POST /session", status, &value)
                    ),
                ));
            }
            // Same byte cap as session create: an over-cap
            // respawn id is refused, never adopted as the
            // retained/persisted session id.
            if let Some(id) = crate::common::capped_provider_id(
                value.get("id"),
                &self.provider_id,
                "OpenCode session create id",
            )? {
                *self.session_id.lock().unwrap() = id.to_string();
            }
        }
        self.dead.store(false, Ordering::SeqCst);
        Ok(())
    }

    fn timeline_event(&self, turn_id: &str, kind: agents_core::TimelineKind) -> AgentStreamEvent {
        crate::common::timeline_event(&self.provider_id, turn_id, kind)
    }

    /// Prompt body with the model resolved: a bare model id
    /// (the custom-provider default, models[0]) is resolved to
    /// the serve provider offering it via `/config/providers`
    /// (fallback `/provider`), cached per session. A bare id
    /// no serve provider offers, a failed lookup, and a
    /// malformed id are explicit errors: the turn/steer fails
    /// instead of omitting the model and running the serve
    /// default under the requested model's stamp.
    async fn prompt_body_resolved(
        &self,
        prompt: &str,
        model: Option<&str>,
        mode: Option<&str>,
        options: Option<&HashMap<String, Value>>,
    ) -> Result<Value> {
        let resolved = resolve_model_body(
            &self.provider_id,
            &self.http(),
            model,
            Some(&self.resolved_model_body),
        )
        .await?;
        let mut body = prompt_body_with_system_prompt(
            prompt,
            None,
            mode,
            options,
            self.system_prompt.as_deref(),
        )?;
        if let Some(model_body) = resolved {
            body["model"] = model_body;
        }
        Ok(body)
    }

    /// Abort the running turn on serve, bounded: if the abort
    /// itself is unanswered/failed the serve is wedged, so kill
    /// and reap its child group instead of leaving it running
    /// the aborted turn unseen (next turn respawns serve).
    async fn abort_turn_bounded(&self, session_id: &str) {
        abort_turn_bounded(
            self.http(),
            session_id.to_string(),
            self.server.clone(),
            self.dead.clone(),
        )
        .await;
    }

    /// Reply `once` to one permission request; true on a 2xx.
    async fn reply_permission_once(&self, request_id: &str) -> bool {
        let path = format!(
            "/permission/{}/reply",
            agents_js::js_text::encode_uri_component(request_id)
        );
        self.http()
            .request(
                "POST",
                &path,
                Some(json!({ "reply": "once" })),
                Some(Duration::from_secs(5)),
            )
            .await
            .map(|(status, _, _)| (200..300).contains(&status))
            .unwrap_or(false)
    }

    /// Admit a permission request under the pending cap and
    /// surface it. Past the cap (or a duplicate id) the request
    /// is auto-rejected over HTTP instead of stored/surfaced, so
    /// the pending list stays bounded and the asking session
    /// gets a deny answer rather than hanging unseen. In
    /// `full-access` mode the request (own or child session) is
    /// auto-replied `once` and never stored/surfaced; only a
    /// failed auto-reply falls through to surfacing, so the
    /// turn cannot hang on an unanswered ask nobody saw.
    async fn admit_permission(
        &self,
        request: AgentPermissionRequest,
        turn_id: &str,
        events: &AgentEventSink,
    ) {
        if self.mode.lock().unwrap().as_str() == "full-access"
            && self.reply_permission_once(&request.id).await
        {
            return;
        }
        let admitted = {
            let mut pending = self.pending_permissions.lock().unwrap();
            if pending.len() >= agents_core::MAX_PENDING_PERMISSIONS
                || pending.iter().any(|r| r.id == request.id)
            {
                false
            } else {
                pending.push(request.clone());
                true
            }
        };
        if admitted {
            let _ = events.send(AgentStreamEvent::PermissionRequested {
                provider: self.provider_id.clone(),
                request,
                turn_id: Some(turn_id.to_string()),
            });
        } else {
            let path = format!(
                "/permission/{}/reply",
                agents_js::js_text::encode_uri_component(&request.id)
            );
            let _ = self
                .http()
                .request(
                    "POST",
                    &path,
                    Some(json!({ "reply": "reject" })),
                    Some(Duration::from_secs(5)),
                )
                .await;
        }
    }

    /// Permission asked with no request id: it cannot be
    /// surfaced or answered by id, and dropping it hangs the
    /// turn with the tool neither allowed nor denied. Deny:
    /// best-effort reject reply, then abort the asking session
    /// so the tool cannot proceed.
    async fn deny_unidentifiable_permission(&self, session_id: &str) {
        let _ = self
            .http()
            .request(
                "POST",
                "/permission//reply",
                Some(json!({ "reply": "reject" })),
                Some(Duration::from_secs(5)),
            )
            .await;
        let _ = self
            .http()
            .request(
                "POST",
                &session_path(session_id, "/abort"),
                None,
                Some(Duration::from_secs(5)),
            )
            .await;
    }

    /// Classify one bus event for the first-progress /
    /// retry-stall deadline (see [`FIRST_PROGRESS_TIMEOUT`]).
    /// Only own-session and admitted-child events count at
    /// all: the serve is shared, and a foreign session's
    /// activity must not keep this turn's deadline disarmed.
    fn classify_progress(&self, event: &OpenCodeEvent, own_id: &str) -> Progress {
        if event.event_type == "session.created" {
            // An admitted child means the model acted (spawned
            // a subagent); a foreign creation is not progress.
            let info = event.properties.get("info");
            let child_id = info.and_then(|i| i.get("id")).and_then(|v| v.as_str());
            let parent_id = info
                .and_then(|i| i.get("parentID"))
                .and_then(|v| v.as_str());
            let admitted = matches!(child_id, Some(id) if !id.is_empty() && id.len() <= MAX_CHILD_ID_BYTES)
                && matches!(parent_id, Some(parent) if parent == own_id
                    || self.children.lock().unwrap().contains_key(parent));
            return if admitted {
                Progress::Meaningful
            } else {
                Progress::None
            };
        }
        let is_own = event.session_id.as_deref() == Some(own_id);
        let is_child = event
            .session_id
            .as_deref()
            .is_some_and(|id| self.children.lock().unwrap().contains_key(id));
        if !is_own && !is_child {
            return Progress::None;
        }
        match event.event_type.as_str() {
            // Surfaced/auto-replied and waiting on a human or
            // the tool: progress, and the wait is not capped.
            "permission.asked" => Progress::Meaningful,
            "session.status" => {
                let status = event.properties.get("status");
                let status_type = status.and_then(|v| {
                    v.get("type")
                        .and_then(|t| t.as_str())
                        .or_else(|| v.as_str())
                });
                if status_type == Some("retry") {
                    // Serve is retrying the upstream call
                    // (the unauthenticated shape: retry status
                    // carrying the 401, no session.error, POST
                    // /message never returns). Start the stall
                    // watch; keep the bounded/redacted detail
                    // for the eventual error.
                    Progress::Stalled(status.and_then(http_error_excerpt))
                } else {
                    // busy/idle: emitted before the upstream
                    // call answers, so not progress.
                    Progress::None
                }
            }
            "message.part.delta" | "message.part.updated" => {
                let part = event.properties.get("part");
                match part.and_then(|v| v.get("type")).and_then(|v| v.as_str()) {
                    Some("tool") => Progress::Meaningful,
                    Some("retry") => Progress::Stalled(
                        part.and_then(|v| v.get("error"))
                            .and_then(|error| message_error(&json!({ "info": { "error": error } })))
                            .or_else(|| part.and_then(http_error_excerpt)),
                    ),
                    Some("text") | Some("reasoning") => {
                        let has_text = part
                            .and_then(|v| v.get("text"))
                            .and_then(|v| v.as_str())
                            .is_some_and(|text| !text.is_empty());
                        // Updated events also carry the user
                        // echo part; only assistant parts (delta
                        // events, admitted-child parts, or a
                        // known assistant message) are progress.
                        let is_assistant = is_child
                            || event.event_type == "message.part.delta"
                            || part
                                .and_then(|v| v.get("messageID"))
                                .and_then(|v| v.as_str())
                                .is_some_and(|id| {
                                    self.assistant_messages.lock().unwrap().contains(id)
                                });
                        if has_text && is_assistant {
                            Progress::Meaningful
                        } else {
                            Progress::None
                        }
                    }
                    // step-start/snapshot/patch/agent parts are
                    // emitted around the upstream call, not by
                    // it answering.
                    _ => Progress::None,
                }
            }
            "message.updated" => {
                let info = event.properties.get("info");
                if info.and_then(|v| v.get("role")).and_then(|v| v.as_str()) != Some("assistant") {
                    return Progress::None;
                }
                if let Some(error) = info.and_then(|v| v.get("error")).filter(|e| !e.is_null()) {
                    return Progress::Stalled(message_error(
                        &json!({ "info": { "error": error } }),
                    ));
                }
                // The empty assistant placeholder is created
                // before the upstream call; only carried text
                // is progress.
                let has_text = info
                    .and_then(|v| v.get("parts"))
                    .and_then(|v| v.as_array())
                    .is_some_and(|parts| {
                        parts.iter().any(|part| {
                            part.get("type").and_then(|v| v.as_str()) == Some("text")
                                && part
                                    .get("text")
                                    .and_then(|v| v.as_str())
                                    .is_some_and(|text| !text.is_empty())
                        })
                    });
                if has_text {
                    Progress::Meaningful
                } else {
                    Progress::None
                }
            }
            _ => Progress::None,
        }
    }

    /// Map one bus event to core events, accumulating assistant text.
    /// Returns true when the turn is over (`session.idle` for this
    /// session).
    async fn map_child_event(
        &self,
        event: &OpenCodeEvent,
        child_id: &str,
        turn_id: &str,
        events: &AgentEventSink,
    ) -> bool {
        let (parent_subagent, title, _) = self
            .children
            .lock()
            .unwrap()
            .get(child_id)
            .cloned()
            .unwrap_or((None, None, false));
        let descriptor = |status: &str| AgentStreamEvent::ProviderSubagent {
            provider: self.provider_id.clone(),
            event: serde_json::json!({
                "kind": "descriptor",
                "descriptor": {
                    "id": child_id,
                    "parentSubagentId": parent_subagent,
                    "provider": self.provider_id,
                    "title": title,
                    "status": status,
                },
            }),
        };
        match event.event_type.as_str() {
            "session.idle" => {
                if let Some(entry) = self.children.lock().unwrap().get_mut(child_id) {
                    entry.2 = true;
                }
                let _ = events.send(descriptor("completed"));
            }
            "session.error" => {
                if let Some(entry) = self.children.lock().unwrap().get_mut(child_id) {
                    entry.2 = true;
                }
                let _ = events.send(descriptor("failed"));
            }
            "permission.asked" => {
                // Surface instead of dropping: a child permission
                // nobody sees would hang the parent turn.
                let request_id = event
                    .properties
                    .get("id")
                    .and_then(|v| v.as_str())
                    .or_else(|| event.properties.get("requestID").and_then(|v| v.as_str()))
                    .unwrap_or("")
                    .to_string();
                if request_id.is_empty() || request_id.len() > MAX_TRACKED_ID_BYTES {
                    self.deny_unidentifiable_permission(child_id).await;
                } else {
                    let request = AgentPermissionRequest {
                        id: request_id,
                        provider: self.provider_id.clone(),
                        name: crate::common::bound_permission_field(
                            event
                                .properties
                                .get("permission")
                                .and_then(|v| v.as_str())
                                .unwrap_or("tool"),
                        ),
                        kind: "tool".into(),
                        title: None,
                        description: None,
                        input: None,
                        detail: None,
                    };
                    self.admit_permission(request, turn_id, events).await;
                }
            }
            "message.part.updated" | "message.part.delta" => {
                let part = event.properties.get("part");
                if part.and_then(|p| p.get("type")).and_then(|v| v.as_str()) == Some("text") {
                    if let Some(text) = part.and_then(|p| p.get("text")).and_then(|v| v.as_str()) {
                        let part_id = part
                            .and_then(|p| p.get("id"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        let suffix = {
                            let mut seen = self.part_seen.lock().unwrap();
                            cumulative_suffix(&mut seen, &part_id, text)
                        };
                        if let Some(suffix) = suffix {
                            let _ = events.send(AgentStreamEvent::ProviderSubagent {
                                provider: self.provider_id.clone(),
                                event: serde_json::json!({
                                    "kind": "timeline",
                                    "subagentId": child_id,
                                    "item": {
                                        "kind": "assistant_message",
                                        "messageId": part_id,
                                        "text": suffix,
                                    },
                                }),
                            });
                        }
                    }
                }
            }
            _ => {}
        }
        false
    }

    async fn map_event(
        &self,
        event: &OpenCodeEvent,
        turn_id: &str,
        events: &AgentEventSink,
        final_text: &mut String,
    ) -> bool {
        // Child-session admission (schema captured from serve
        // 1.19.6 `/doc`: `session.created` properties
        // `{sessionID, info: Session}` with `info.parentID`).
        if event.event_type == "session.created" {
            if let Some(info) = event.properties.get("info") {
                let child_id = info.get("id").and_then(|v| v.as_str()).unwrap_or("");
                let parent_id = info.get("parentID").and_then(|v| v.as_str());
                let parent_subagent = match parent_id {
                    Some(p) if p == self.session_id() => Some(None),
                    Some(p) if self.children.lock().unwrap().contains_key(p) => {
                        Some(Some(p.to_string()))
                    }
                    _ => None,
                };
                if let (Some(parent_subagent), false) = (parent_subagent, child_id.is_empty()) {
                    if child_id.len() > MAX_CHILD_ID_BYTES {
                        return false;
                    }
                    let title = info.get("title").and_then(|v| v.as_str()).map(|t| {
                        let mut end = t.len().min(MAX_CHILD_TITLE_BYTES);
                        while !t.is_char_boundary(end) {
                            end -= 1;
                        }
                        t[..end].to_string()
                    });
                    {
                        let mut children = self.children.lock().unwrap();
                        if !children.contains_key(child_id) && children.len() >= MAX_CHILD_SESSIONS
                        {
                            children.retain(|_, (_, _, terminal)| !*terminal);
                            if children.len() >= MAX_CHILD_SESSIONS {
                                return false;
                            }
                        }
                        children.insert(
                            child_id.to_string(),
                            (parent_subagent.clone(), title.clone(), false),
                        );
                    }
                    let _ = events.send(AgentStreamEvent::ProviderSubagent {
                        provider: self.provider_id.clone(),
                        event: serde_json::json!({
                            "kind": "descriptor",
                            "descriptor": {
                                "id": child_id,
                                "parentSubagentId": parent_subagent,
                                "provider": self.provider_id,
                                "title": title,
                                "status": "running",
                            },
                        }),
                    });
                }
            }
            return false;
        }
        let own_id = self.session_id();
        let is_own = event.session_id.as_deref() == Some(own_id.as_str());
        let child_id = event
            .session_id
            .as_deref()
            .filter(|id| self.children.lock().unwrap().contains_key(*id))
            .map(str::to_string);
        if !is_own && child_id.is_none() {
            if matches!(
                event.event_type.as_str(),
                "server.connected" | "server.heartbeat"
            ) {
                // fall through
            } else {
                return false;
            }
        }
        if let Some(child_id) = child_id {
            return self
                .map_child_event(event, &child_id, turn_id, events)
                .await;
        }
        match event.event_type.as_str() {
            "message.part.delta" | "message.part.updated" => {
                let part = event.properties.get("part");
                let part_type = part.and_then(|p| p.get("type")).and_then(|v| v.as_str());
                match part_type {
                    Some("text") | Some("reasoning") => {
                        // Real serve (1.19.6) emits no part.delta
                        // events: message.part.updated carries the
                        // whole part text so far, for user parts
                        // too. Stream only the unseen suffix of
                        // assistant-message parts.
                        // Delta events only fire for assistant
                        // streaming; updated events need the
                        // assistant-message check (user parts too).
                        let is_assistant = event.event_type == "message.part.delta"
                            || part
                                .and_then(|p| p.get("messageID"))
                                .and_then(|v| v.as_str())
                                .map(|id| self.assistant_messages.lock().unwrap().contains(id))
                                .unwrap_or(false);
                        if is_assistant {
                            if let Some(text) =
                                part.and_then(|p| p.get("text")).and_then(|v| v.as_str())
                            {
                                let part_id = part
                                    .and_then(|p| p.get("id"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let suffix = {
                                    let mut seen = self.part_seen.lock().unwrap();
                                    cumulative_suffix(&mut seen, &part_id, text)
                                };
                                if let Some(suffix) = suffix {
                                    if part_type == Some("text") {
                                        agents_core::push_bounded_final_text(final_text, &suffix);
                                        let _ = events.send(self.timeline_event(
                                            turn_id,
                                            agents_core::TimelineKind::AssistantMessage {
                                                message_id: if part_id.is_empty() {
                                                    format!("{turn_id}-msg")
                                                } else {
                                                    part_id
                                                },
                                                text: suffix,
                                            },
                                        ));
                                    } else {
                                        let _ = events.send(self.timeline_event(
                                            turn_id,
                                            agents_core::TimelineKind::Reasoning { text: suffix },
                                        ));
                                    }
                                }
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
                if let Some(info) = event.properties.get("info") {
                    if info.get("role").and_then(|v| v.as_str()) == Some("assistant") {
                        if let Some(id) = info.get("id").and_then(|v| v.as_str()) {
                            if id.len() <= MAX_TRACKED_ID_BYTES {
                                let mut messages = self.assistant_messages.lock().unwrap();
                                if messages.len() < MAX_TRACKED_MESSAGES || messages.contains(id) {
                                    messages.insert(id.to_string());
                                }
                            }
                        }
                    }
                }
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
                                    agents_core::push_bounded_final_text(final_text, text);
                                }
                            }
                        }
                    }
                }
                false
            }
            "permission.asked" => {
                let request_id = event
                    .properties
                    .get("id")
                    .and_then(|v| v.as_str())
                    .or_else(|| event.properties.get("requestID").and_then(|v| v.as_str()))
                    .unwrap_or("")
                    .to_string();
                if !request_id.is_empty() && request_id.len() <= MAX_TRACKED_ID_BYTES {
                    let name = crate::common::bound_permission_field(
                        event
                            .properties
                            .get("permission")
                            .and_then(|v| v.as_str())
                            .unwrap_or("tool"),
                    );
                    let request = AgentPermissionRequest {
                        id: request_id,
                        provider: self.provider_id.clone(),
                        name,
                        kind: "tool".into(),
                        title: None,
                        description: None,
                        input: None,
                        detail: None,
                    };
                    self.admit_permission(request, turn_id, events).await;
                } else {
                    let session_id = self.session_id();
                    self.deny_unidentifiable_permission(&session_id).await;
                }
                false
            }
            "session.idle" => true,
            "session.status" => {
                event
                    .properties
                    .get("status")
                    .and_then(|s| s.get("type"))
                    .and_then(|v| v.as_str())
                    == Some("idle")
                    && !final_text.is_empty()
            }
            "session.error" => false,
            _ => false,
        }
    }
}

#[async_trait]
impl AgentSession for OpenCodeSession {
    fn provider(&self) -> &str {
        &self.provider_id
    }

    fn id(&self) -> Option<String> {
        Some(self.session_id())
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        opencode_caps()
    }

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is closed",
            ));
        }
        // Claim the turn slot before resetting shared flags or
        // clearing per-turn tracking: a concurrent run errors
        // without disturbing the turn in flight. The guard
        // releases on every exit (manual clears below stay as
        // belt-and-braces for the reader task lifetime).
        let interrupt_epoch = self.interrupt_epoch.capture();
        let _turn_claim = crate::common::claim_turn(&self.active, &self.provider_id, "OpenCode")?;
        // Steer gate: setup until the prompt dispatch below;
        // guard returns it to idle on every exit.
        let _steer_turn = self.steer_gate.begin_setup();
        self.cancelled.store(false, Ordering::SeqCst);
        // Respawn a dead serve before the turn instead of
        // failing on the stale endpoint (and every later turn).
        if let Err(e) = self.ensure_server_alive().await {
            self.dead.store(true, Ordering::SeqCst);
            return Err(e);
        }
        // Resolve the prompt body (and its model) before the
        // turn starts: an unresolvable/malformed model fails
        // the turn explicitly here instead of running the
        // serve default under the requested stamp.
        let model = self.model.lock().unwrap().clone();
        let mode = self.mode.lock().unwrap().clone();
        let body = self
            .prompt_body_resolved(
                prompt,
                model.as_deref(),
                Some(&mode),
                self.provider_options.as_ref(),
            )
            .await?;
        // Per-turn part/message tracking must not leak across
        // turns (stale ids suppress or mis-slice new text).
        self.part_seen.lock().unwrap().clear();
        self.assistant_messages.lock().unwrap().clear();
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id(&self.provider_id, turn_no);
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.provider_id.clone(),
            turn_id: Some(turn_id.clone()),
        });
        // Open the SSE stream BEFORE sending the prompt (early events
        // are otherwise lost). A reader task owns the stream:
        // polling next_event() with a timeout in select! is not
        // cancel-safe and loses buffered bytes.
        // Bounded open: a server that accepts TCP but never
        // answers /event hung the turn before it started (and
        // left `active` set). Stall/total-turn deadlines are a
        // policy value with no documented precedent — not
        // invented here; interrupt/close remain the escape.
        let mut stream = match timeout(DEFAULT_TIMEOUT, self.http().event_stream()).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(e)) => {
                self.dead.store(true, Ordering::SeqCst);
                self.active.store(false, Ordering::SeqCst);
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.provider_id.clone(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                return Err(e);
            }
            Err(_) => {
                self.active.store(false, Ordering::SeqCst);
                let e = AgentsError::provider(&self.provider_id, "event stream open timed out");
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.provider_id.clone(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                return Err(e);
            }
        };
        // Bounded: awaiting space backpressures the SSE socket
        // instead of accumulating events while the turn loop is
        // busy mapping/recording the previous ones.
        let (event_tx, mut event_rx) =
            crate::transport_channel::transport_incoming_channel::<Result<Option<OpenCodeEvent>>>();
        let reader = tokio::spawn(async move {
            loop {
                match stream.next_event().await {
                    Ok(Some(event)) => {
                        // Charged on the serialized payload: that
                        // is what the queued event pins.
                        let bytes = event.event_type.len()
                            + agents_core::serialized_len_capped(
                                &event.properties,
                                crate::TRANSPORT_INCOMING_BYTES_BUDGET,
                            );
                        if event_tx.send(Ok(Some(event)), bytes).await.is_err() {
                            break;
                        }
                    }
                    other => {
                        let _ = event_tx.send(other, 0).await;
                        break;
                    }
                }
            }
        });
        let session_id = self.session_id();
        let http = self.http();
        // Abandon guard owns the reader from here: aborting
        // this future must not detach it or leave the session
        // reusable behind a live serve turn (see guard docs).
        let mut run_guard = OpenCodeRunGuard {
            reader: Some(reader),
            armed: true,
            cancelled: self.cancelled.clone(),
            closed: self.closed.clone(),
            dead: self.dead.clone(),
            pending_permissions: self.pending_permissions.clone(),
            http: http.clone(),
            session_id: session_id.clone(),
            server: self.server.clone(),
        };
        // Interrupt landed during setup (claim /
        // ensure-server-alive / prompt-body resolve /
        // event-stream open): settle canceled before the
        // prompt POST is ever polled, instead of posting
        // the prompt and aborting the turn it started.
        if self.interrupt_epoch.changed_since(interrupt_epoch) {
            run_guard.abort_reader();
            self.active.store(false, Ordering::SeqCst);
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider_id.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            let result = Ok(AgentRunResult {
                session_id: session_id.clone(),
                final_text: String::new(),
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
            run_guard.disarm();
            return result;
        }
        // The blocking /message call runs in the background while the
        // SSE stream is drained on this task.
        // Prompt dispatch starts here: steers may enter.
        self.steer_gate.mark_active();
        let message_path = session_path(&session_id, "/message");
        let message_fut = http.request("POST", &message_path, Some(body), None);
        tokio::pin!(message_fut);
        let mut final_text = String::new();
        let mut usage: Option<AgentUsage> = None;
        let mut outcome: Result<()> = Ok(());
        let prompt_sent_at = tokio::time::Instant::now();
        let mut saw_progress = false;
        // First retry/error report since the last meaningful
        // progress, and its bounded detail. The deadline runs
        // from the prompt until first progress, then only
        // while a retry/error report is outstanding: busy and
        // retry re-emissions never push it out, so an upstream
        // 401 serve retries internally (POST /message has no
        // timeout of its own) still fails bounded.
        let mut stall_since: Option<tokio::time::Instant> = None;
        let mut stall_detail: Option<String> = None;
        loop {
            if self.cancelled.load(Ordering::SeqCst) {
                self.abort_turn_bounded(&session_id).await;
                outcome = Err(AgentsError::provider(&self.provider_id, "turn interrupted"));
                break;
            }
            let deadline_since = if saw_progress {
                stall_since
            } else {
                Some(prompt_sent_at)
            };
            if deadline_since.is_some_and(|since| since.elapsed() >= self.first_progress_timeout) {
                self.abort_turn_bounded(&session_id).await;
                self.dead.store(true, Ordering::SeqCst);
                let missing = self
                    .server
                    .as_ref()
                    .map(|server| server.missing_env_names())
                    .unwrap_or_default();
                let detail = no_progress_detail(stall_detail.as_deref(), &missing);
                outcome = Err(AgentsError::provider(
                    &self.provider_id,
                    if saw_progress {
                        format!(
                            "no progress from OpenCode server within {}s after it reported a retry/error; aborting (check provider authentication/configuration){detail}",
                            self.first_progress_timeout.as_secs()
                        )
                    } else {
                        format!(
                            "no progress from OpenCode server within {}s of sending the prompt; aborting (check provider authentication/configuration){detail}",
                            self.first_progress_timeout.as_secs()
                        )
                    },
                ));
                break;
            }
            tokio::select! {
                next = timeout(Duration::from_millis(100), event_rx.recv()) => {
                    let next = match next {
                        Ok(Some(next)) => next,
                        Ok(None) => Ok(None),
                        Err(_) => continue, // tick: re-check cancel flag
                    };
                    match next {
                        Ok(Some(event)) => {
                            match self.classify_progress(&event, &session_id) {
                                Progress::Meaningful => {
                                    saw_progress = true;
                                    stall_since = None;
                                    stall_detail = None;
                                }
                                Progress::Stalled(detail) => {
                                    if stall_since.is_none() {
                                        stall_since = Some(tokio::time::Instant::now());
                                    }
                                    if detail.is_some() {
                                        stall_detail = detail;
                                    }
                                }
                                Progress::None => {}
                            }
                            if event.event_type == "session.error"
                                && event.session_id.as_deref() == Some(session_id.as_str())
                            {
                                outcome = Err(AgentsError::provider(
                                    &self.provider_id,
                                    session_error_message(&event.properties),
                                ));
                                break;
                            }
                            if self.map_event(&event, &turn_id, events, &mut final_text).await {
                                break;
                            }
                        }
                        Ok(None) => {
                            self.dead.store(true, Ordering::SeqCst);
                            outcome = Err(AgentsError::provider(
                                &self.provider_id,
                                format!(
                                    "event stream ended mid-turn{}",
                                    self.server
                                        .as_ref()
                                        .map(|server| server.stderr_suffix())
                                        .unwrap_or_default()
                                ),
                            ));
                            break;
                        }
                        Err(e) => {
                            self.dead.store(true, Ordering::SeqCst);
                            if is_parse_refusal(&e) {
                                // Dense SSE payload refused:
                                // kill the serve group like an
                                // oversize block; next turn
                                // respawns instead of reusing a
                                // serve emitting unadmitted
                                // expansion. (Fixed/operator
                                // servers are not ours to kill.)
                                if let Some(server) = &self.server {
                                    server.kill_child().await;
                                }
                            }
                            outcome = Err(e);
                            break;
                        }
                    }
                }
                result = &mut message_fut => {
                    match result {
                        Ok((status, value, _parse_guard)) => {
                            if !(200..300).contains(&status) {
                                outcome = Err(AgentsError::provider(
                                    &self.provider_id,
                                    http_status_error(
                                        "POST /session/:id/message",
                                        status,
                                        &value,
                                    ),
                                ));
                                break;
                            }
                            usage = usage_from_message(&value);
                            if let Some(message) = message_error(&value) {
                                outcome =
                                    Err(AgentsError::provider(&self.provider_id, message));
                                break;
                            }
                            // The blocking call returns the final message;
                            // take its text parts when the stream gave none.
                            if final_text.is_empty() {
                                if let Some(parts) = value.get("parts").and_then(|p| p.as_array()) {
                                    for part in parts {
                                        if part.get("type").and_then(|v| v.as_str()) == Some("text") {
                                            if let Some(text) = part.get("text").and_then(|v| v.as_str()) {
                                                agents_core::push_bounded_final_text(&mut final_text, text);
                                            }
                                        }
                                    }
                                }
                                // The response can beat the SSE
                                // part.updated events; emit the
                                // timeline item here or the turn
                                // looks empty to consumers.
                                if !final_text.is_empty() {
                                    let _ = events.send(self.timeline_event(
                                        &turn_id,
                                        agents_core::TimelineKind::AssistantMessage {
                                            message_id: format!("{turn_id}-msg"),
                                            text: final_text.clone(),
                                        },
                                    ));
                                }
                            }
                        }
                        Err(e) => {
                            // Connection-level failure of the
                            // blocking message call: server gone.
                            // A parse refusal kills the serve
                            // group the same way (see SSE arm).
                            self.dead.store(true, Ordering::SeqCst);
                            if is_parse_refusal(&e) {
                                if let Some(server) = &self.server {
                                    server.kill_child().await;
                                }
                            }
                            outcome = Err(e);
                            break;
                        }
                    }
                    break;
                }
            }
        }
        // Reader would otherwise leak blocked in next_event on
        // a silent stream after cancel/idle exits.
        run_guard.abort_reader();
        // Settle flip through the gate: an in-flight steer
        // wire finishes first, later steers refuse instead
        // of queueing into a turn nobody streams.
        self.steer_gate.begin_closing().await;
        self.active.store(false, Ordering::SeqCst);
        // Turn over: stale pending permissions clear (rejected
        // best-effort) so they cannot veto idle collection or
        // be answered into a later turn.
        let stale: Vec<AgentPermissionRequest> =
            self.pending_permissions.lock().unwrap().drain(..).collect();
        // One aggregate deadline for the batch: 64 stale
        // requests against a wedged serve must not delay turn
        // settlement by 64 x the per-request timeout.
        let reject_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        for request in stale {
            let remaining = reject_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let path = format!(
                "/permission/{}/reply",
                agents_js::js_text::encode_uri_component(&request.id)
            );
            let _ = self
                .http()
                .request(
                    "POST",
                    &path,
                    Some(json!({ "reply": "reject" })),
                    Some(remaining),
                )
                .await;
        }
        let result = if self.cancelled.load(Ordering::SeqCst) && outcome.is_err() {
            // Interrupt settles canceled, not as a provider error.
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider_id.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            Ok(AgentRunResult {
                session_id: session_id.clone(),
                final_text,
                usage,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            })
        } else {
            match outcome {
                Ok(()) => {
                    let _ = events.send(AgentStreamEvent::TurnCompleted {
                        provider: self.provider_id.clone(),
                        usage: usage.clone(),
                        turn_id: Some(turn_id),
                        metrics: None,
                    });
                    Ok(AgentRunResult {
                        session_id: session_id.clone(),
                        final_text,
                        usage,
                        timeline_count: 0,
                        canceled: false,
                        error: None,
                        code: None,
                    })
                }
                Err(e) => {
                    let _ = events.send(AgentStreamEvent::TurnFailed {
                        provider: self.provider_id.clone(),
                        error: e.to_string(),
                        code: None,
                        turn_id: Some(turn_id),
                    });
                    Err(e)
                }
            }
        };
        // Settled normally: the abandon guard must not mark
        // the session dead or send a serve abort.
        run_guard.disarm();
        result
    }

    async fn steer_active_turn(&self, prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        // Gate check + wire under one hold: idle/setup/
        // closing refuse without touching the wire (a
        // prompt_async on an idle session starts a turn
        // nobody streams; during setup it would queue
        // ahead of the prompt; while closing its idle
        // could settle the next turn). Cancelled/closed/
        // dead refuse under the same hold.
        let Some(_gate) = self.steer_gate.lock_active().await else {
            return Ok(false);
        };
        if self.cancelled.load(Ordering::SeqCst)
            || self.closed.load(Ordering::SeqCst)
            || self.dead.load(Ordering::SeqCst)
        {
            return Ok(false);
        }
        // Queue a follow-up via prompt_async; the SSE stream picks it up.
        match self
            .http()
            .request(
                "POST",
                &session_path(&self.session_id(), "/prompt_async"),
                Some({
                    let model = self.model.lock().unwrap().clone();
                    let mode = self.mode.lock().unwrap().clone();
                    // An unresolvable/malformed model errors
                    // explicitly instead of steering the serve
                    // default under the requested stamp (or
                    // queueing into a turn that fails the same
                    // way); only wire failures return `false`.
                    self.prompt_body_resolved(
                        prompt,
                        model.as_deref(),
                        Some(&mode),
                        self.provider_options.as_ref(),
                    )
                    .await?
                }),
                Some(DEFAULT_TIMEOUT),
            )
            .await
        {
            Ok((status, _, _)) if (200..300).contains(&status) => Ok(true),
            _ => Ok(false),
        }
    }

    async fn interrupt(&self) -> Result<()> {
        self.steer_gate.close();
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        if self.active.load(Ordering::SeqCst) {
            self.abort_turn_bounded(&self.session_id()).await;
        }
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.steer_gate.close();
        self.closed.store(true, Ordering::SeqCst);
        // Unblock a run waiting on a silent event stream; if a
        // turn is active, abort it bounded (reaping a wedged
        // serve child) instead of leaving it running unseen.
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        if self.active.load(Ordering::SeqCst) {
            self.abort_turn_bounded(&self.session_id()).await;
        }
        Ok(())
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        Ok(crate::common::runtime_info(
            self.provider_id.clone(),
            Some(self.session_id()),
            self.model.lock().unwrap().clone(),
            None,
            Some(self.mode.lock().unwrap().clone()),
        ))
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(self.modes.clone())
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some(self.mode.lock().unwrap().clone()))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        crate::common::validate_mode(&self.provider_id, &self.modes, Some(mode_id))?;
        // `agent` wins over the mode's serve agent in
        // every prompt body: a selection it would undo
        // refuses before the stamp moves or (for
        // `full-access`) pending permissions auto-reply
        // under a mode the session does not run.
        crate::common::validate_set_mode_overrides(
            &self.provider_id,
            "opencode",
            mode_id,
            self.provider_options.as_ref(),
        )?;
        *self.mode.lock().unwrap() = mode_id.to_string();
        if mode_id == "full-access" {
            // Unblock a turn already waiting on surfaced
            // permissions; a failed reply re-queues its request
            // so it stays answerable instead of vanishing. The
            // guard holds the unreplied remainder (front = the
            // in-flight reply) so aborting this future
            // re-queues it instead of losing every request the
            // drain took.
            let mut guard =
                crate::common::PermissionRequeueGuard::drain(self.pending_permissions.clone());
            while let Some(request) = guard.front().cloned() {
                let replied = self.reply_permission_once(&request.id).await;
                guard.pop_front();
                if !replied {
                    let mut pending = self.pending_permissions.lock().unwrap();
                    if !pending.iter().any(|r| r.id == request.id) {
                        pending.push(request);
                    }
                }
            }
        }
        Ok(())
    }

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        // Model rides the prompt body, so the next turn
        // picks this up live. Clear returns to the catalog
        // default, the same effective model create/resume
        // with no model stamps — never bare `None` past a
        // configured default serve would not pick. The
        // effective model must resolve first (bare ids
        // against the serve providers, malformed rejects):
        // a failed selection leaves the current model and
        // stamp untouched instead of stamping a model the
        // next turn would silently omit for the serve
        // default.
        let effective = model_id
            .map(str::to_string)
            .or_else(|| self.default_model.clone());
        resolve_model_body(
            &self.provider_id,
            &self.http(),
            effective.as_deref(),
            Some(&self.resolved_model_body),
        )
        .await?;
        *self.model.lock().unwrap() = effective;
        Ok(())
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest> {
        self.pending_permissions.lock().unwrap().clone()
    }

    /// Idle-collection veto from the signals this session
    /// already tracks (docs/agent-lifecycle.md): an active
    /// execution (the turn loop runs until `session.idle`) or
    /// a pending permission retains the runtime. Admitted
    /// child sessions alone do not veto — they are history
    /// once the execution settles.
    fn is_dead(&self) -> bool {
        // Closed is dead for reuse even when serve is healthy:
        // run refuses a closed session, so the orchestrator
        // must evict/resume instead of handing it back.
        self.dead.load(Ordering::SeqCst) || self.closed.load(Ordering::SeqCst)
    }

    fn is_turn_active(&self) -> bool {
        self.active.load(Ordering::SeqCst)
    }

    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(!self.active.load(Ordering::SeqCst)
            && self.pending_permissions.lock().unwrap().is_empty())
    }

    async fn respond_to_permission(
        &self,
        request_id: &str,
        response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        // Validate BEFORE the reply (and before the pending
        // entry below is removed): `selectedActionId` names
        // no OpenCode permission action, so it refuses with
        // the request still answerable instead of being acked
        // and dropped. A deny `message` IS deliverable: the
        // serve reply body is `{ reply, message? }`, where
        // `message` is the reject feedback the model sees, so
        // it rides on the wire below.
        let (approve, selected, message) = crate::common::permission_response_fields(&response);
        if selected.is_some() {
            return Err(crate::common::undeliverable_permission_field(
                &self.provider_id,
                "selectedActionId",
            ));
        }
        let mut body = json!({ "reply": if approve { "once" } else { "reject" } });
        if let Some(message) = message {
            body["message"] = json!(message);
        }
        let path = format!(
            "/permission/{}/reply",
            agents_js::js_text::encode_uri_component(request_id)
        );
        let (status, value, _parse_guard) = self
            .http()
            .request("POST", &path, Some(body), Some(DEFAULT_TIMEOUT))
            .await?;
        if !(200..300).contains(&status) {
            return Err(AgentsError::provider(
                &self.provider_id,
                http_status_error("permission reply", status, &value),
            ));
        }
        self.pending_permissions
            .lock()
            .unwrap()
            .retain(|r| r.id != request_id);
        Ok(None)
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        Some(crate::common::persistence_handle(
            self.provider_id.clone(),
            self.session_id(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn clear_model_returns_to_catalog_default() {
        // Model rides the prompt body: live clear stamps
        // the catalog default the next turn carries,
        // matching create/resume with no model; no catalog
        // default clears to the serve default (None).
        let mut session = test_session(1, "build", false);
        session.default_model = Some("xxx".into());
        // Create/resume seed the bare-default resolution, so
        // the live clear revalidates from cache, not the wire.
        session.resolved_model_body = Mutex::new(Some((
            "xxx".into(),
            json!({ "providerID": "ultra", "modelID": "xxx" }),
        )));
        *session.model.lock().unwrap() = Some("yyy".into());
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        session.default_model = None;
        session.set_model(None).await.unwrap();
        assert_eq!(session.get_runtime_info().await.unwrap().model, None);
    }

    #[tokio::test]
    async fn can_stop_vetoes_active_execution_and_pending_permission() {
        let session = OpenCodeSession {
            provider_id: "opencode".into(),
            modes: crate::cli::builtin_modes("opencode"),
            session_id: Mutex::new("ses_1".into()),
            http: Mutex::new(OpenCodeHttp::new("127.0.0.1", 1)),
            server: None,
            cwd: "/tmp".into(),
            cancelled: Arc::new(AtomicBool::new(false)),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            dead: Arc::new(AtomicBool::new(false)),
            active: AtomicBool::new(false),
            steer_gate: crate::common::SteerGate::new(),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(None),
            default_model: None,
            mode: Mutex::new("build".into()),
            provider_options: None,
            system_prompt: None,
            pending_permissions: Arc::new(Mutex::new(Vec::new())),
            assistant_messages: Mutex::new(std::collections::HashSet::new()),
            part_seen: Mutex::new(PartTracker::default()),
            children: Mutex::new(HashMap::new()),
            first_progress_timeout: FIRST_PROGRESS_TIMEOUT,
            resolved_model_body: Mutex::new(None),
        };
        assert!(session.can_stop_runtime().await.unwrap());
        session.active.store(true, Ordering::SeqCst);
        assert!(!session.can_stop_runtime().await.unwrap());
        session.active.store(false, Ordering::SeqCst);
        session
            .pending_permissions
            .lock()
            .unwrap()
            .push(AgentPermissionRequest {
                id: std::borrow::Cow::Borrowed("perm-1").into(),
                provider: "opencode".into(),
                name: "Bash".into(),
                kind: "tool".into(),
                title: None,
                description: None,
                input: None,
                detail: None,
            });
        assert!(!session.can_stop_runtime().await.unwrap());
    }
    #[tokio::test]
    async fn empty_id_permission_is_denied_not_dropped() {
        // permission.asked with no id cannot be surfaced or
        // answered by id; dropping it hangs the turn. It must
        // be denied (reject attempt + session abort).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let paths = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let paths_task = paths.clone();
        tokio::spawn(async move {
            for _ in 0..2 {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = [0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let text = String::from_utf8_lossy(&buf[..n]).to_string();
                    if let Some(path) = text.split_whitespace().nth(1) {
                        paths_task.lock().unwrap().push(path.to_string());
                    }
                    let _ = socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                        .await;
                }
            }
        });
        let session = OpenCodeSession {
            provider_id: "opencode".into(),
            modes: crate::cli::builtin_modes("opencode"),
            session_id: Mutex::new("ses_1".into()),
            http: Mutex::new(OpenCodeHttp::new("127.0.0.1", port)),
            server: None,
            cwd: "/tmp".into(),
            cancelled: Arc::new(AtomicBool::new(false)),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            dead: Arc::new(AtomicBool::new(false)),
            active: AtomicBool::new(true),
            steer_gate: crate::common::SteerGate::new(),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(None),
            default_model: None,
            mode: Mutex::new("build".into()),
            provider_options: None,
            system_prompt: None,
            pending_permissions: Arc::new(Mutex::new(Vec::new())),
            assistant_messages: Mutex::new(std::collections::HashSet::new()),
            part_seen: Mutex::new(PartTracker::default()),
            children: Mutex::new(HashMap::new()),
            first_progress_timeout: FIRST_PROGRESS_TIMEOUT,
            resolved_model_body: Mutex::new(None),
        };
        let event = OpenCodeEvent {
            event_type: "permission.asked".into(),
            session_id: Some("ses_1".into()),
            properties: json!({ "sessionID": "ses_1", "permission": "bash" }),
            directory: None,
            guard: None,
        };
        let (tx, _rx) = agents_core::agent_event_channel();
        let mut final_text = String::new();
        session
            .map_event(&event, "turn-1", &tx, &mut final_text)
            .await;
        let paths = paths.lock().unwrap().clone();
        assert!(
            paths.iter().any(|p| p.contains("/abort")),
            "empty-id permission must abort (deny), paths: {paths:?}"
        );
        assert!(session.get_pending_permissions().is_empty());
    }

    /// Recording mock serve: every request line + body lands in
    /// the shared log; `status` is answered to all of them.
    async fn recording_server(status: u16) -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_task = log.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                // Sequential handling: a later sentinel
                // request is logged only after every earlier
                // connection, so negative wire assertions can
                // order on the sentinel instead of sleeping.
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                log_task
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf[..n]).to_string());
                let _ = socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {status} X\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                        )
                        .as_bytes(),
                    )
                    .await;
            }
        });
        (port, log)
    }

    fn test_session(port: u16, mode: &str, active: bool) -> OpenCodeSession {
        OpenCodeSession {
            provider_id: "opencode".into(),
            modes: crate::cli::builtin_modes("opencode"),
            session_id: Mutex::new("ses_1".into()),
            http: Mutex::new(OpenCodeHttp::new("127.0.0.1", port)),
            server: None,
            cwd: "/tmp".into(),
            cancelled: Arc::new(AtomicBool::new(false)),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            dead: Arc::new(AtomicBool::new(false)),
            active: AtomicBool::new(active),
            steer_gate: crate::common::SteerGate::new(),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(None),
            default_model: None,
            mode: Mutex::new(mode.into()),
            provider_options: None,
            system_prompt: None,
            pending_permissions: Arc::new(Mutex::new(Vec::new())),
            assistant_messages: Mutex::new(std::collections::HashSet::new()),
            part_seen: Mutex::new(PartTracker::default()),
            children: Mutex::new(HashMap::new()),
            first_progress_timeout: FIRST_PROGRESS_TIMEOUT,
            resolved_model_body: Mutex::new(None),
        }
    }

    fn permission_event(session_id: &str, id: &str) -> OpenCodeEvent {
        OpenCodeEvent {
            event_type: "permission.asked".into(),
            session_id: Some(session_id.into()),
            properties: json!({ "sessionID": session_id, "id": id, "permission": "bash" }),
            directory: None,
            guard: None,
        }
    }

    #[tokio::test]
    async fn set_mode_refuses_agent_override() {
        // `agent` wins over the mode's serve agent in
        // every prompt body, so a live selection it would
        // undo refuses naming the key instead of stamping
        // the requested mode — and a refused full-access
        // must not auto-reply pending permissions under a
        // mode the session does not run (isUnattended
        // would claim unattended while the custom agent
        // still asks). `agent: "build"` passes build and
        // full-access (both run the build agent); `null`
        // is unset.
        let mut session = test_session(1, "build", false);
        let options =
            |value: Value| -> HashMap<String, Value> { serde_json::from_value(value).unwrap() };
        session.provider_options = Some(options(json!({ "agent": "reviewer" })));
        session
            .pending_permissions
            .lock()
            .unwrap()
            .push(AgentPermissionRequest {
                id: std::borrow::Cow::Borrowed("perm-1").into(),
                provider: "opencode".into(),
                name: "Bash".into(),
                kind: "tool".into(),
                title: None,
                description: None,
                input: None,
                detail: None,
            });
        for mode in ["full-access", "plan", "build"] {
            let err = session.set_mode(mode).await.unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_))
                    && err.to_string().contains("providerOptions.agent"),
                "{mode}: {err:?}"
            );
        }
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("build")
        );
        assert_eq!(
            session.get_runtime_info().await.unwrap().mode_id.as_deref(),
            Some("build"),
            "runtime stamp unchanged on refusal"
        );
        assert_eq!(
            session.get_pending_permissions().len(),
            1,
            "refused full-access auto-replies nothing"
        );
        // Build agent: full-access passes (the pending
        // reply fails against the dead port and re-queues,
        // still answerable); plan refuses.
        session.provider_options = Some(options(json!({ "agent": "build" })));
        session.set_mode("full-access").await.unwrap();
        assert_eq!(session.get_pending_permissions().len(), 1);
        assert!(session.set_mode("plan").await.is_err());
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("full-access")
        );
        session.set_mode("build").await.unwrap();
        // Plan agent passes only plan; null passes anything.
        session.provider_options = Some(options(json!({ "agent": "plan" })));
        session.set_mode("plan").await.unwrap();
        assert!(session.set_mode("build").await.is_err());
        session.provider_options = Some(options(json!({ "agent": null })));
        session.set_mode("full-access").await.unwrap();
        // The offline client check agrees.
        let client = OpenCodeClient::for_server("127.0.0.1", 1);
        let overriding = options(json!({ "agent": "reviewer" }));
        assert!(client
            .validate_set_mode("full-access", Some(&overriding))
            .is_err());
        let build = options(json!({ "agent": "build" }));
        assert!(client
            .validate_set_mode("full-access", Some(&build))
            .is_ok());
    }

    #[tokio::test]
    async fn set_mode_full_access_abort_requeues_unreplied() {
        // Aborting set_mode while the first auto-reply hangs
        // used to lose every drained request (the in-flight
        // one and the rest), wedging the turn on asks nobody
        // can answer. The requeue guard restores them all.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let _ = socket.read(&mut buf).await;
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                });
            }
        });
        let session = Arc::new(test_session(port, "build", true));
        for id in ["perm-1", "perm-2"] {
            session
                .pending_permissions
                .lock()
                .unwrap()
                .push(AgentPermissionRequest {
                    id: id.into(),
                    provider: "opencode".into(),
                    name: "Bash".into(),
                    kind: "tool".into(),
                    title: None,
                    description: None,
                    input: None,
                    detail: None,
                });
        }
        let set_session = session.clone();
        let task = tokio::spawn(async move { set_session.set_mode("full-access").await });
        // set_mode drained the pending requests and is
        // parked on the hanging auto-reply.
        crate::wait_until(
            || session.get_pending_permissions().is_empty(),
            "set_mode never drained pending permissions",
        )
        .await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let ids: Vec<String> = session
            .get_pending_permissions()
            .iter()
            .map(|r| r.id.clone())
            .collect();
        assert_eq!(ids, ["perm-1", "perm-2"], "unreplied requests lost");
    }

    #[tokio::test]
    async fn full_access_auto_replies_once_build_surfaces() {
        let (port, log) = recording_server(200).await;
        let session = test_session(port, "full-access", true);
        session
            .children
            .lock()
            .unwrap()
            .insert("ses_child".into(), (None, None, false));
        let (tx, mut rx) = agents_core::agent_event_channel();
        let mut final_text = String::new();
        // Own + child asks auto-reply `once`: not stored, not surfaced.
        for (ses, id) in [("ses_1", "perm-1"), ("ses_child", "perm-2")] {
            session
                .map_event(&permission_event(ses, id), "turn-1", &tx, &mut final_text)
                .await;
        }
        assert!(session.get_pending_permissions().is_empty());
        assert!(rx.try_recv().is_err(), "full-access must not surface");
        let wire = log.lock().unwrap().join("\n");
        assert!(wire.contains("POST /permission/perm-1/reply"), "{wire}");
        assert!(wire.contains("POST /permission/perm-2/reply"), "{wire}");
        assert_eq!(wire.matches(r#"{"reply":"once"}"#).count(), 2, "{wire}");
        assert!(!wire.contains("always"), "never a persistent grant: {wire}");

        // Build surfaces instead: pending + event, no wire reply.
        session.set_mode("build").await.unwrap();
        session
            .map_event(
                &permission_event("ses_1", "perm-3"),
                "turn-1",
                &tx,
                &mut final_text,
            )
            .await;
        let pending = session.get_pending_permissions();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, "perm-3");
        match rx.try_recv() {
            Ok(AgentStreamEvent::PermissionRequested { request, .. }) => {
                assert_eq!(request.id, "perm-3");
            }
            other => panic!("build must surface the permission, got {other:?}"),
        }
        assert_eq!(log.lock().unwrap().len(), 2, "build sent a reply");

        // Unknown mode refuses, current mode unchanged (no
        // silent build agent under a stamped typo).
        let err = session.set_mode("paln").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err
                    .to_string()
                    .contains("unknown mode 'paln' for provider 'opencode'"),
            "{err:?}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("build")
        );

        // Switching to full-access answers the pending ask once.
        session.set_mode("full-access").await.unwrap();
        assert!(session.get_pending_permissions().is_empty());
        let wire = log.lock().unwrap().join("\n");
        assert!(wire.contains("POST /permission/perm-3/reply"), "{wire}");
        assert_eq!(wire.matches(r#"{"reply":"once"}"#).count(), 3, "{wire}");
    }

    #[tokio::test]
    async fn full_access_failed_auto_reply_surfaces_instead_of_dropping() {
        let (port, _log) = recording_server(500).await;
        let session = test_session(port, "full-access", true);
        let (tx, mut rx) = agents_core::agent_event_channel();
        let mut final_text = String::new();
        session
            .map_event(
                &permission_event("ses_1", "perm-9"),
                "turn-1",
                &tx,
                &mut final_text,
            )
            .await;
        assert_eq!(session.get_pending_permissions().len(), 1);
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentStreamEvent::PermissionRequested { .. })
        ));
    }

    #[tokio::test]
    async fn http_500_errors_carry_bounded_body_excerpt() {
        // Dogfood loop 35: serve answered POST /session/:id/message
        // with HTTP 500 wrapping an upstream 410 deprecated
        // endpoint in the body; the error said only "HTTP 500".
        // Every non-2xx error path must quote a bounded excerpt.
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
                    let (status, body): (u16, &str) = if request_line.starts_with("GET /event") {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n",
                            )
                            .await;
                        let _ = stream
                            .write_all(
                                b"data: {\"type\":\"server.connected\",\"properties\":{}}\n\n",
                            )
                            .await;
                        let mut buf = [0u8; 1];
                        let _ = stream.read(&mut buf).await;
                        return;
                    } else if request_line.contains("/message") {
                        (
                            500,
                            r#"{"error":{"name":"APIError","data":{"message":"upstream endpoint returned 410 Gone: this model endpoint is deprecated","statusCode":410}}}"#,
                        )
                    } else if request_line.starts_with("POST /session ") {
                        // Non-JSON body: preserved as text.
                        (500, "upstream 410 deprecated (plain text)")
                    } else if request_line.starts_with("GET /session/") {
                        (503, r#"{"error":"resume store exploded"}"#)
                    } else if request_line.starts_with("POST /permission/") {
                        (500, r#"{"message":"permission store unavailable"}"#)
                    } else {
                        (404, "{}")
                    };
                    let _ = stream
                        .write_all(
                            format!(
                                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                });
            }
        });

        // Message path (the reported bug).
        let session = test_session(port, "build", false);
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = session.run("hi", &tx).await.unwrap_err().to_string();
        assert!(err.contains("HTTP 500"), "{err}");
        assert!(err.contains("410"), "body cause swallowed: {err}");
        assert!(err.contains("deprecated"), "body cause swallowed: {err}");

        // Session create path, non-JSON body preserved as text.
        let client = OpenCodeClient::for_server("127.0.0.1", port);
        let config = AgentSessionConfig {
            provider: "opencode".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let err = client
            .create_session(&config)
            .await
            .err()
            .expect("create must fail")
            .to_string();
        assert!(err.contains("HTTP 500"), "{err}");
        assert!(err.contains("410 deprecated (plain text)"), "{err}");

        // Resume path: 503 stays a provider error (not a
        // stale handle), with excerpt, and the wording must
        // not claim the session is gone.
        let handle = crate::common::persistence_handle("opencode".into(), "ses_gone".into());
        let err = client
            .resume_session(&handle, &config)
            .await
            .err()
            .expect("resume must fail");
        assert!(!err.is_stale_session_handle(), "{err:?}");
        let err = err.to_string();
        assert!(err.contains("could not be resumed (HTTP 503)"), "{err}");
        assert!(!err.contains("no longer exists"), "{err}");
        assert!(err.contains("resume store exploded"), "{err}");
        // Foreign/blank handles are stale before any request.
        for bad in [
            crate::common::persistence_handle("claude".into(), "ses_1".into()),
            crate::common::persistence_handle("opencode".into(), " ".into()),
        ] {
            let err = client.resume_session(&bad, &config).await.err().unwrap();
            assert!(err.is_stale_session_handle(), "{bad:?}: {err:?}");
        }

        // Permission reply path.
        let err = session
            .respond_to_permission(
                "perm-1",
                AgentPermissionResponse::Deny {
                    selected_action_id: None,
                    message: None,
                    interrupt: None,
                },
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("HTTP 500"), "{err}");
        assert!(err.contains("permission store unavailable"), "{err}");

        // Excerpt bounds: no error/message fields falls back to
        // compact JSON truncated to ~500 chars; empty body none.
        let long = json!({ "detail_blob": "x".repeat(2000) });
        let excerpt = http_error_excerpt(&long).unwrap();
        assert!(excerpt.chars().count() <= 500, "{}", excerpt.len());
        // Hostile breadth: 100k messages + one huge message
        // still excerpt-bounded, first message kept.
        let mut items: Vec<Value> = (0..100_000)
            .map(|i| json!({ "message": format!("m{i}") }))
            .collect();
        items.insert(0, json!({ "message": "first-cause" }));
        items.push(json!({ "message": "y".repeat(1_000_000) }));
        let excerpt = http_error_excerpt(&Value::Array(items)).unwrap();
        assert!(excerpt.chars().count() <= 500);
        assert!(excerpt.contains("first-cause"), "{excerpt}");
        assert_eq!(http_error_excerpt(&json!({})), None);
        assert_eq!(http_error_excerpt(&Value::Null), None);
    }

    #[tokio::test]
    async fn permission_response_selected_refused_message_delivered() {
        // selectedActionId names no OpenCode permission
        // action: refused before any wire reply, pending
        // kept. A deny message rides the serve reply body
        // ({ reply, message }) as reject feedback.
        let (port, log) = recording_server(200).await;
        let session = test_session(port, "build", true);
        session
            .pending_permissions
            .lock()
            .unwrap()
            .push(AgentPermissionRequest {
                id: "perm-1".into(),
                provider: "opencode".into(),
                name: "bash".into(),
                kind: "tool".into(),
                title: None,
                description: None,
                input: None,
                detail: None,
            });
        let err = session
            .respond_to_permission(
                "perm-1",
                AgentPermissionResponse::Allow {
                    selected_action_id: Some("always".into()),
                    updated_input: None,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err
                    .to_string()
                    .contains("selectedActionId is not supported"),
            "{err:?}"
        );
        assert_eq!(session.get_pending_permissions().len(), 1);
        // No wire assertion yet: the deny below is the
        // sentinel — a refusal that hit the wire would be
        // logged ahead of it (sequential recording server).

        session
            .respond_to_permission(
                "perm-1",
                AgentPermissionResponse::Deny {
                    selected_action_id: None,
                    message: Some("use the safe path".into()),
                    interrupt: None,
                },
            )
            .await
            .unwrap();
        assert!(session.get_pending_permissions().is_empty());
        let wire = log.lock().unwrap().join("\n");
        assert_eq!(
            wire.matches("POST /permission/perm-1/reply").count(),
            1,
            "refusal hit the wire ahead of the sentinel: {wire}"
        );
        assert!(
            wire.contains(r#"{"reply":"reject","message":"use the safe path"}"#),
            "{wire}"
        );
    }

    #[tokio::test]
    async fn steer_idle_refused_without_wire_active_sends_prompt_async() {
        let (port, log) = recording_server(204).await;
        let session = test_session(port, "build", false);
        assert!(!session.steer_active_turn("too soon", "t").await.unwrap());
        // The active steer below is the sentinel: an idle
        // steer that hit the wire would be logged ahead of
        // it (sequential recording server).
        // Setup (claimed, prompt not dispatched) refuses too.
        let turn = session.steer_gate.begin_setup();
        session.active.store(true, Ordering::SeqCst);
        assert!(!session.steer_active_turn("setup", "t").await.unwrap());
        session.steer_gate.mark_active();
        // Cancelled refuses under the gate hold.
        session.cancelled.store(true, Ordering::SeqCst);
        assert!(!session.steer_active_turn("cancelled", "t").await.unwrap());
        session.cancelled.store(false, Ordering::SeqCst);
        assert!(session.steer_active_turn("more", "t").await.unwrap());
        drop(turn);
        let wire = log.lock().unwrap().join("\n");
        assert_eq!(
            wire.matches("POST /session/ses_1/prompt_async").count(),
            1,
            "idle steer hit the wire ahead of the sentinel: {wire}"
        );
        assert!(
            wire.contains("more")
                && !wire.contains("too soon")
                && !wire.contains("setup")
                && !wire.contains("cancelled"),
            "{wire}"
        );
    }

    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    #[test]
    fn cumulative_suffix_never_slices_stale_offset() {
        let mut seen = PartTracker::default();
        assert_eq!(
            cumulative_suffix(&mut seen, "p1", "héllo").as_deref(),
            Some("héllo")
        );
        assert_eq!(
            cumulative_suffix(&mut seen, "p1", "héllo wörld").as_deref(),
            Some(" wörld")
        );
        assert_eq!(cumulative_suffix(&mut seen, "p1", "héllo wörld"), None);
        // Replacement with multi-byte chars where the old byte
        // length lands inside a character: must not panic.
        let out = cumulative_suffix(&mut seen, "p1", "héllo wörl€€€");
        assert!(out.is_some());
        // Shrink, then regrow past the old length.
        assert_eq!(cumulative_suffix(&mut seen, "p1", "hé"), None);
        assert_eq!(
            cumulative_suffix(&mut seen, "p1", "héllo again").as_deref(),
            Some("llo again")
        );
    }

    #[test]
    fn cumulative_suffix_caps_tracked_parts_and_bytes() {
        let mut seen = PartTracker::default();
        for i in 0..MAX_TRACKED_PARTS {
            assert!(cumulative_suffix(&mut seen, &format!("p{i}"), "x").is_some());
        }
        assert_eq!(cumulative_suffix(&mut seen, "one-too-many", "x"), None);
        assert_eq!(seen.len(), MAX_TRACKED_PARTS);
        // Admitted parts still emit exact suffixes at the cap.
        assert_eq!(
            cumulative_suffix(&mut seen, "p0", "xy").as_deref(),
            Some("y")
        );
        let mut big = PartTracker::default();
        let huge = "x".repeat(MAX_TRACKED_PART_BYTES + 1);
        assert_eq!(cumulative_suffix(&mut big, "p", &huge), None);
        assert!(big.is_empty());
        assert_eq!(
            cumulative_suffix(&mut big, &"i".repeat(MAX_TRACKED_ID_BYTES + 1), "x"),
            None
        );
    }

    #[test]
    fn cumulative_suffix_admitted_part_at_byte_cap_marks_truncation_once() {
        // An admitted part growing past the byte cap used to
        // return None forever with no signal: consumers saw
        // truncated text that looked complete. It now emits
        // what fits plus the marker once, stays silent while
        // the same text keeps growing, and resumes after a
        // shrink/rewrite.
        let mut seen = PartTracker {
            byte_cap: 8,
            ..Default::default()
        };
        assert_eq!(
            cumulative_suffix(&mut seen, "p", "abc").as_deref(),
            Some("abc")
        );
        let out = cumulative_suffix(&mut seen, "p", "abcdefghij").unwrap();
        assert_eq!(out, format!("defgh{PART_TRUNCATION_MARKER}"));
        assert_eq!(seen.total_bytes, 8);
        // Further growth of the same text: no repeat marker.
        assert_eq!(cumulative_suffix(&mut seen, "p", "abcdefghijk"), None);
        assert_eq!(cumulative_suffix(&mut seen, "p", "abcdefghij"), None);
        // Shrink resumes emitting exact suffixes.
        assert_eq!(cumulative_suffix(&mut seen, "p", "ab"), None);
        assert_eq!(
            cumulative_suffix(&mut seen, "p", "abcd").as_deref(),
            Some("cd")
        );
        // Multi-byte suffix is backed off to a char boundary
        // at the cap, never split.
        let mut seen = PartTracker {
            byte_cap: 4,
            ..Default::default()
        };
        assert_eq!(
            cumulative_suffix(&mut seen, "p", "ab").as_deref(),
            Some("ab")
        );
        let out = cumulative_suffix(&mut seen, "p", "ab€€").unwrap();
        assert_eq!(out, PART_TRUNCATION_MARKER);
        assert_eq!(seen.total_bytes, 2);
        // A rewrite crossing the cap also marks, once.
        let mut seen = PartTracker {
            byte_cap: 6,
            ..Default::default()
        };
        assert_eq!(
            cumulative_suffix(&mut seen, "p", "abcdef").as_deref(),
            Some("abcdef")
        );
        let out = cumulative_suffix(&mut seen, "p", "abcXYZW").unwrap();
        assert_eq!(out, PART_TRUNCATION_MARKER);
        assert_eq!(cumulative_suffix(&mut seen, "p", "abcXYZWV"), None);
    }

    #[test]
    fn base64_matches_known_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"opencode:secret"), "b3BlbmNvZGU6c2VjcmV0");
    }

    #[test]
    fn model_body_and_prompt_shape() {
        assert_eq!(
            model_body(Some("ultra/xxx")),
            Some(json!({"providerID": "ultra", "modelID": "xxx"}))
        );
        // Bare id: no pure split (API 400s on modelID alone);
        // the session path resolves it against serve, and the
        // pure prompt builder refuses it explicitly instead of
        // omitting it for the serve default.
        assert_eq!(model_body(Some("xxx")), None);
        assert_eq!(model_body(None), None);
        let err = prompt_body("hi", Some("xxx"), None).unwrap_err();
        assert!(err.to_string().contains("bare model id"), "{err}");
        for malformed in ["/xxx", "ultra/", "/", ""] {
            let err = prompt_body("hi", Some(malformed), None).unwrap_err();
            assert!(
                err.to_string().contains("malformed") || err.to_string().contains("empty"),
                "{malformed}: {err}"
            );
        }
        let body = prompt_body("hi", Some("ultra/xxx"), Some("plan")).unwrap();
        assert_eq!(body["agent"], "plan");
        assert_eq!(body["model"]["providerID"], "ultra");
        assert_eq!(prompt_body("hi", None, None).unwrap()["agent"], "build");
        assert_eq!(
            prompt_body("hi", None, Some("full-access")).unwrap()["agent"],
            "build"
        );
        assert_eq!(
            message_error(&json!({"info":{"error":{"name":"APIError",
                "data":{"message":"Unauthorized"}}}}))
            .as_deref(),
            Some("Unauthorized")
        );
        assert_eq!(message_error(&json!({"info":{"error":null}})), None);
        let usage = usage_from_message(&json!({"info":{"tokens":{
            "input":10,"output":2,"cache":{"read":4}}}}))
        .unwrap();
        assert_eq!(usage.input_tokens, Some(10));
        assert_eq!(usage.cached_input_tokens, Some(4));
    }

    #[test]
    fn server_password_is_two_uuid_v4_values() {
        // 64 hex chars made of two UUIDv4 simple forms: the
        // version nibble (position 12 of each half) is `4`
        // and the variant nibble (position 16) is 8/9/a/b.
        // A pid+time seed fallback cannot produce that shape
        // reliably, so this pins the OS-RNG construction.
        let password = generate_server_password();
        assert_eq!(password.len(), 64);
        assert!(
            password.chars().all(|c| c.is_ascii_hexdigit()),
            "{password}"
        );
        for half in [&password[..32], &password[32..]] {
            assert_eq!(&half[12..13], "4", "{password}");
            assert!(matches!(&half[16..17], "8" | "9" | "a" | "b"), "{password}");
        }
        assert_ne!(generate_server_password(), generate_server_password());
        assert_ne!(password, generate_server_password());
    }

    #[test]
    fn provider_options_map_to_prompt_body_and_validate() {
        let options: HashMap<String, Value> = serde_json::from_value(json!({
            "agent": "reviewer",
            "variant": "high",
            "system": "be terse",
            "tools": { "bash": false },
            "title": "Review"
        }))
        .unwrap();
        // Mode plan would pick the plan agent; the option wins.
        let body = prompt_body_with_options("hi", None, Some("plan"), Some(&options)).unwrap();
        assert_eq!(body["agent"], "reviewer");
        assert_eq!(body["variant"], "high");
        assert_eq!(body["system"], "be terse");
        assert_eq!(body["tools"]["bash"], false);
        assert!(body.get("title").is_none(), "title is session-create only");

        // Composed systemPrompt merges ahead of the `system`
        // option; either alone still rides, blank composes away.
        let merged = prompt_body_with_system_prompt(
            "hi",
            None,
            None,
            Some(&options),
            Some(" composed prompt "),
        )
        .unwrap();
        assert_eq!(merged["system"], "composed prompt\n\nbe terse");
        let prompt_only =
            prompt_body_with_system_prompt("hi", None, None, None, Some("only prompt")).unwrap();
        assert_eq!(prompt_only["system"], "only prompt");
        let blank = prompt_body_with_system_prompt("hi", None, None, None, Some("  ")).unwrap();
        assert!(blank.get("system").is_none(), "{blank}");

        let client = OpenCodeClient::for_server("127.0.0.1", 1);
        let unknown: HashMap<String, Value> =
            serde_json::from_value(json!({ "bogus": 1 })).unwrap();
        let err = client
            .validate_provider_options(Some(&unknown))
            .unwrap_err();
        assert!(err.to_string().contains("providerOptions.bogus"), "{err}");
        let bad: HashMap<String, Value> =
            serde_json::from_value(json!({ "tools": { "bash": "no" } })).unwrap();
        let err = client.validate_provider_options(Some(&bad)).unwrap_err();
        assert!(err.to_string().contains("providerOptions.tools"), "{err}");
    }

    #[test]
    fn http_parts_validation_and_session_encoding() {
        assert!(validate_http_parts("GET", "/event", "127.0.0.1", Some("/tmp/ws")).is_ok());
        assert!(
            validate_http_parts("GET", "/event", "127.0.0.1", Some("/tmp/a\r\nInjected: x"))
                .is_err()
        );
        assert!(validate_http_parts("GET", "/event HTTP/1.1\r\nX: y", "127.0.0.1", None).is_err());
        assert!(validate_http_parts("DELETE", "/event", "127.0.0.1", None).is_err());
        assert!(validate_http_parts("GET", "/event", "evil\r\nhost", None).is_err());
        assert_eq!(host_header("::1", 4096), "[::1]:4096");
        assert_eq!(
            session_path("a/b?x\r\n", "/message"),
            "/session/a%2Fb%3Fx%0D%0A/message"
        );
    }

    #[tokio::test]
    async fn huge_declared_content_length_rejected_before_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 999999999999\r\n\r\n")
                    .await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        let http = OpenCodeHttp::new("127.0.0.1", port);
        let err = http
            .request("GET", "/global/health", None, Some(Duration::from_secs(2)))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("exceeds size cap"), "{err}");
    }

    #[test]
    fn sse_blocks_parse() {
        let budget = agents_core::parse_budget::shared_parse_budget();
        let event = parse_sse_block(
            "event: message.part.delta\ndata: {\"type\":\"message.part.delta\",\"properties\":{\"sessionID\":\"ses_1\",\"part\":{\"type\":\"text\",\"text\":\"Hi\"}}}\n",
            &budget,
        )
        .unwrap()
        .unwrap();
        assert_eq!(event.event_type, "message.part.delta");
        assert_eq!(event.session_id.as_deref(), Some("ses_1"));
        let event = parse_sse_block(
            "data: {\"type\":\"server.connected\",\"properties\":{}}\n",
            &budget,
        )
        .unwrap()
        .unwrap();
        assert_eq!(event.event_type, "server.connected");
        assert!(parse_sse_block("event: server.heartbeat\n", &budget)
            .unwrap()
            .is_none());
        assert!(parse_sse_block("", &budget).unwrap().is_none());
    }

    #[test]
    fn dense_sse_block_refused_and_guard_travels_with_event() {
        // Number-dense SSE data is refused before parsing;
        // a string-heavy event of larger raw size passes and
        // its guard is held until the event drops.
        let budget = ParseBudget::new(256 * 1024);
        let dense = format!(
            "data: {{\"type\":\"x\",\"properties\":{{\"data\":[{}]}}}}\n",
            vec!["0"; 8000].join(",")
        );
        let err = parse_sse_block(&dense, &budget).unwrap_err();
        assert!(err.to_string().contains("parse expansion"), "{err}");
        assert_eq!(budget.used_bytes(), 0);
        let pad = format!(
            "data: {{\"type\":\"x\",\"properties\":{{\"pad\":\"{}\"}}}}\n",
            "x".repeat(64 * 1024)
        );
        let event = parse_sse_block(&pad, &budget).unwrap().unwrap();
        let charged = event.guard.as_ref().unwrap().charged_bytes();
        assert!(charged > 64 * 1024);
        assert_eq!(budget.used_bytes(), charged);
        drop(event);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[tokio::test]
    async fn dense_http_body_refused_and_guard_travels_with_response() {
        // Same charge on HTTP response bodies: dense refused
        // before parsing, string-heavy passes with the guard
        // travelling in the response tuple.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                    let body = if request.contains("/dense") {
                        format!("[{}]", vec!["0"; 8000].join(","))
                    } else {
                        format!("{{\"pad\":\"{}\"}}", "x".repeat(64 * 1024))
                    };
                    let _ = socket
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            )
                            .as_bytes(),
                        )
                        .await;
                });
            }
        });
        let budget = ParseBudget::new(256 * 1024);
        let mut http = OpenCodeHttp::new("127.0.0.1", port);
        http.parse_budget = budget.clone();
        let err = http
            .request("GET", "/dense", None, Some(Duration::from_secs(2)))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("parse expansion"), "{err}");
        assert_eq!(budget.used_bytes(), 0);
        let (status, value, guard) = http
            .request("GET", "/pad", None, Some(Duration::from_secs(2)))
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(
            value.get("pad").and_then(|p| p.as_str()).map(str::len),
            Some(64 * 1024)
        );
        let charged = guard.as_ref().unwrap().charged_bytes();
        assert!(charged > 64 * 1024);
        assert_eq!(budget.used_bytes(), charged);
        drop(guard);
        drop(value);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[tokio::test]
    async fn abort_during_serve_readiness_group_kills_grandchildren() {
        // Serve never becomes ready; aborting the spawn
        // future during the health poll must group-kill
        // (spawn guard), not orphan grandchildren behind
        // leader-only kill_on_drop.
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let script = crate::write_mock_script(
            dir.path(),
            "opencode",
            &format!(
                "#!/bin/sh\nsleep 30 & echo $! > {}\nsleep 30\n",
                pidfile.display()
            ),
        );
        let spawn = tokio::spawn(async move { spawn_server(&script, "/tmp").await });
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        spawn.abort();
        assert!(spawn.await.unwrap_err().is_cancelled());
        assert_pid_dead(grandchild, "readiness abort").await;
    }

    #[tokio::test]
    async fn serve_startup_death_error_carries_redacted_stderr_tail() {
        // Serve dies during startup with the real error only
        // on stderr: the startup error carries the redacted
        // bounded tail, not just the exit status.
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(
            dir.path(),
            "opencode",
            "#!/bin/sh\necho 'serve config exploded api_key=sk-fakefakefake1234' >&2\nexit 3\n",
        );
        let err = spawn_server(&script, "/tmp").await.unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("OpenCode server exited during startup"),
            "{message}"
        );
        assert!(
            message.contains("; stderr: serve config exploded"),
            "{message}"
        );
        assert!(!message.contains("sk-fakefakefake1234"), "{message}");
    }

    #[test]
    fn listening_port_parse_is_strict_loopback() {
        assert_eq!(
            parse_listening_port("opencode server listening on http://127.0.0.1:4096"),
            Some(4096)
        );
        assert_eq!(
            parse_listening_port("  opencode server listening on http://127.0.0.1:40543\r"),
            Some(40543)
        );
        for line in [
            "",
            "opencode server listening on http://127.0.0.1:0",
            "opencode server listening on http://127.0.0.1:65536",
            "opencode server listening on http://127.0.0.1:4096/",
            "opencode server listening on http://127.0.0.1:4096x",
            "opencode server listening on http://0.0.0.0:4096",
            "opencode server listening on http://localhost:4096",
            "opencode server listening on https://127.0.0.1:4096",
            "listening on http://127.0.0.1:4096",
            "opencode server listening on http://127.0.0.1:",
        ] {
            assert_eq!(parse_listening_port(line), None, "{line}");
        }
    }

    #[tokio::test]
    async fn spawn_survives_split_listening_announcement() {
        // Serve flushes its announcement in pieces with pauses
        // longer than the 250ms liveness tick between them. The
        // partial line must survive those ticks: dropping the
        // consumed prefix leaves a remainder that never parses
        // as the listening address and startup times out.
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(
            dir.path(),
            "opencode",
            r#"#!/usr/bin/env python3
import sys, time
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        if not self.headers.get("Authorization"):
            self.send_response(401)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = b'{"healthy":true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
server = HTTPServer(("127.0.0.1", 0), H)
port = str(server.server_address[1])
sys.stdout.write("opencode server listen")
sys.stdout.flush()
time.sleep(0.6)
sys.stdout.write(f"ing on http://127.0.0.1:{port[:2]}")
sys.stdout.flush()
time.sleep(0.6)
sys.stdout.write(f"{port[2:]}\n")
sys.stdout.flush()
server.serve_forever()
"#,
        );
        let (http, mut child, _tail, _missing) =
            timeout(Duration::from_secs(15), spawn_server(&script, "/tmp"))
                .await
                .expect("spawn bounded")
                .unwrap();
        assert_ne!(http.port, 0);
        assert!(http.password.is_some());
        let _ = child.kill().await;
        let _ = child.wait().await;
    }

    #[tokio::test]
    async fn spawn_port_zero_squatter_gets_no_auth_or_prompt() {
        // A squatter already holds the port serve would try
        // first and answers healthy to anything. Serve spawned
        // with `--port 0` must fall back to its own bound port,
        // announce it on stdout, and startup must talk only to
        // that endpoint: first probe unauthenticated (401),
        // then authenticated. The squatter records every byte
        // it receives; it must receive nothing — no
        // Authorization header, no prompt.
        let squatter = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let squatter_port = squatter.local_addr().unwrap().port();
        let squatter_log = Arc::new(Mutex::new(Vec::<String>::new()));
        let squatter_task = {
            let log = squatter_log.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((mut socket, _)) = squatter.accept().await else {
                        return;
                    };
                    // Sequential: the sentinel connection is
                    // logged only after any earlier one.
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    log.lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&buf[..n]).into_owned());
                    let body = r#"{"healthy":true}"#;
                    let _ = socket
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            )
                            .as_bytes(),
                        )
                        .await;
                }
            })
        };
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("serve.log");
        let script = crate::write_mock_script(
            dir.path(),
            "opencode",
            r#"#!/usr/bin/env python3
import sys, os, socket
from http.server import BaseHTTPRequestHandler, HTTPServer
if sys.argv[sys.argv.index("--port") + 1] != "0":
    sys.exit(9)
# Emulate real serve: the preferred port is squatted, so the
# bind fails and serve falls back to an ephemeral port.
probe = socket.socket()
try:
    probe.bind(("127.0.0.1", int(os.environ["MOCK_SQUATTER_PORT"])))
    sys.exit(8)
except OSError:
    pass
finally:
    probe.close()
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        auth = "present" if self.headers.get("Authorization") else "absent"
        with open(os.environ["MOCK_LOG"], "a") as f:
            f.write(f"GET {self.path} auth={auth}\n")
        if self.path.startswith("/global/health") and auth == "absent":
            self.send_response(401)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = b'{"healthy":true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
server = HTTPServer(("127.0.0.1", 0), H)
print("some plugin chatter before the announcement", flush=True)
print(f"opencode server listening on http://127.0.0.1:{server.server_address[1]}", flush=True)
server.serve_forever()
"#,
        );
        let env = HashMap::from([
            ("MOCK_SQUATTER_PORT".to_string(), squatter_port.to_string()),
            (
                "MOCK_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            ),
        ]);
        let (http, mut child, _tail, _missing) = timeout(
            Duration::from_secs(15),
            spawn_server_with_env(&script, "/tmp", &env, &[]),
        )
        .await
        .expect("spawn bounded")
        .unwrap();
        assert_ne!(http.port, squatter_port);
        assert!(http.password.is_some());
        // Sentinel: a marked request to the squatter is
        // logged (sequential handler) only after any
        // misdirected startup request, so ordering — not a
        // sleep — proves the squatter saw nothing else.
        {
            let mut sentinel = tokio::net::TcpStream::connect(("127.0.0.1", squatter_port))
                .await
                .unwrap();
            sentinel
                .write_all(b"GET /sentinel HTTP/1.1\r\nHost: squatter\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut buf = vec![0u8; 1024];
            let _ = sentinel.read(&mut buf).await;
        }
        crate::wait_until(
            || {
                squatter_log
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|entry| entry.contains("/sentinel"))
            },
            "sentinel never reached squatter",
        )
        .await;
        assert_eq!(
            squatter_log.lock().unwrap().len(),
            1,
            "squatter received more than the sentinel: {:?}",
            squatter_log.lock().unwrap()
        );
        let serve_log = std::fs::read_to_string(&log_path).unwrap();
        assert_eq!(
            serve_log.lines().collect::<Vec<_>>(),
            vec![
                "GET /global/health auth=absent",
                "GET /global/health auth=present"
            ],
            "{serve_log}"
        );
        let _ = child.kill().await;
        let _ = child.wait().await;
        squatter_task.abort();
    }

    #[tokio::test]
    async fn spawn_refuses_endpoint_answering_health_without_auth() {
        // The announced endpoint answers 200 to the
        // unauthenticated probe: it is not password-protected
        // serve (or the password was not applied), so startup
        // refuses before any Authorization header is sent.
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("serve.log");
        let script = crate::write_mock_script(
            dir.path(),
            "opencode",
            r#"#!/usr/bin/env python3
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        auth = "present" if self.headers.get("Authorization") else "absent"
        with open(os.environ["MOCK_LOG"], "a") as f:
            f.write(f"GET {self.path} auth={auth}\n")
        body = b'{"healthy":true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
server = HTTPServer(("127.0.0.1", 0), H)
print(f"opencode server listening on http://127.0.0.1:{server.server_address[1]}", flush=True)
server.serve_forever()
"#,
        );
        let env = HashMap::from([(
            "MOCK_LOG".to_string(),
            log_path.to_string_lossy().into_owned(),
        )]);
        let err = timeout(
            Duration::from_secs(15),
            spawn_server_with_env(&script, "/tmp", &env, &[]),
        )
        .await
        .expect("spawn bounded")
        .unwrap_err();
        assert!(err.to_string().contains("without authentication"), "{err}");
        let serve_log = std::fs::read_to_string(&log_path).unwrap();
        assert_eq!(
            serve_log.lines().collect::<Vec<_>>(),
            vec!["GET /global/health auth=absent"],
            "{serve_log}"
        );
    }

    #[tokio::test]
    async fn serve_death_respawns_and_shutdown_kills_child() {
        use agents_core::provider::{AgentClient, AgentSessionConfig};
        let dir = std::env::temp_dir().join(format!("oc-serve-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "opencode",
            r#"#!/usr/bin/env python3
import sys, json, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
port = int(sys.argv[sys.argv.index("--port") + 1])
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def reply(self, body, ctype="application/json"):
        data = body.encode()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
    def do_GET(self):
        if self.path.startswith("/global/health") and not self.headers.get("Authorization"):
            self.send_response(401)
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif self.path.startswith("/event"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            time.sleep(0.4)
            self.wfile.write(b'data: {"type":"session.idle","properties":{"sessionID":"ses_1"}}\n\n')
        else:
            self.reply('{"id":"ses_1","healthy":true}')
    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length: self.rfile.read(length)
        if self.path.endswith("/message"):
            self.reply(json.dumps({"parts":[{"type":"text","text":"hi"}]}))
        else:
            self.reply('{"id":"ses_1"}')
server = ThreadingHTTPServer(("127.0.0.1", port), H)
print(f"opencode server listening on http://127.0.0.1:{server.server_address[1]}", flush=True)
server.serve_forever()
"#,
        );
        let binary: std::borrow::Cow<'static, str> =
            std::borrow::Cow::Owned(script.to_string_lossy().into_owned());
        let client = OpenCodeClient::from_spec(ProviderSpec {
            id: std::borrow::Cow::Borrowed("opencode-ultra"),
            base_id: "opencode",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("OpenCode Ultra"),
            binary,
            one_shot_args: None,
            prompt_via_stdin: false,
            session_dir: None,
            modes: Vec::new(),
            models: Vec::new(),
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        });
        let config = AgentSessionConfig {
            provider: "opencode-ultra".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let first = session.run("hi", &tx).await.unwrap();
        assert_eq!(first.final_text, "hi");
        // Kill the serve child out from under the session.
        let server = client.server.clone().unwrap();
        let pid = {
            let mut guard = server.server.lock().await;
            let (_, child, _) = guard.as_mut().unwrap();
            let pid = child.id().unwrap();
            child.kill().await.unwrap();
            pid
        };
        // Next turn respawns serve instead of failing forever.
        let second = session.run("hi again", &tx).await.unwrap();
        assert_eq!(second.final_text, "hi");
        // Shutdown kills the respawned child (no orphan).
        client.shutdown().await.unwrap();
        assert!(server.server.lock().await.is_none());
        let _ = pid;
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
                        // Child session admitted via parentID linkage;
                        // a foreign session is never admitted.
                        let _ = stream.write_all(b"data: {\"type\":\"session.created\",\"properties\":{\"sessionID\":\"ses_child\",\"info\":{\"id\":\"ses_child\",\"parentID\":\"ses_1\",\"title\":\"kid\"}}}\n\n").await;
                        let _ = stream.write_all(b"data: {\"type\":\"session.created\",\"properties\":{\"sessionID\":\"ses_foreign\",\"info\":{\"id\":\"ses_foreign\",\"parentID\":\"ses_other\"}}}\n\n").await;
                        let _ = stream.write_all(b"data: {\"type\":\"message.part.updated\",\"properties\":{\"sessionID\":\"ses_child\",\"part\":{\"id\":\"prt_c\",\"type\":\"text\",\"text\":\"child hi\"}}}\n\n").await;
                        let _ = stream.write_all(b"data: {\"type\":\"session.idle\",\"properties\":{\"sessionID\":\"ses_child\"}}\n\n").await;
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
        let (tx, mut rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "Hello ");
        assert_eq!(result.session_id, "ses_1");
        drop(tx);
        let mut saw_text = false;
        let mut saw_completed = false;
        let mut child_events: Vec<serde_json::Value> = Vec::new();
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::Timeline { item, .. } => {
                    if let agents_core::TimelineKind::AssistantMessage { text, .. } = item.kind {
                        assert_eq!(text, "Hello ");
                        saw_text = true;
                    }
                }
                AgentStreamEvent::TurnCompleted { .. } => saw_completed = true,
                AgentStreamEvent::ProviderSubagent { event, .. } => child_events.push(event),
                _ => {}
            }
        }
        assert!(saw_text && saw_completed);
        // Child descriptor running -> timeline -> completed; the
        // foreign session produced nothing.
        assert_eq!(child_events.len(), 3, "{child_events:?}");
        assert_eq!(child_events[0]["descriptor"]["status"], "running");
        assert_eq!(child_events[1]["item"]["text"], "child hi");
        assert_eq!(child_events[2]["descriptor"]["status"], "completed");
    }

    #[test]
    fn env_templates_extract_and_child_receipt() {
        let text = r#"{"apiKey":"{env:PROVIDER_API_KEY}","base":"{env:BASE_URL}",
            "again":"{env:PROVIDER_API_KEY}","bad":"{env:NOT-A-NAME}","empty":"{env:}"}"#;
        assert_eq!(env_templates(text), vec!["PROVIDER_API_KEY", "BASE_URL"]);
        // Explicit provider env (envPassThrough resolves into it)
        // reaches the child; a stripped secret name does not,
        // even when present in this process's environment.
        let extra: HashMap<String, String> =
            [("PROVIDER_API_KEY".to_string(), "k".to_string())].into();
        assert!(child_receives_env("PROVIDER_API_KEY", &extra));
        assert!(child_receives_env(
            "OPENCODE_SERVER_PASSWORD",
            &HashMap::new()
        ));
        assert!(!child_receives_env_with(
            "LOOP29_STRIPPED_API_KEY",
            &HashMap::new(),
            true
        ));
        assert!(!child_receives_env_with(
            "LOOP29_DEFINITELY_UNSET_XYZ",
            &HashMap::new(),
            false
        ));
        // Warning wording: declared-but-unset must not tell the
        // operator to declare it again; undeclared distinguishes
        // stripped-but-set from unset; empty provider env wins.
        let declared = missing_env_template_warning("opencode.json", "MY_KEY", true, false, false);
        assert!(
            declared.contains("declared in the provider's envPassThrough"),
            "{declared}"
        );
        assert!(
            declared.contains("declaring it again will not help"),
            "{declared}"
        );
        assert!(!declared.contains("Declare it in"), "{declared}");
        let stripped = missing_env_template_warning("opencode.json", "MY_KEY", false, true, false);
        assert!(stripped.contains("not declared"), "{stripped}");
        assert!(stripped.contains("stripped as a secret"), "{stripped}");
        assert!(stripped.contains("Declare it in"), "{stripped}");
        let unset = missing_env_template_warning("opencode.json", "MY_KEY", false, false, false);
        assert!(unset.contains("not declared"), "{unset}");
        assert!(unset.contains("unset in the daemon environment"), "{unset}");
        assert!(
            unset.contains("and set it in the daemon environment"),
            "{unset}"
        );
        let empty = missing_env_template_warning("opencode.json", "MY_KEY", true, true, true);
        assert!(empty.contains("empty value"), "{empty}");
        for warning in [&declared, &stripped, &unset, &empty] {
            assert!(warning.contains("{env:MY_KEY}"), "{warning}");
            assert!(warning.contains("Unauthorized"), "{warning}");
        }
    }

    #[test]
    fn env_templates_capped_by_count_and_name_bytes() {
        // Name-byte cap: exactly at the cap is kept, one byte
        // over is skipped (not truncated into a different
        // variable), and scanning continues past it.
        let at_cap = "A".repeat(MAX_ENV_TEMPLATE_NAME_BYTES);
        let over_cap = "B".repeat(MAX_ENV_TEMPLATE_NAME_BYTES + 1);
        let text = format!("{{env:{over_cap}}}{{env:{at_cap}}}{{env:AFTER}}");
        assert_eq!(env_templates(&text), vec![at_cap.as_str(), "AFTER"]);
        // Count cap: distinct names past the cap are not
        // returned, and duplicates do not consume slots.
        let mut text = "{env:VAR_0}".repeat(50);
        for i in 0..MAX_ENV_TEMPLATES + 20 {
            text.push_str(&format!("{{env:VAR_{i}}}"));
        }
        let templates = env_templates(&text);
        assert_eq!(templates.len(), MAX_ENV_TEMPLATES);
        assert_eq!(templates.first(), Some(&"VAR_0"));
        assert_eq!(
            templates.last(),
            Some(&format!("VAR_{}", MAX_ENV_TEMPLATES - 1).as_str())
        );
    }

    #[test]
    fn missing_env_templates_capped_and_deduped_across_sources() {
        let home = tempfile::tempdir().unwrap();
        let global = home.path().join(".config/opencode");
        std::fs::create_dir_all(&global).unwrap();
        std::fs::write(
            global.join("opencode.json"),
            "{env:LOOP81_DUP} {env:LOOP81_HOME_ONLY}",
        )
        .unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let mut project = "{env:LOOP81_DUP} {env:LOOP81_RECEIVED}".to_string();
        for i in 0..100 {
            project.push_str(&format!(" {{env:LOOP81_MISSING_{i}}}"));
        }
        std::fs::write(cwd.path().join("opencode.json"), project).unwrap();
        let extra: HashMap<String, String> = [
            ("HOME".to_string(), home.path().display().to_string()),
            ("LOOP81_RECEIVED".to_string(), "present".to_string()),
        ]
        .into();
        let missing = missing_env_templates(&cwd.path().display().to_string(), &extra);
        // Capped retained list; the duplicate across the
        // global/project configs is recorded once (from the
        // first source), and a received name is not missing.
        assert_eq!(missing.len(), MAX_MISSING_ENV_TEMPLATES);
        assert_eq!(
            missing
                .iter()
                .filter(|(_, name)| name == "LOOP81_DUP")
                .count(),
            1
        );
        assert_eq!(missing[0].1, "LOOP81_DUP");
        assert_eq!(missing[1].1, "LOOP81_HOME_ONLY");
        assert!(!missing.iter().any(|(_, name)| name == "LOOP81_RECEIVED"));
        assert!(missing
            .iter()
            .all(|(_, name)| name.len() <= MAX_ENV_TEMPLATE_NAME_BYTES));
        // Retained names for the error hint are capped and
        // deduplicated the same way, including empty
        // provider-env API keys past the template list.
        let names = missing_env_names(
            &missing,
            &HashMap::from([
                ("LOOP81_EXTRA_API_KEY".to_string(), String::new()),
                ("LOOP81_DUP".to_string(), String::new()),
            ]),
        );
        assert_eq!(names.len(), MAX_MISSING_ENV_TEMPLATES);
        assert_eq!(names.iter().filter(|name| *name == "LOOP81_DUP").count(), 1);
    }

    #[test]
    fn missing_env_warnings_capped_with_summary() {
        let missing: Vec<(String, String)> = (0..20)
            .map(|i| ("opencode.json".to_string(), format!("LOOP81_VAR_{i}")))
            .collect();
        let extra: HashMap<String, String> = [("LOOP81_VAR_1".to_string(), String::new())].into();
        let warnings = missing_env_template_warnings(
            &missing,
            &extra,
            &["LOOP81_VAR_0".to_string()],
            &|name| name == "LOOP81_VAR_2",
        );
        // First N named with their per-variable wording
        // (declared / explicit-empty / stripped), then one
        // summary that counts the rest without naming them.
        assert_eq!(warnings.len(), MAX_MISSING_ENV_WARNINGS + 1);
        assert!(
            warnings[0].contains("{env:LOOP81_VAR_0}"),
            "{}",
            warnings[0]
        );
        assert!(
            warnings[0].contains("declared in the provider's envPassThrough"),
            "{}",
            warnings[0]
        );
        assert!(warnings[1].contains("empty value"), "{}", warnings[1]);
        assert!(
            warnings[2].contains("stripped as a secret"),
            "{}",
            warnings[2]
        );
        assert!(
            warnings[MAX_MISSING_ENV_WARNINGS - 1].contains("{env:LOOP81_VAR_7}"),
            "{}",
            warnings[MAX_MISSING_ENV_WARNINGS - 1]
        );
        let summary = &warnings[MAX_MISSING_ENV_WARNINGS];
        assert!(summary.contains("12 more"), "{summary}");
        assert!(summary.contains("20 recorded"), "{summary}");
        assert!(!summary.contains("LOOP81_VAR_8"), "{summary}");
        assert!(!summary.contains("LOOP81_VAR_19"), "{summary}");
        // At or under the cap there is no summary line.
        let few = missing_env_template_warnings(
            &missing[..MAX_MISSING_ENV_WARNINGS],
            &HashMap::new(),
            &[],
            &|_| false,
        );
        assert_eq!(few.len(), MAX_MISSING_ENV_WARNINGS);
        assert!(few.iter().all(|w| !w.contains("more missing")));
    }

    #[test]
    fn no_progress_detail_names_missing_env_var() {
        // Known missing vars: template names plus known
        // API-key names set explicitly empty; names only.
        let missing = missing_env_names(
            &[("opencode.json".to_string(), "LOOP56_UNSET_KEY".to_string())],
            &HashMap::from([
                ("OPENAI_API_KEY".to_string(), String::new()),
                ("CUSTOM_API_KEY".to_string(), String::new()),
                ("HOME".to_string(), String::new()),
                ("ANTHROPIC_API_KEY".to_string(), "present".to_string()),
            ]),
        );
        assert!(
            missing.contains(&"LOOP56_UNSET_KEY".to_string()),
            "{missing:?}"
        );
        assert!(
            missing.contains(&"OPENAI_API_KEY".to_string()),
            "{missing:?}"
        );
        assert!(
            missing.contains(&"CUSTOM_API_KEY".to_string()),
            "{missing:?}"
        );
        assert!(!missing.contains(&"HOME".to_string()), "{missing:?}");
        assert!(
            !missing.contains(&"ANTHROPIC_API_KEY".to_string()),
            "{missing:?}"
        );
        // Upstream `<none>` detail + known missing var: the
        // abort names the likely Unauthorized and the var.
        let detail = no_progress_detail(Some("<none>"), &missing);
        assert!(detail.contains("last reported error: <none>"), "{detail}");
        assert!(detail.contains("likely Unauthorized (401)"), "{detail}");
        assert!(detail.contains("{env:LOOP56_UNSET_KEY}"), "{detail}");
        assert!(!detail.contains("present"), "{detail}");
        // No known missing var: reported detail kept as-is.
        assert_eq!(
            no_progress_detail(Some("429 slow down"), &[]),
            "; last reported error: 429 slow down"
        );
        assert_eq!(no_progress_detail(None, &[]), "");
    }

    #[tokio::test]
    async fn children_capped_terminal_pruned_title_truncated() {
        let session = test_session(1, "build", true);
        {
            let mut children = session.children.lock().unwrap();
            for i in 0..MAX_CHILD_SESSIONS {
                children.insert(format!("ses_c{i}"), (None, None, false));
            }
        }
        let (tx, _rx) = agents_core::agent_event_channel();
        let mut final_text = String::new();
        let created = |id: &str, title: String| OpenCodeEvent {
            event_type: "session.created".into(),
            session_id: Some(id.into()),
            properties: json!({
                "sessionID": id,
                "info": { "id": id, "parentID": "ses_1", "title": title },
            }),
            directory: None,
            guard: None,
        };
        // Full of live children: new admission refused.
        session
            .map_event(
                &created("ses_new", "t".into()),
                "turn-1",
                &tx,
                &mut final_text,
            )
            .await;
        assert!(!session.children.lock().unwrap().contains_key("ses_new"));
        // One terminal child prunes, admission succeeds, title capped.
        session
            .children
            .lock()
            .unwrap()
            .get_mut("ses_c0")
            .unwrap()
            .2 = true;
        session
            .map_event(
                &created("ses_new", "y".repeat(MAX_CHILD_TITLE_BYTES + 50)),
                "turn-1",
                &tx,
                &mut final_text,
            )
            .await;
        let children = session.children.lock().unwrap();
        assert!(!children.contains_key("ses_c0"));
        assert!(children["ses_new"].1.as_ref().unwrap().len() <= MAX_CHILD_TITLE_BYTES);
    }

    #[tokio::test]
    async fn first_progress_timeout_surfaces_and_aborts() {
        // Serve accepts /event (heartbeats only) and hangs
        // /message (unauthenticated-upstream shape): the turn
        // must fail bounded and send /abort, not hang.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let paths = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let paths_task = paths.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let paths = paths_task.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let text = String::from_utf8_lossy(&buf[..n]).to_string();
                    let path = text.split_whitespace().nth(1).unwrap_or("").to_string();
                    paths.lock().unwrap().push(path.clone());
                    if path == "/event" {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: {\"type\":\"server.heartbeat\",\"properties\":{}}\n\n")
                            .await;
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    } else if path.contains("/abort") {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                            .await;
                    } else {
                        // /message hangs.
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                });
            }
        });
        let mut session = test_session(port, "build", false);
        session.first_progress_timeout = Duration::from_millis(300);
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = tokio::time::timeout(Duration::from_secs(10), session.run("hi", &tx))
            .await
            .expect("turn must settle bounded")
            .unwrap_err();
        assert!(err.to_string().contains("no progress"), "{err}");
        assert!(
            paths.lock().unwrap().iter().any(|p| p.contains("/abort")),
            "abort sent: {:?}",
            paths.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn interrupt_during_event_stream_setup_never_posts_prompt() {
        // The first /event open is delayed when interrupt
        // lands during setup: the turn must settle canceled
        // with no POST /message ever sent, and an idle
        // interrupt afterwards must not cancel the next
        // turn (which posts exactly one prompt).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let paths = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let paths_task = paths.clone();
        let event_opens = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let event_opens_task = event_opens.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let paths = paths_task.clone();
                let event_opens = event_opens_task.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let text = String::from_utf8_lossy(&buf[..n]).to_string();
                    let path = text.split_whitespace().nth(1).unwrap_or("").to_string();
                    paths.lock().unwrap().push(path.clone());
                    if path == "/event" {
                        if event_opens.fetch_add(1, Ordering::SeqCst) == 0 {
                            tokio::time::sleep(Duration::from_millis(600)).await;
                        }
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n",
                            )
                            .await;
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    } else if path.contains("/message") {
                        let body =
                            r#"{"info":{"id":"msg_1"},"parts":[{"type":"text","text":"Hello"}]}"#;
                        let _ = socket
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
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                            .await;
                    }
                });
            }
        });
        let session = std::sync::Arc::new(test_session(port, "build", false));
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run_tx = tx.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &run_tx).await });
        crate::wait_until(
            || paths.lock().unwrap().iter().any(|p| p == "/event"),
            "event stream open never reached mock",
        )
        .await;
        session.interrupt().await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .expect("setup-interrupted turn must settle")
            .unwrap()
            .unwrap();
        assert!(result.canceled, "{result:?}");
        assert!(
            !paths.lock().unwrap().iter().any(|p| p.contains("/message")),
            "prompt POST sent after setup interrupt: {:?}",
            paths.lock().unwrap()
        );
        // Idle interrupt does not cancel the next turn.
        session.interrupt().await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), session.run("hi", &tx))
            .await
            .expect("next turn must settle")
            .unwrap();
        assert!(!result.canceled, "{result:?}");
        assert_eq!(result.final_text, "Hello");
        assert_eq!(
            paths
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.contains("/message"))
                .count(),
            1,
            "exactly the next turn posted a prompt"
        );
    }

    /// Mock serve for progress-deadline tests: `/event` plays
    /// `(delay_ms, payload)` SSE events (repeating the last
    /// one every 50ms when `repeat_last`), `/message` answers
    /// `message_body` after `message_delay` or hangs when
    /// `None`, `/abort` answers 200. Returns the port and the
    /// recorded request paths.
    async fn progress_mock_server(
        events: Vec<(u64, String)>,
        repeat_last: bool,
        message_delay: Duration,
        message_body: Option<String>,
    ) -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let paths = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let paths_task = paths.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let paths = paths_task.clone();
                let events = events.clone();
                let message_body = message_body.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let text = String::from_utf8_lossy(&buf[..n]).to_string();
                    let path = text.split_whitespace().nth(1).unwrap_or("").to_string();
                    paths.lock().unwrap().push(path.clone());
                    if path == "/event" {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n",
                            )
                            .await;
                        for (delay, payload) in &events {
                            tokio::time::sleep(Duration::from_millis(*delay)).await;
                            if socket
                                .write_all(format!("data: {payload}\n\n").as_bytes())
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                        if repeat_last {
                            if let Some((_, payload)) = events.last() {
                                loop {
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                    if socket
                                        .write_all(format!("data: {payload}\n\n").as_bytes())
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    } else if path.starts_with("/global/health") || path.contains("/abort") {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                            .await;
                    } else {
                        tokio::time::sleep(message_delay).await;
                        match &message_body {
                            Some(body) => {
                                let _ = socket
                                    .write_all(
                                        format!(
                                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                            body.len(),
                                            body
                                        )
                                        .as_bytes(),
                                    )
                                    .await;
                            }
                            None => {
                                tokio::time::sleep(Duration::from_secs(30)).await;
                            }
                        }
                    }
                });
            }
        });
        (port, paths)
    }

    #[tokio::test]
    async fn unauth_retry_and_echo_events_do_not_disarm_first_progress_timeout() {
        // The unauthenticated shape: serve emits busy, the
        // user echo, the empty assistant placeholder, then
        // session.status retry carrying the upstream 401
        // while it retries internally; POST /message never
        // returns and no session.error arrives. None of that
        // (nor a foreign session's text on the shared serve)
        // is progress: the turn must fail at the deadline
        // with the 401 detail, send /abort, and not leak a
        // credential the upstream echoed in the retry message.
        let fake_key = format!("sk-{}", "fakefakefake1234");
        let retry = json!({
            "type": "session.status",
            "properties": {
                "sessionID": "ses_1",
                "status": {
                    "type": "retry",
                    "attempt": 1,
                    "message": format!("401 Unauthorized: invalid api key {fake_key}"),
                },
            },
        })
        .to_string();
        let events = vec![
            (
                0,
                json!({"type": "server.connected", "properties": {}}).to_string(),
            ),
            (
                0,
                json!({
                    "type": "session.status",
                    "properties": {"sessionID": "ses_1", "status": {"type": "busy"}},
                })
                .to_string(),
            ),
            (
                0,
                json!({
                    "type": "message.updated",
                    "properties": {"sessionID": "ses_1", "info": {"id": "msg_u", "role": "user"}},
                })
                .to_string(),
            ),
            (
                0,
                json!({
                    "type": "message.part.updated",
                    "properties": {
                        "sessionID": "ses_1",
                        "part": {"id": "prt_u", "messageID": "msg_u", "type": "text", "text": "hi"},
                    },
                })
                .to_string(),
            ),
            (
                0,
                json!({
                    "type": "message.updated",
                    "properties": {"sessionID": "ses_1", "info": {"id": "msg_a", "role": "assistant"}},
                })
                .to_string(),
            ),
            (
                0,
                json!({
                    "type": "message.part.delta",
                    "properties": {
                        "sessionID": "ses_foreign",
                        "part": {"id": "prt_f", "type": "text", "text": "foreign"},
                    },
                })
                .to_string(),
            ),
            (0, retry),
        ];
        let (port, paths) = progress_mock_server(events, true, Duration::ZERO, None).await;
        let mut session = test_session(port, "build", false);
        session.first_progress_timeout = Duration::from_millis(300);
        let (tx, _rx) = agents_core::agent_event_channel();
        let started = tokio::time::Instant::now();
        let err = tokio::time::timeout(Duration::from_secs(10), session.run("hi", &tx))
            .await
            .expect("unauth turn must settle bounded")
            .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5), "{err}");
        let message = err.to_string();
        assert!(message.contains("no progress"), "{message}");
        assert!(message.contains("401 Unauthorized"), "{message}");
        assert!(!message.contains(&fake_key), "{message}");
        assert!(
            paths.lock().unwrap().iter().any(|p| p.contains("/abort")),
            "abort sent: {:?}",
            paths.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn unauth_none_detail_names_missing_env_var() {
        // Retest shape: serve retries upstream and reports
        // the error as a bare `<none>` (no 401 detail), so
        // the no-progress abort was undiagnosable. With a
        // known missing `{env:NAME}` var captured at spawn,
        // the abort names the likely Unauthorized + the var
        // (name only, never a value).
        let retry = json!({
            "type": "session.status",
            "properties": {
                "sessionID": "ses_1",
                "status": { "type": "retry", "attempt": 1, "message": "<none>" },
            },
        })
        .to_string();
        let events = vec![
            (
                0,
                json!({
                    "type": "session.status",
                    "properties": {"sessionID": "ses_1", "status": {"type": "busy"}},
                })
                .to_string(),
            ),
            (0, retry),
        ];
        let (port, paths) = progress_mock_server(events, true, Duration::ZERO, None).await;
        let mut session = test_session(port, "build", false);
        session.first_progress_timeout = Duration::from_millis(300);
        session.server = Some(std::sync::Arc::new(OpenCodeServer {
            id: "opencode".into(),
            binary: crate::common::BinarySlot::default(),
            binary_name: "opencode".into(),
            extra_args: Vec::new(),
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            missing_env: Mutex::new(vec!["LOOP56_UNSET_KEY".to_string()]),
            server: tokio::sync::Mutex::new(None),
            shutdown: std::sync::atomic::AtomicBool::new(false),
            generation: AtomicU64::new(0),
            kill_pending_generation: AtomicU64::new(0),
        }));
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = tokio::time::timeout(Duration::from_secs(10), session.run("hi", &tx))
            .await
            .expect("unauth turn must settle bounded")
            .unwrap_err();
        let message = err.to_string();
        assert!(message.contains("no progress"), "{message}");
        assert!(message.contains("last reported error: <none>"), "{message}");
        assert!(message.contains("likely Unauthorized (401)"), "{message}");
        assert!(message.contains("{env:LOOP56_UNSET_KEY}"), "{message}");
        assert!(
            paths.lock().unwrap().iter().any(|p| p.contains("/abort")),
            "abort sent: {:?}",
            paths.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn meaningful_progress_disarms_first_progress_timeout() {
        // Retry noise, then real assistant text inside the
        // window: the turn may then take longer than the
        // window to finish (long generation/tool run).
        let events = vec![
            (
                0,
                json!({
                    "type": "session.status",
                    "properties": {
                        "sessionID": "ses_1",
                        "status": {"type": "retry", "attempt": 1, "message": "429 slow down"},
                    },
                })
                .to_string(),
            ),
            (
                50,
                json!({
                    "type": "message.part.delta",
                    "properties": {
                        "sessionID": "ses_1",
                        "part": {"id": "prt_1", "type": "text", "text": "Hello"},
                    },
                })
                .to_string(),
            ),
            (
                700,
                json!({
                    "type": "session.idle",
                    "properties": {"sessionID": "ses_1"},
                })
                .to_string(),
            ),
        ];
        let body = r#"{"info":{"id":"msg_1"},"parts":[{"type":"text","text":"Hello"}]}"#;
        let (port, _paths) = progress_mock_server(
            events,
            false,
            Duration::from_millis(800),
            Some(body.to_string()),
        )
        .await;
        let mut session = test_session(port, "build", false);
        session.first_progress_timeout = Duration::from_millis(300);
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = tokio::time::timeout(Duration::from_secs(10), session.run("hi", &tx))
            .await
            .expect("turn must settle")
            .unwrap();
        assert_eq!(result.final_text, "Hello");
    }

    #[tokio::test]
    async fn retry_after_progress_stalls_bounded() {
        // Real progress, then serve drops into retrying a
        // failing upstream with no further output: the stall
        // watch bounds it instead of hanging on the
        // timeout-less POST /message.
        let events = vec![
            (
                0,
                json!({
                    "type": "message.part.delta",
                    "properties": {
                        "sessionID": "ses_1",
                        "part": {"id": "prt_1", "type": "text", "text": "working"},
                    },
                })
                .to_string(),
            ),
            (
                50,
                json!({
                    "type": "session.status",
                    "properties": {
                        "sessionID": "ses_1",
                        "status": {"type": "retry", "attempt": 2, "message": "401 Unauthorized"},
                    },
                })
                .to_string(),
            ),
        ];
        let (port, paths) = progress_mock_server(events, true, Duration::ZERO, None).await;
        let mut session = test_session(port, "build", false);
        session.first_progress_timeout = Duration::from_millis(300);
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = tokio::time::timeout(Duration::from_secs(10), session.run("hi", &tx))
            .await
            .expect("retrying turn must settle bounded")
            .unwrap_err();
        let message = err.to_string();
        assert!(message.contains("no progress"), "{message}");
        assert!(message.contains("401 Unauthorized"), "{message}");
        assert!(
            paths.lock().unwrap().iter().any(|p| p.contains("/abort")),
            "abort sent: {:?}",
            paths.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn chunked_sse_long_line_and_many_lines_parse() {
        // Chunked SSE: one event line split across many small
        // chunks (the pending rescan was quadratic on this)
        // plus several events in a single chunk (the drain
        // was quadratic on that). Both must parse exactly.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let long_text = "x".repeat(200_000);
        let long_event = json!({
            "type": "message.part.updated",
            "properties": {
                "sessionID": "ses_1",
                "part": {"id": "prt_1", "type": "text", "text": long_text},
            },
        })
        .to_string();
        tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut buf = vec![0u8; 8192];
            let _ = socket.read(&mut buf).await;
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
                .await;
            let line = format!("data: {long_event}\n\n");
            for piece in line.as_bytes().chunks(1024) {
                let _ = socket
                    .write_all(format!("{:x}\r\n", piece.len()).as_bytes())
                    .await;
                let _ = socket.write_all(piece).await;
                let _ = socket.write_all(b"\r\n").await;
            }
            let mut many = String::new();
            for i in 0..200 {
                many.push_str(&format!(
                    "data: {{\"type\":\"server.heartbeat\",\"properties\":{{\"n\":{i}}}}}\n\n"
                ));
            }
            many.push_str(
                "data: {\"type\":\"session.idle\",\"properties\":{\"sessionID\":\"ses_1\"}}\n\n",
            );
            let _ = socket
                .write_all(format!("{:x}\r\n", many.len()).as_bytes())
                .await;
            let _ = socket.write_all(many.as_bytes()).await;
            let _ = socket.write_all(b"\r\n0\r\n\r\n").await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let http = OpenCodeHttp::new("127.0.0.1", port);
        let mut stream = http.event_stream().await.unwrap();
        let first = stream.next_event().await.unwrap().unwrap();
        assert_eq!(first.event_type, "message.part.updated");
        assert_eq!(
            first.properties["part"]["text"].as_str().unwrap().len(),
            200_000
        );
        let mut heartbeats = 0;
        loop {
            let event = stream.next_event().await.unwrap().unwrap();
            if event.event_type == "server.heartbeat" {
                heartbeats += 1;
            } else {
                assert_eq!(event.event_type, "session.idle");
                break;
            }
        }
        assert_eq!(heartbeats, 200);
    }

    #[tokio::test]
    async fn abort_run_aborts_reader_marks_dead_and_aborts_serve_turn() {
        // Aborting the turn future detached the SSE reader
        // (leaked on a silent stream) and left the session
        // reusable while serve ran the unseen turn. The run
        // guard aborts the reader, marks dead+closed, clears
        // pending permissions, and sends the bounded abort.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let paths = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let paths_task = paths.clone();
        let event_closed = std::sync::Arc::new(AtomicBool::new(false));
        let event_closed_task = event_closed.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let paths = paths_task.clone();
                let event_closed = event_closed_task.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let text = String::from_utf8_lossy(&buf[..n]).to_string();
                    let path = text.split_whitespace().nth(1).unwrap_or("").to_string();
                    paths.lock().unwrap().push(path.clone());
                    if path == "/event" {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: {\"type\":\"server.connected\",\"properties\":{}}\n\n")
                            .await;
                        // Silent stream: only the reader abort
                        // (socket close) ends this read.
                        let mut buf = [0u8; 64];
                        while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
                        event_closed.store(true, Ordering::SeqCst);
                    } else if path.contains("/abort") {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                            .await;
                    } else {
                        // /message hangs: turn still running.
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                });
            }
        });
        let session = Arc::new(test_session(port, "build", false));
        session
            .pending_permissions
            .lock()
            .unwrap()
            .push(AgentPermissionRequest {
                id: "perm-1".into(),
                provider: "opencode".into(),
                name: "Bash".into(),
                kind: "tool".into(),
                title: None,
                description: None,
                input: None,
                detail: None,
            });
        assert!(!session.is_dead());
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let task = tokio::spawn(async move { run_session.run("hi", &tx).await });
        // Wait until the prompt is on the wire (reader armed).
        crate::wait_until(
            || paths.lock().unwrap().iter().any(|p| p.contains("/message")),
            "prompt never sent",
        )
        .await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(session.is_dead(), "aborted session not marked dead");
        assert!(session.closed.load(Ordering::SeqCst));
        assert!(!session.is_turn_active());
        assert!(session.get_pending_permissions().is_empty());
        // Detached bounded abort reaches serve; reader socket
        // closes instead of leaking on the silent stream.
        crate::wait_until(
            || {
                paths.lock().unwrap().iter().any(|p| p.contains("/abort"))
                    && event_closed.load(Ordering::SeqCst)
            },
            "serve abort not sent or SSE reader leaked",
        )
        .await;
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = session.run("again", &tx).await.unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
    }

    #[tokio::test]
    async fn is_dead_includes_closed() {
        let session = test_session(1, "build", false);
        assert!(!session.is_dead());
        session.closed.store(true, Ordering::SeqCst);
        assert!(session.is_dead(), "closed session must read dead");
        assert!(!session.dead.load(Ordering::SeqCst));
    }

    #[test]
    fn session_error_surfaces_upstream_410_body() {
        let message = session_error_message(&json!({
            "sessionID": "ses_1",
            "error": {
                "name": "APIError",
                "data": {
                    "message": "deprecated",
                    "statusCode": 410,
                    "responseBody": "endpoint gone, use v2"
                }
            }
        }));
        assert!(message.contains("410"), "{message}");
        assert!(message.contains("deprecated"), "{message}");
        let from_message = message_error(&json!({"info": {"error": {
            "name": "APIError",
            "data": {"message": "gone", "statusCode": 410}
        }}}))
        .unwrap();
        assert!(from_message.contains("410"), "{from_message}");
    }

    #[tokio::test]
    async fn bare_default_model_resolves_to_serve_provider() {
        // Custom provider models[0] = bare "xxx": prompt body
        // must carry {providerID, modelID} resolved from serve,
        // not silently omit the model.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let _ = socket.read(&mut buf).await;
                    let body = r#"{"providers":[{"id":"ultra","models":{"xxx":{"id":"xxx"}}}],"default":{}}"#;
                    let _ = socket
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                });
            }
        });
        let session = test_session(port, "build", false);
        let body = session
            .prompt_body_resolved("hi", Some("xxx"), Some("build"), None)
            .await
            .unwrap();
        assert_eq!(body["model"]["providerID"], "ultra");
        assert_eq!(body["model"]["modelID"], "xxx");
        // Prefixed ids pass through without resolution.
        let body = session
            .prompt_body_resolved("hi", Some("ultra/yyy"), Some("build"), None)
            .await
            .unwrap();
        assert_eq!(body["model"]["modelID"], "yyy");
        // A bare id no serve provider offers fails explicitly
        // instead of omitting the model for the serve default.
        let err = session
            .prompt_body_resolved("hi", Some("nope"), Some("build"), None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("could not be resolved")
                && err
                    .to_string()
                    .contains("no OpenCode serve provider offers it"),
            "{err}"
        );
        // Malformed ids fail the same way, before any lookup.
        for malformed in ["/xxx", "ultra/", ""] {
            let err = session
                .prompt_body_resolved("hi", Some(malformed), Some("build"), None)
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("malformed") || err.to_string().contains("empty"),
                "{malformed}: {err}"
            );
        }
    }

    /// Path-aware mock serve offering only `ultra/xxx`, for
    /// model-resolution honesty at create/resume/set/turn.
    async fn model_serve() -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_task = log.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let log = log_task.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first = request.lines().next().unwrap_or("").to_string();
                    log.lock().unwrap().push(first.clone());
                    let body = if first.contains("/config/providers")
                        || first.contains("GET /provider")
                    {
                        r#"{"providers":[{"id":"ultra","models":{"xxx":{"id":"xxx"}}}],"default":{}}"#
                    } else if first.starts_with("POST /session ")
                        || first == "POST /session HTTP/1.1"
                    {
                        r#"{"id":"ses_1"}"#
                    } else {
                        "{}"
                    };
                    let _ = socket
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                });
            }
        });
        (port, log)
    }

    #[tokio::test]
    async fn unresolvable_or_malformed_model_fails_create_resume_set_and_turn() {
        let (port, log) = model_serve().await;
        let client = OpenCodeClient::for_server("127.0.0.1", port);
        let config = |model: &str| AgentSessionConfig {
            provider: "opencode".into(),
            cwd: "/tmp".into(),
            model: Some(model.to_string()),
            ..Default::default()
        };
        // Unresolvable bare: create fails before POST /session,
        // so no session is stamped with a model serve would
        // not run.
        let err = client
            .create_session(&config("nope"))
            .await
            .err()
            .expect("create must fail")
            .to_string();
        assert!(err.contains("could not be resolved"), "{err}");
        assert!(
            !log.lock()
                .unwrap()
                .iter()
                .any(|l| l.starts_with("POST /session")),
            "{:?}",
            log.lock().unwrap()
        );
        // Malformed: create and resume fail on shape alone.
        for malformed in ["/xxx", "ultra/"] {
            let err = client
                .create_session(&config(malformed))
                .await
                .err()
                .expect("create must fail")
                .to_string();
            assert!(err.contains("malformed"), "{malformed}: {err}");
        }
        let handle = crate::common::persistence_handle("opencode".into(), "ses_1".into());
        let err = client
            .resume_session(&handle, &config("nope"))
            .await
            .err()
            .expect("resume must fail")
            .to_string();
        assert!(err.contains("could not be resolved"), "{err}");
        // Resolvable bare and provider/model both create.
        let session = client.create_session(&config("xxx")).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        // set_model: unresolvable/malformed fail and leave the
        // current stamp untouched; resolvable shapes apply.
        for bad in ["nope", "/xxx", "ultra/"] {
            let err = session.set_model(Some(bad)).await.unwrap_err();
            assert!(
                err.to_string().contains("could not be resolved")
                    || err.to_string().contains("malformed"),
                "{bad}: {err}"
            );
            assert_eq!(
                session.get_runtime_info().await.unwrap().model.as_deref(),
                Some("xxx"),
                "{bad} moved the stamp"
            );
        }
        session.set_model(Some("ultra/yyy")).await.unwrap();
        session.set_model(Some("xxx")).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        let resumed = client
            .resume_session(&handle, &config("ultra/yyy"))
            .await
            .unwrap();
        assert_eq!(
            resumed.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/yyy")
        );
        // Turn: a model that became unresolvable (legacy record
        // / serve config change) fails before /message is sent,
        // never running the serve default under its stamp.
        let turn_session = test_session(port, "build", false);
        *turn_session.model.lock().unwrap() = Some("nope".into());
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = turn_session.run("hi", &tx).await.unwrap_err();
        assert!(err.to_string().contains("could not be resolved"), "{err}");
        assert!(
            !log.lock().unwrap().iter().any(|l| l.contains("/message")),
            "{:?}",
            log.lock().unwrap()
        );
        // Lookup itself failing (serve unreachable) is also an
        // explicit resolution error, not an omission.
        let dead = OpenCodeClient::for_server("127.0.0.1", 1);
        let err = dead
            .create_session(&config("xxx"))
            .await
            .err()
            .expect("create must fail")
            .to_string();
        assert!(
            err.contains("could not be resolved") && err.contains("lookup failed"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn kill_child_lock_timeout_latches_and_ensure_honors_it() {
        // kill_child timing out on the server lock used to
        // return silently, leaving the wedged serve installed
        // for the next ensure_http to hand back out. Now it
        // reports false and latches the generation; ensure
        // kills that child instead of reusing it, while a
        // stale latch never kills a fresh replacement.
        fn spawn_sleep() -> tokio::process::Child {
            let mut cmd = tokio::process::Command::new("sleep");
            cmd.arg("30");
            crate::process::configure_provider_child(&mut cmd);
            cmd.spawn().unwrap()
        }
        let server = OpenCodeServer {
            id: "opencode".into(),
            binary: crate::common::BinarySlot::default(),
            binary_name: "/nonexistent/opencode-loop64".into(),
            extra_args: Vec::new(),
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            missing_env: Mutex::new(Vec::new()),
            server: tokio::sync::Mutex::new(None),
            shutdown: std::sync::atomic::AtomicBool::new(false),
            generation: AtomicU64::new(1),
            kill_pending_generation: AtomicU64::new(0),
        };
        *server.server.lock().await = Some((
            OpenCodeHttp::new("127.0.0.1", 1),
            spawn_sleep(),
            Arc::new(Mutex::new(String::new())),
        ));
        // Lock held (spawn/kill in flight): bounded refusal,
        // latch set for the installed generation.
        let held = server.server.lock().await;
        assert!(
            !server
                .kill_child_with_timeout(Duration::from_millis(50))
                .await
        );
        assert_eq!(server.kill_pending_generation.load(Ordering::SeqCst), 1);
        drop(held);
        // Next ensure honors the latch: wedged child killed
        // and slot cleared, then respawn fails on the missing
        // binary instead of returning the wedged http.
        let err = server.ensure_http("/tmp").await.unwrap_err();
        assert!(err.to_string().contains("not found"), "{err}");
        assert!(server.server.lock().await.is_none());
        assert_eq!(server.kill_pending_generation.load(Ordering::SeqCst), 0);
        // A stale latch (older generation) clears without
        // killing the fresh child.
        server.generation.store(2, Ordering::SeqCst);
        server.kill_pending_generation.store(1, Ordering::SeqCst);
        *server.server.lock().await = Some((
            OpenCodeHttp::new("127.0.0.1", 1),
            spawn_sleep(),
            Arc::new(Mutex::new(String::new())),
        ));
        server.ensure_http("/tmp").await.unwrap();
        assert!(server.server.lock().await.is_some());
        assert_eq!(server.kill_pending_generation.load(Ordering::SeqCst), 0);
        assert!(server.kill_child().await);
        assert!(server.server.lock().await.is_none());
    }
}
