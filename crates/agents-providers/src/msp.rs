//! Muse Code provider over the Muse Session Protocol (MSP).
//!
//! Port of the `muse-provider` plugin:
//! `plugins/muse-provider/server/{connection.ts, session.ts, wire.ts,
//! recovery.ts, timeline.ts}` and the vendored protocol spec
//! `msp.d.ts` (generated from Muse Code 1.4.1, "STABLE surface only").
//!
//! MSP is a stable, versioned protocol: `muse serve` speaks
//! newline-delimited JSON-RPC 2.0 over stdio, with an `initialize`
//! handshake whose result carries a schema fingerprint the client checks,
//! and idempotent commands keyed by UUIDv7 `commandId`s.
//!
//! ```text
//! initialize { clientInfo, capabilities: { experimentalApi, requestedCapabilities } }
//!   -> { schema: { fingerprint: "sha256:e0e1..." } }   (mismatch: warn, continue)
//! <notify> initialized {}
//! session/start { workspaceRoot, modelId?, approvalMode, config: { mcpServers } }
//!   -> { session: { sessionId, modelId }, viewCursor }
//! session/resume { sessionId, config } -> same shape
//! view/subscribe { sessionId, cursor }                  (live view stream)
//! view/page { sessionId, cursor, direction: "forward", limit } -> { events, nextCursor }
//! turn/start { commandId, sessionId, input: [{ type: "text", text }],
//!              displayText, ifBusy: "queue" | "steer", reasoningEffort? }
//!   -> { disposition: "started" | "steered", turnId }
//! turn/interrupt { commandId, sessionId, turnId } -> ack
//! approval/listPending { sessionId } -> { approvals, userInputs }
//! approval/decide { approvalId, choiceId, commandId, requirementId, sessionId, feedback? }
//!   ... notifications: turn/completed, view/gap, session/todoListChanged,
//!   session/tokenUsage, session/contextUsage, userInput/requested|settled
//! ```
//!
//! Commands retry (max 3 attempts, 100ms backoff) when the server
//! reports `overloaded` / `backpressured` in `error.data.kind`.
//!
//! View model: the session's timeline is a paged event log keyed by a
//! `viewCursor`. Live notifications carry the new cursor; a `view/gap`
//! means events were missed and the client backfills with `view/page`
//! (TS `recovery.ts`). Page events carry view items (`WireItem`) and
//! deltas (`{ itemId, field: "text" | "output" | "summary.N", delta }`);
//! see `wire.ts` / `timeline.ts`.
//!
//! NOT ported yet: live text streaming from view items (the page-event
//! envelope shape is applied best-effort here — `apply_view_event` —
//! and needs verification against a live `muse serve`), approval and
//! question flows (`userInput/requested` → permission requests),
//! usage (`session/tokenUsage`), subagents (child sessions), skills /
//! slash commands (`session/commands`), and `session/compact`.

use crate::jsonrpc::{json_rpc_error_message, JsonRpcIncoming, JsonRpcTransport};
use crate::process::find_binary;
use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentEventSink, AgentPermissionRequest,
    AgentPermissionResponse, AgentRunResult, AgentSession, AgentSessionConfig, AgentStreamEvent,
    ProviderCatalog,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::{timeout, Duration};

/// Schema fingerprint from the vendored MSP spec (`wire.ts`).
/// A mismatch is a warning, not a failure (TS `connection.initialize`).
pub const MSP_FINGERPRINT: &str =
    "sha256:e0e163db6ccf00dbe68402ce55d6319b3edc33c421f31e9583b587b2de8a118f";

/// Tick for re-checking the cancel flag while a turn runs.
const RECV_TICK_MS: u64 = 100;
/// Max command attempts (TS `connection.command`: initial + 2 retries).
const COMMAND_MAX_ATTEMPTS: u32 = 3;

/// Largest server-supplied id/cursor (`sessionId`,
/// `viewCursor`, `nextCursor`, `turnId`, the `view/gap`
/// `after` cursor, a resumed `modelId`, wire item ids)
/// retained or echoed back to the server. One provider
/// stdio line may be 100 MiB, and these values are stored
/// for the session's life (native id, view cursor, native
/// turn id), stamped into persistence/runtime info, or
/// echoed in `view/subscribe` / `view/page` /
/// `turn/interrupt` requests: uncapped, a hostile or
/// broken server pins a frame-sized string per field and
/// makes the client re-send it. Real ids/cursors are
/// short; past the cap extraction refuses with a provider
/// error (the caller kills the child / closes the session)
/// and the value is neither stored nor echoed — the error
/// names the field and the cap, never the value.
const MAX_MSP_ID_BYTES: usize = agents_core::MAX_PROVIDER_ID_BYTES;
/// The steer-disposition warning line. Both fields are
/// server-supplied: bounded + sanitized through `log_field`
/// so a hostile disposition/session id cannot forge log
/// lines or flood stderr. Ordinary values render exactly
/// as before.
fn steer_disposition_warning(disposition: &str, session_id: &str) -> String {
    format!(
        "warning: MSP steer disposition '{}' for session {}; prompt accepted as a new turn, not folded",
        agents_text::log_sanitize::log_field(disposition),
        agents_text::log_sanitize::log_field(session_id)
    )
}

/// Extract one id/cursor field under [`MAX_MSP_ID_BYTES`]:
/// `Ok(Some(_))` for a string within the cap, `Ok(None)`
/// for an absent/non-string value (the caller's existing
/// missing-field rule applies), `Err` for an over-cap
/// string. The value is borrowed, so an over-cap string is
/// never cloned into retained state.
fn msp_capped_id<'a>(value: Option<&'a Value>, field: &str) -> Result<Option<&'a str>> {
    match value.and_then(Value::as_str) {
        Some(id) if id.len() > MAX_MSP_ID_BYTES => Err(AgentsError::provider(
            "muse",
            format!("MSP {field} exceeds the {MAX_MSP_ID_BYTES} byte id/cursor cap"),
        )),
        other => Ok(other),
    }
}

/// Generate a UUIDv7 (RFC 9562): 48-bit unix-ms timestamp, version 7,
/// variant 10, random rest. Randomness comes from `/dev/urandom` with a
/// time-based fallback; no `rand` dependency is available in this workspace.
pub fn new_uuid_v7() -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut rand = [0u8; 10];
    fill_random(&mut rand);
    let mut bytes = [0u8; 16];
    bytes[0..6].copy_from_slice(&ms.to_be_bytes()[2..8]);
    bytes[6] = 0x70 | (rand[0] & 0x0f);
    bytes[7] = rand[1];
    bytes[8] = 0x80 | (rand[2] & 0x3f);
    bytes[9..16].copy_from_slice(&rand[3..10]);
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]
    )
}

fn fill_random(buf: &mut [u8]) {
    use std::io::Read;
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        if f.read_exact(buf).is_ok() {
            return;
        }
    }
    // Fallback: xorshift over time + pid (unix-only path already failed).
    let mut x = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x9e3779b97f4a7c15)
        ^ ((std::process::id() as u64) << 32);
    for b in buf.iter_mut() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *b = (x & 0xff) as u8;
    }
}

/// True when a raw JSON-RPC error is retryable (TS `connection.command`).
pub fn is_retryable_error(error: &Value) -> bool {
    matches!(
        error
            .get("data")
            .and_then(|d| d.get("kind"))
            .and_then(|k| k.as_str()),
        Some("overloaded") | Some("backpressured")
    )
}

/// Build the `initialize` params (TS `connection.initialize`).
pub fn initialize_params() -> Value {
    json!({
        "clientInfo": { "name": "agents-core", "version": "0.1.0" },
        "capabilities": {
            "experimentalApi": true,
            "requestedCapabilities": ["sessionMcp", "sessionListStream"],
        },
    })
}

/// Build the `session/start` params (TS `session.ts`).
pub fn session_start_params(cwd: &str, model: Option<&str>) -> Value {
    let mut params = json!({
        "workspaceRoot": cwd,
        "approvalMode": "onRequest",
        "config": { "mcpServers": [] },
    });
    if let Some(model) = model {
        params["modelId"] = json!(model);
    }
    params
}

/// A view item from the MSP view log (TS `WireItem` in `wire.ts`, subset
/// of the fields this module reads).
#[derive(Debug, Clone, Default)]
pub struct MspWireItem {
    pub item_id: String,
    pub kind: String,
    pub status: String,
    pub text: String,
    pub tool: String,
    pub args: String,
    pub call_id: Option<String>,
    pub turn_id: Option<String>,
}

impl MspWireItem {
    pub fn from_value(value: &Value) -> Self {
        let s = |key: &str| {
            value
                .get(key)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string()
        };
        // Ids are capped like every other extracted id (see
        // MAX_MSP_ID_BYTES): this constructor has no error
        // path, so an over-cap id reads as absent instead of
        // being retained and echoed into timeline events.
        let capped = |key: &str| {
            value
                .get(key)
                .and_then(|v| v.as_str())
                .filter(|id| id.len() <= MAX_MSP_ID_BYTES)
        };
        MspWireItem {
            item_id: capped("itemId").unwrap_or("").to_string(),
            kind: s("kind"),
            status: s("status"),
            text: value
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            tool: s("tool"),
            args: s("args"),
            call_id: capped("callId").map(str::to_string),
            turn_id: capped("turnId").map(str::to_string),
        }
    }
}

/// MSP transport: JSON-RPC over `muse serve` stdio, plus the initialize
/// handshake and idempotent commands.
pub struct MspTransport {
    inner: Arc<JsonRpcTransport>,
    next_req: AtomicU64,
    fingerprint_mismatch: AtomicBool,
}

impl MspTransport {
    /// Spawn `muse serve` and start the reader task.
    pub async fn spawn(
        binary: &std::path::Path,
        args: &[String],
        cwd: &str,
    ) -> Result<(
        Arc<Self>,
        crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    )> {
        let (inner, incoming) = JsonRpcTransport::spawn(binary, args, cwd, "muse").await?;
        Ok((
            Arc::new(MspTransport {
                inner,
                next_req: AtomicU64::new(1),
                fingerprint_mismatch: AtomicBool::new(false),
            }),
            incoming,
        ))
    }

    /// Run the `initialize` handshake and check the schema fingerprint.
    /// A mismatch sets [`MspTransport::fingerprint_mismatch`] and the
    /// session continues (TS only logs it).
    pub async fn initialize(&self) -> Result<()> {
        let result = self
            .inner
            .request_timeout("initialize", initialize_params(), crate::SETUP_RPC_TIMEOUT)
            .await?;
        let fingerprint = result
            .get("schema")
            .and_then(|s| s.get("fingerprint"))
            .and_then(|f| f.as_str());
        if fingerprint != Some(MSP_FINGERPRINT) {
            self.fingerprint_mismatch.store(true, Ordering::SeqCst);
        }
        self.inner.notify("initialized", json!({})).await?;
        Ok(())
    }

    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Redacted bounded stderr suffix for process-ended errors.
    pub fn stderr_suffix(&self) -> String {
        self.inner.stderr_suffix()
    }

    pub fn fingerprint_mismatch(&self) -> bool {
        self.fingerprint_mismatch.load(Ordering::SeqCst)
    }

    /// A standard idempotent command: params gain a UUIDv7 `commandId`;
    /// `overloaded` / `backpressured` errors retry up to 3 attempts.
    pub async fn command(&self, method: &str, params: Value) -> Result<Value> {
        self.command_inner(method, params, None).await
    }

    /// `command` with a per-attempt deadline (pending waiter
    /// removed on expiry); for interrupt, where a wedged server
    /// must not hang the turn loop.
    pub async fn command_timeout(
        &self,
        method: &str,
        params: Value,
        limit: Duration,
    ) -> Result<Value> {
        self.command_inner(method, params, Some(limit)).await
    }

    async fn command_inner(
        &self,
        method: &str,
        params: Value,
        limit: Option<Duration>,
    ) -> Result<Value> {
        let mut params = params;
        if let Some(obj) = params.as_object_mut() {
            obj.insert("commandId".to_string(), json!(new_uuid_v7()));
        }
        for attempt in 0..COMMAND_MAX_ATTEMPTS {
            let attempt_result = match limit {
                Some(limit) => {
                    self.inner
                        .request_raw_timeout(method, params.clone(), limit)
                        .await
                }
                None => self.inner.request_raw(method, params.clone()).await,
            };
            match attempt_result {
                Ok(value) => return Ok(value),
                Err(error) => {
                    if is_retryable_error(&error) && attempt + 1 < COMMAND_MAX_ATTEMPTS {
                        tokio::time::sleep(Duration::from_millis(100 * (attempt + 1) as u64)).await;
                        continue;
                    }
                    return Err(AgentsError::provider(
                        "muse",
                        json_rpc_error_message(&error),
                    ));
                }
            }
        }
        Err(AgentsError::provider("muse", "command retries exhausted"))
    }

    /// A plain request with a response-wait deadline (used
    /// for `view/page`, which is not a command): a server
    /// that never answers must fail bounded instead of
    /// hanging the turn loop that awaits the page. The
    /// pending waiter is removed on expiry, so a late
    /// response resolves into the void.
    pub async fn request_timeout(
        &self,
        method: &str,
        params: Value,
        limit: Duration,
    ) -> Result<Value> {
        let id = Value::String(format!(
            "req-{}",
            self.next_req.fetch_add(1, Ordering::SeqCst)
        ));
        self.inner
            .request_with_id_raw_timeout(id, method, params, limit)
            .await
            .map_err(|e| AgentsError::provider("muse", json_rpc_error_message(&e)))
    }

    pub async fn notify(&self, method: &str, params: Value) -> Result<()> {
        self.inner.notify(method, params).await
    }

    pub fn kill_child(&self) {
        self.inner.kill_child();
    }
}

/// A Muse client.
pub struct MspClient {
    /// Resolved at construction; re-resolved while missing
    /// (installed since; bare-name misses negative-cached
    /// briefly) at is_available/create/resume.
    binary: crate::common::BinarySlot,
    args: Vec<String>,
}

impl MspClient {
    // new() scans PATH/env for the provider binary; Default would hide that.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        MspClient {
            binary: crate::common::BinarySlot::new(find_binary("muse"), "muse"),
            // TS defaults: sandbox disabled, workspace trust enabled.
            args: vec![
                "serve".to_string(),
                "--disable-sandbox".to_string(),
                "--trust-workspace".to_string(),
            ],
        }
    }

    /// Build a client around an explicit command (tests use a mock script).
    pub fn with_command(binary: PathBuf, args: Vec<String>) -> Self {
        MspClient {
            binary: crate::common::BinarySlot::resolved(binary),
            args,
        }
    }
}

/// Single capability constructor: client and session advertise
/// the same flags.
fn msp_caps() -> &'static AgentCapabilityFlags {
    static CAPS: std::sync::OnceLock<AgentCapabilityFlags> = std::sync::OnceLock::new();
    CAPS.get_or_init(|| AgentCapabilityFlags {
        supports_session_persistence: true,
        // Mode is never sent: session/start hardcodes
        // approvalMode "onRequest" and no proven mapping
        // from a mode id to an approvalMode is wired, so
        // only the default mode is accepted (validate_msp_mode)
        // and dynamic modes are not claimed.
        supports_dynamic_modes: false,
        // session/start + session/resume send mcpServers: []
        // and no proven shape carries the configured servers:
        // reject them, never drop.
        supports_mcp_servers: false,
        // No proven MSP system prompt shape is wired
        // in-tree: reject, never silently drop.
        supports_system_prompt: Some(false),
        // No proven MSP thinking/reasoning shape is wired
        // in-tree: reject, never silently drop.
        supports_thinking_option: Some(false),
        // No proven MSP providerOptions shape is wired
        // in-tree: reject non-null values, never drop them.
        supports_provider_options: Some(false),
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

/// MSP catalog modes: only `default`. The mode id is never
/// sent on the wire — `session/start` hardcodes
/// `approvalMode: "onRequest"` and no proven mapping from a
/// mode id (`ask`/`strict`/`full-access`) to an MSP
/// approvalMode is wired in-tree — so publishing those modes
/// claimed a selection the session would silently not apply.
/// The MSP client is library-only and unproven against a
/// live Muse host, so even `default`'s unattended semantics
/// are unknown — `is_unattended: None` (absent on the wire),
/// never a guessed attended `false`.
fn msp_modes() -> Vec<AgentMode> {
    vec![crate::common::mode("default", "Default", None)]
}

/// Reject any non-default mode at create/resume/set: it
/// cannot reach the provider (see [`msp_modes`]), so
/// accepting it would stamp runtime info the session never
/// applied. Previously catalogued ids get the explicit
/// not-deliverable error; anything else is unknown.
fn validate_msp_mode(mode_id: Option<&str>) -> Result<()> {
    match mode_id {
        None | Some("default") => Ok(()),
        Some(mode @ ("ask" | "strict" | "full-access")) => {
            Err(AgentsError::InvalidConfig(format!(
 "mode '{mode}' cannot be applied on provider 'muse': no proven MSP approvalMode mapping is wired for this driver (session/start always sends approvalMode 'onRequest'), so only the 'default' mode is accepted (docs/providers.md capability matrix)"
            )))
        }
        Some(_) => crate::common::validate_mode("muse", &msp_modes(), mode_id),
    }
}

impl MspClient {
    async fn create_inner(&self, config: &AgentSessionConfig) -> Result<Arc<MspSession>> {
        self.validate_provider_options(config.provider_options.as_ref())?;
        self.validate_system_prompt(config.system_prompt.as_deref())?;
        self.validate_mcp_servers(config.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            config.thinking_option_id.as_deref(),
            config.model.as_deref(),
            None,
        )?;
        validate_msp_mode(config.mode_id.as_deref())?;
        let binary = crate::common::resolve_binary(&self.binary, "muse").ok_or_else(|| {
            AgentsError::ProviderUnavailable(
                "provider 'muse' CLI binary 'muse' not found on PATH".to_string(),
            )
        })?;
        let (transport, mut incoming) =
            MspTransport::spawn(&binary, &self.args, &config.cwd).await?;
        // Drain setup-phase incoming so a flooding child cannot
        // fill the bounded channel and strand responses.
        if let Err(e) = crate::jsonrpc::drain_while(&mut incoming, transport.initialize()).await {
            transport.kill_child();
            return Err(e);
        }
        let started = crate::jsonrpc::drain_while(
            &mut incoming,
            transport.command_timeout(
                "session/start",
                session_start_params(&config.cwd, config.model.as_deref()),
                crate::SETUP_RPC_TIMEOUT,
            ),
        )
        .await;
        let started = match started {
            Ok(v) => v,
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        let native_id = match msp_capped_id(
            started.get("session").and_then(|s| s.get("sessionId")),
            "session/start sessionId",
        ) {
            Ok(Some(id)) => id.to_string(),
            Ok(None) => {
                transport.kill_child();
                return Err(AgentsError::provider(
                    "muse",
                    "MSP session/start gave no sessionId",
                ));
            }
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        let view_cursor = match msp_capped_id(started.get("viewCursor"), "session/start viewCursor")
        {
            Ok(cursor) => cursor.map(str::to_string),
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        // Subscribe to the live view stream; a failure here must not fail
        // session creation — the turn loop backfills via view/page instead.
        if let Some(cursor) = &view_cursor {
            let _ = crate::jsonrpc::drain_while(
                &mut incoming,
                transport.command_timeout(
                    "view/subscribe",
                    json!({ "sessionId": native_id, "cursor": cursor }),
                    crate::SETUP_RPC_TIMEOUT,
                ),
            )
            .await;
        }
        Ok(Arc::new(MspSession {
            native_id,
            view_cursor: Mutex::new(view_cursor),
            transport,
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            active_turn_id: Arc::new(Mutex::new(None)),
            native_turn_id: Arc::new(Mutex::new(None)),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(config.model.clone()),
            mode: Mutex::new(
                config
                    .mode_id
                    .clone()
                    .unwrap_or_else(|| "default".to_string()),
            ),
            backfill_timeout: crate::SETUP_RPC_TIMEOUT,
        }))
    }
}

#[async_trait]
impl AgentClient for MspClient {
    fn provider(&self) -> &str {
        "muse"
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        msp_caps()
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        Ok(self.create_inner(config).await?)
    }

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        self.validate_provider_options(overrides.provider_options.as_ref())?;
        self.validate_system_prompt(overrides.system_prompt.as_deref())?;
        self.validate_mcp_servers(overrides.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            overrides.thinking_option_id.as_deref(),
            overrides.model.as_deref(),
            None,
        )?;
        validate_msp_mode(overrides.mode_id.as_deref())?;
        // Foreign/blank handles are stale before any spawn.
        let session_id = crate::common::resume_handle_id("muse", None, "Muse", handle, false)?;
        let binary = crate::common::resolve_binary(&self.binary, "muse").ok_or_else(|| {
            AgentsError::ProviderUnavailable(
                "provider 'muse' CLI binary 'muse' not found on PATH".to_string(),
            )
        })?;
        let (transport, mut incoming) =
            MspTransport::spawn(&binary, &self.args, &overrides.cwd).await?;
        if let Err(e) = crate::jsonrpc::drain_while(&mut incoming, transport.initialize()).await {
            transport.kill_child();
            return Err(e);
        }
        let resumed = crate::jsonrpc::drain_while(
            &mut incoming,
            transport.command_timeout(
                "session/resume",
                json!({ "sessionId": session_id, "config": { "mcpServers": [] } }),
                crate::SETUP_RPC_TIMEOUT,
            ),
        )
        .await
        .map_err(|e| {
            transport.kill_child();
            crate::common::resume_error("muse", e)
        })?;
        let native_id = match msp_capped_id(
            resumed.get("session").and_then(|s| s.get("sessionId")),
            "session/resume sessionId",
        ) {
            Ok(Some(id)) => id.to_string(),
            Ok(None) => {
                transport.kill_child();
                return Err(AgentsError::provider(
                    "muse",
                    "MSP session/resume gave no sessionId",
                ));
            }
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        // session/resume carries no modelId: the resumed
        // session keeps the model it was created with. Stamp
        // only what the server reports, and refuse a
        // requested model it does not confirm instead of
        // stamping the request locally (the live set_model
        // refusal is the same rule).
        let resumed_model = match msp_capped_id(
            resumed.get("session").and_then(|s| s.get("modelId")),
            "session/resume modelId",
        ) {
            Ok(model) => model.map(str::to_string),
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        if let Some(requested) = overrides.model.as_deref() {
            if resumed_model.as_deref() != Some(requested) {
                transport.kill_child();
                return Err(AgentsError::InvalidConfig(format!(
 "model '{requested}' cannot be applied on resume of provider 'muse': session/resume sends no model and the resumed session reports model '{}'; start a new session with the desired model (docs/providers.md capability matrix)",
                    resumed_model.as_deref().unwrap_or("none")
                )));
            }
        }
        let view_cursor =
            match msp_capped_id(resumed.get("viewCursor"), "session/resume viewCursor") {
                Ok(cursor) => cursor.map(str::to_string),
                Err(e) => {
                    transport.kill_child();
                    return Err(e);
                }
            };
        Ok(Arc::new(MspSession {
            native_id,
            view_cursor: Mutex::new(view_cursor),
            transport,
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            active_turn_id: Arc::new(Mutex::new(None)),
            native_turn_id: Arc::new(Mutex::new(None)),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(resumed_model),
            mode: Mutex::new(
                overrides
                    .mode_id
                    .clone()
                    .unwrap_or_else(|| "default".to_string()),
            ),
            backfill_timeout: crate::SETUP_RPC_TIMEOUT,
        }))
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        // Models come from the Muse configuration (`catalog` in the TS
        // plugin); v1 reports an incomplete catalog.
        Ok(ProviderCatalog {
            models: vec![],
            modes: msp_modes(),
            default_mode_id: Some("default".into()),
            incomplete: Some(true),
        })
    }

    async fn is_available(&self) -> bool {
        crate::common::resolve_binary(&self.binary, "muse").is_some()
    }
}

/// One Muse session.
pub struct MspSession {
    native_id: String,
    view_cursor: Mutex<Option<String>>,
    transport: Arc<MspTransport>,
    incoming: Arc<Mutex<Option<crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>>>>,
    cancelled: AtomicBool,
    interrupt_epoch: crate::common::InterruptEpoch,
    closed: Arc<AtomicBool>,
    active_turn_id: Arc<Mutex<Option<String>>>,
    native_turn_id: Arc<Mutex<Option<String>>>,
    turn_counter: AtomicU64,
    model: Mutex<Option<String>>,
    mode: Mutex<String>,
    /// Per-page `view/page` response deadline (tests shrink it).
    backfill_timeout: Duration,
}

/// Retained-byte budget shared by backfill `pending` and
/// collected page events (the transport channel's 64 MiB).
const MAX_BACKFILL_BYTES: usize = 64 * 1024 * 1024;

/// Charge one collected page event against the backfill
/// retained budget. Retained, not serialized: a dense event
/// (`[0,0,…]`, two serialized bytes per element) pins a full
/// `Value` slot per element, so serialized charging let a
/// page far under the 64 MiB budget retain many times it.
/// The walk caps at the remaining budget, so refusing costs
/// a bounded prefix walk. `None` = over budget.
fn charge_backfill_event(retained_bytes: usize, event: &Value) -> Option<usize> {
    let remaining = MAX_BACKFILL_BYTES.checked_sub(retained_bytes)?;
    let charge = agents_core::retained_len_capped(event, remaining);
    (charge <= remaining).then_some(retained_bytes + charge)
}

/// Charge one incoming message buffered into backfill
/// `pending` against the same retained budget, method, params,
/// and (for requests) the retained id included — the same
/// dense-`Value` undercount as [`charge_backfill_event`]
/// applied to a params tree moved out of the byte-bounded
/// transport channel (which released its transport charge;
/// only the shared parse guard travelled with it, at 8x this
/// budget). Components charge sequentially against the
/// remaining budget so an over-budget component stops the
/// walk. `None` = over budget.
fn charge_backfill_incoming(retained_bytes: usize, msg: &JsonRpcIncoming) -> Option<usize> {
    let remaining = MAX_BACKFILL_BYTES.checked_sub(retained_bytes)?;
    // Sequential per-component charging against what is
    // left: each walk caps at the remaining budget.
    fn charge_value(left: &mut usize, value: &Value) -> bool {
        let charge = agents_core::retained_len_capped(value, *left);
        if charge > *left {
            return false;
        }
        *left -= charge;
        true
    }
    let mut left = remaining;
    let method = match msg {
        JsonRpcIncoming::Notification { method, .. } | JsonRpcIncoming::Request { method, .. } => {
            method
        }
    };
    let method_charge = agents_core::retained_len_capped(method, left);
    if method_charge > left {
        return None;
    }
    left -= method_charge;
    let fits = match msg {
        JsonRpcIncoming::Notification { params, .. } => charge_value(&mut left, params),
        JsonRpcIncoming::Request { id, params, .. } => {
            charge_value(&mut left, params) && charge_value(&mut left, id)
        }
    };
    fits.then_some(MAX_BACKFILL_BYTES - left)
}

impl MspSession {
    fn timeline_event(&self, turn_id: &str, kind: agents_core::TimelineKind) -> AgentStreamEvent {
        crate::common::timeline_event("muse", turn_id, kind)
    }

    /// Backfill missed view events after a `view/gap` (TS `recovery.ts`).
    /// Returns the collected page events for the caller to apply.
    /// Incoming is consumed while each page is awaited — a flood
    /// filling the bounded channel would otherwise strand the
    /// page response behind it — and buffered into `pending`
    /// (bounded; overflow is a provider error, not unbounded
    /// memory) for the turn loop to process after the page
    /// events, so a `turn/completed` arriving mid-backfill is
    /// not lost. Total pages/events are capped: a server that
    /// always returns a next cursor must not loop forever.
    async fn backfill(
        &self,
        after: Option<String>,
        incoming: &mut crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
        pending: &mut VecDeque<JsonRpcIncoming>,
    ) -> Result<Vec<Value>> {
        const MAX_BACKFILL_PAGES: usize = 1000;
        const MAX_BACKFILL_EVENTS: usize = 100_000;
        const MAX_PENDING_INCOMING: usize = 4096;
        // Count caps alone retained GiB: one stdio line may
        // be 100 MiB, and moving a message from the
        // byte-bounded transport channel into `pending`
        // released its transport charge. Retained pending +
        // collected events share the transport's 64 MiB
        // budget, charged per retained node
        // (`charge_backfill_incoming` / `charge_backfill_event`),
        // not per serialized byte; overflow is a provider
        // error. Pending carried in from an earlier backfill
        // charges against the same budget before any page is
        // requested.
        let mut retained_bytes: usize = 0;
        for msg in pending.iter() {
            retained_bytes = charge_backfill_incoming(retained_bytes, msg).ok_or_else(|| {
                AgentsError::provider("muse", "incoming flood during view backfill")
            })?;
        }
        let mut cursor = after.or_else(|| self.view_cursor.lock().unwrap().clone());
        // The starting cursor is echoed in every view/page
        // request: refuse an over-cap one (a view/gap `after`
        // or a stored cursor) before it is sent, and kill +
        // close — cursor state from a server that mints
        // frame-sized cursors cannot be trusted to resync.
        if cursor
            .as_deref()
            .is_some_and(|cursor| cursor.len() > MAX_MSP_ID_BYTES)
        {
            self.closed.store(true, Ordering::SeqCst);
            self.transport.kill_child();
            return Err(AgentsError::provider(
                "muse",
                format!("MSP view/page cursor exceeds the {MAX_MSP_ID_BYTES} byte id/cursor cap"),
            ));
        }
        let mut collected = Vec::new();
        for _ in 0..MAX_BACKFILL_PAGES {
            // Interrupt/close must not wait on a page that may
            // never come: the caller re-enters its cancel path
            // (turn/interrupt ack, or kill before acceptance)
            // when this returns interrupted.
            if self.cancelled.load(Ordering::SeqCst) {
                return Err(AgentsError::provider("muse", "turn interrupted"));
            }
            let mut page_fut = Box::pin(self.transport.request_timeout(
                "view/page",
                json!({
                    "sessionId": self.native_id,
                    "cursor": cursor,
                    "direction": "forward",
                    "limit": 1000,
                }),
                self.backfill_timeout,
            ));
            let mut page = loop {
                if self.cancelled.load(Ordering::SeqCst) {
                    // Dropping page_fut removes its pending
                    // waiter; a late page response then
                    // resolves into the void.
                    return Err(AgentsError::provider("muse", "turn interrupted"));
                }
                tokio::select! {
                    biased;
                    page = &mut page_fut => match page {
                        Ok(page) => break page,
                        Err(e) => {
                            if e.to_string().contains("view/page timed out") {
                                // Wedged server: the turn may
                                // still be running unseen, so
                                // kill + close instead of
                                // leaving a reusable session
                                // whose stale completion could
                                // settle the next turn.
                                self.closed.store(true, Ordering::SeqCst);
                                self.transport.kill_child();
                            }
                            return Err(e);
                        }
                    },
                    msg = timeout(Duration::from_millis(RECV_TICK_MS), incoming.recv()) => match msg {
                        Ok(Some(msg)) => {
                            let charged = charge_backfill_incoming(retained_bytes, &msg);
                            if pending.len() >= MAX_PENDING_INCOMING || charged.is_none() {
                                return Err(AgentsError::provider(
                                    "muse",
                                    "incoming flood during view backfill",
                                ));
                            }
                            retained_bytes = charged.unwrap();
                            pending.push_back(msg);
                        }
                        Ok(None) => {
                            return Err(AgentsError::provider(
                                "muse",
                                format!(
                                    "MSP process ended during view backfill{}",
                                    self.transport.stderr_suffix()
                                ),
                            ));
                        }
                        Err(_) => {} // tick: re-check the cancel flag
                    },
                }
            };
            if let Some(events) = page.get_mut("events").and_then(|v| v.as_array_mut()) {
                for event in events.iter_mut() {
                    // Charge before taking: an over-budget
                    // event refuses with the page dropped
                    // whole, never half-collected. Taking by
                    // value (no clone) keeps the page tree and
                    // the collected tree from pinning the same
                    // event twice while the page is alive.
                    retained_bytes =
                        charge_backfill_event(retained_bytes, event).ok_or_else(|| {
                            AgentsError::provider("muse", "view backfill byte cap exceeded")
                        })?;
                    collected.push(std::mem::take(event));
                }
                if collected.len() > MAX_BACKFILL_EVENTS {
                    return Err(AgentsError::provider(
                        "muse",
                        "view backfill event cap exceeded",
                    ));
                }
            }
            // nextCursor is retained as the paging cursor,
            // echoed in the next view/page, and finally stored
            // as the view cursor: cap it at extraction, never
            // store or echo an over-cap value.
            let next = match msp_capped_id(page.get("nextCursor"), "view/page nextCursor") {
                Ok(next) => next.map(str::to_string),
                Err(e) => {
                    self.closed.store(true, Ordering::SeqCst);
                    self.transport.kill_child();
                    return Err(e);
                }
            };
            match next {
                Some(next) => cursor = Some(next),
                None => {
                    if let Some(cursor) = cursor {
                        *self.view_cursor.lock().unwrap() = Some(cursor);
                    }
                    return Ok(collected);
                }
            }
        }
        Err(AgentsError::provider(
            "muse",
            "view backfill page cap exceeded",
        ))
    }

    /// Apply one view-log event to the timeline (best-effort shape: the
    /// page-event envelope carries `item` (a `WireItem`) and/or `delta`
    /// (`{ itemId, field, delta }`); see `wire.ts` / `timeline.ts`).
    /// Returns true when the event completed the active turn.
    fn apply_view_event(
        &self,
        event: &Value,
        turn_id: &str,
        events: &AgentEventSink,
        final_text: &mut String,
    ) {
        if let Some(item) = event.get("item") {
            let wire = MspWireItem::from_value(item);
            match wire.kind.as_str() {
                "toolCall" => {
                    let _ = events.send(self.timeline_event(
                        turn_id,
                        agents_core::TimelineKind::ToolCall {
                            call_id: wire.call_id.clone().unwrap_or_else(|| wire.item_id.clone()),
                            name: if wire.tool.is_empty() {
                                wire.kind.clone()
                            } else {
                                wire.tool.clone()
                            },
                            input: serde_json::from_str(&wire.args).ok(),
                            status: Some(wire.status.clone()),
                            error: None,
                        },
                    ));
                }
                _ => {
                    if !wire.text.is_empty() {
                        agents_core::push_bounded_final_text(final_text, &wire.text);
                        let _ = events.send(self.timeline_event(
                            turn_id,
                            agents_core::TimelineKind::AssistantMessage {
                                message_id: wire.item_id.clone(),
                                text: wire.text.clone(),
                            },
                        ));
                    }
                }
            }
        }
        if let Some(delta) = event.get("delta") {
            let field = delta.get("field").and_then(|v| v.as_str());
            let text = delta.get("delta").and_then(|v| v.as_str());
            if let (Some("text"), Some(text)) = (field, text) {
                agents_core::push_bounded_final_text(final_text, text);
                // Same id cap as the wire item ids: an
                // over-cap itemId falls back to the turn-local
                // message id instead of being echoed into the
                // timeline event.
                let message_id = delta
                    .get("itemId")
                    .and_then(|v| v.as_str())
                    .filter(|id| id.len() <= MAX_MSP_ID_BYTES)
                    .unwrap_or("")
                    .to_string();
                let _ = events.send(self.timeline_event(
                    turn_id,
                    agents_core::TimelineKind::AssistantMessage {
                        message_id: if message_id.is_empty() {
                            format!("{turn_id}-msg")
                        } else {
                            message_id
                        },
                        text: text.to_string(),
                    },
                ));
            }
        }
    }
}

#[async_trait]
impl AgentSession for MspSession {
    fn provider(&self) -> &str {
        "muse"
    }

    fn id(&self) -> Option<String> {
        None
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        msp_caps()
    }

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider("muse", "session is closed"));
        }
        // Claim the turn slot before resetting shared flags.
        // Abandon-posture guard: aborting the turn future
        // marks the session dead (closed + child killed +
        // active ids cleared) instead of dropping the
        // receiver and wedging the slot empty.
        let interrupt_epoch = self.interrupt_epoch.capture();
        let abandon_transport = self.transport.clone();
        let abandon_closed = self.closed.clone();
        let abandon_active = self.active_turn_id.clone();
        let abandon_native = self.native_turn_id.clone();
        let mut incoming = crate::common::ReceiverGuard::take_abandon(&self.incoming, move || {
            abandon_closed.store(true, Ordering::SeqCst);
            *abandon_active
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
            *abandon_native
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
            abandon_transport.kill_child();
        })
        .ok_or_else(|| AgentsError::provider("muse", "MSP session already has a running turn"))?;
        self.cancelled.store(false, Ordering::SeqCst);
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id("muse", turn_no);
        *self.active_turn_id.lock().unwrap() = Some(turn_id.clone());
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: "muse".to_string(),
            turn_id: Some(turn_id.clone()),
        });
        // Interrupt landed after the claim, before the
        // turn/start dispatch: settle canceled without
        // sending it (and without killing the child the
        // pre-acceptance cancel path below would kill).
        if self.interrupt_epoch.changed_since(interrupt_epoch) {
            incoming.restore();
            *self.active_turn_id.lock().unwrap() = None;
            *self.native_turn_id.lock().unwrap() = None;
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: "muse".to_string(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id: self.native_id.clone(),
                final_text: String::new(),
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        // Acceptance is awaited concurrently with incoming
        // processing in the loop below (same flood residual as
        // Codex): awaiting it without consuming incoming strands
        // the response behind a filled bounded channel, and
        // discarding pre-acceptance traffic could lose view
        // events or the completion itself. Failure restores the
        // receiver via the shared outcome path.
        let mut acceptance = Some(Box::pin(self.transport.command_timeout(
            "turn/start",
            json!({
                "sessionId": self.native_id,
                "input": [{ "type": "text", "text": prompt }],
                "displayText": prompt,
                "ifBusy": "queue",
            }),
            crate::SETUP_RPC_TIMEOUT,
        )));
        let mut accepted = false;
        let mut completed_before_acceptance = false;
        let mut native_turn_id: Option<String> = None;
        let mut pending: VecDeque<JsonRpcIncoming> = VecDeque::new();
        let mut final_text = String::new();
        let mut outcome: Result<()> = Ok(());
        loop {
            if !accepted && self.cancelled.load(Ordering::SeqCst) {
                // Cancel before acceptance: no native turn id to
                // interrupt and the start may or may not have
                // landed server-side. Kill the child so the turn
                // settles bounded instead of waiting on an
                // acceptance that may never come; the session is
                // dead honestly rather than reused with a possibly
                // live unseen turn.
                self.transport.kill_child();
                outcome = Err(AgentsError::provider("muse", "turn interrupted"));
                break;
            }
            if accepted && self.cancelled.load(Ordering::SeqCst) {
                let native = self.native_turn_id.lock().unwrap().clone();
                if let Some(native) = native {
                    // Drain while awaiting the ack (this loop is
                    // the only incoming consumer) and bound it.
                    let _ = crate::jsonrpc::drain_while(
                        &mut incoming,
                        self.transport.command_timeout(
                            "turn/interrupt",
                            json!({ "sessionId": self.native_id, "turnId": native }),
                            Duration::from_secs(5),
                        ),
                    )
                    .await;
                }
                outcome = Err(AgentsError::provider("muse", "turn interrupted"));
                break;
            }
            let recv = if let Some(msg) = pending.pop_front() {
                Ok(Some(msg))
            } else {
                tokio::select! {
                    biased;
                    started = async {
                        match acceptance.as_mut() {
                            Some(fut) => fut.await,
                            None => std::future::pending().await,
                        }
                    }, if acceptance.is_some() => {
                        acceptance = None;
                        match started {
                            Ok(started) => {
                                // The native turn id is retained
                                // and echoed in turn/interrupt:
                                // cap it at extraction; an
                                // over-cap id kills + closes
                                // instead of being stored.
                                match msp_capped_id(started.get("turnId"), "turn/start turnId") {
                                    Ok(turn_id) => {
                                        accepted = true;
                                        native_turn_id = turn_id.map(str::to_string);
                                        *self.native_turn_id.lock().unwrap() =
                                            native_turn_id.clone();
                                        if completed_before_acceptance {
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        self.closed.store(true, Ordering::SeqCst);
                                        self.transport.kill_child();
                                        outcome = Err(e);
                                        break;
                                    }
                                }
                            }
                            Err(e) => {
                                outcome = Err(e);
                                break;
                            }
                        }
                        continue;
                    }
                    msg = timeout(Duration::from_millis(RECV_TICK_MS), incoming.recv()) => msg,
                }
            };
            match recv {
                Ok(Some(JsonRpcIncoming::Notification { method, params, .. })) => {
                    // A notification viewCursor replaces the
                    // stored cursor: cap it at extraction; an
                    // over-cap cursor is never stored, and the
                    // session dies instead of resyncing from a
                    // frame-sized cursor.
                    match msp_capped_id(params.get("viewCursor"), "notification viewCursor") {
                        Ok(Some(cursor)) => {
                            *self.view_cursor.lock().unwrap() = Some(cursor.to_string());
                        }
                        Ok(None) => {}
                        Err(e) => {
                            self.closed.store(true, Ordering::SeqCst);
                            self.transport.kill_child();
                            outcome = Err(e);
                            break;
                        }
                    }
                    match method.as_str() {
                        "turn/completed" => {
                            // An over-cap turnId can never name
                            // the capped native turn; treating
                            // it as another turn's completion
                            // would hang this turn, so refuse
                            // and kill instead of comparing (and
                            // never retain) the frame-sized id.
                            let completed_turn = match msp_capped_id(
                                params.get("turnId"),
                                "turn/completed turnId",
                            ) {
                                Ok(turn_id) => turn_id,
                                Err(e) => {
                                    self.closed.store(true, Ordering::SeqCst);
                                    self.transport.kill_child();
                                    outcome = Err(e);
                                    break;
                                }
                            };
                            let done_for_us = completed_turn
                                .map(|t| Some(t) == native_turn_id.as_deref())
                                .unwrap_or(true);
                            if done_for_us {
                                if accepted {
                                    break;
                                }
                                completed_before_acceptance = true;
                            }
                        }
                        "view/gap" => {
                            // `after` is echoed as the view/page
                            // cursor: cap it before backfill can
                            // send it (backfill re-checks the
                            // cursor it starts from).
                            let after =
                                match msp_capped_id(params.get("after"), "view/gap after cursor") {
                                    Ok(after) => after.map(str::to_string),
                                    Err(e) => {
                                        self.closed.store(true, Ordering::SeqCst);
                                        self.transport.kill_child();
                                        outcome = Err(e);
                                        break;
                                    }
                                };
                            match self.backfill(after, &mut incoming, &mut pending).await {
                                Ok(page_events) => {
                                    for event in &page_events {
                                        self.apply_view_event(
                                            event,
                                            &turn_id,
                                            events,
                                            &mut final_text,
                                        );
                                    }
                                }
                                Err(e) => {
                                    if self.cancelled.load(Ordering::SeqCst) {
                                        // Backfill aborted for
                                        // interrupt/close: loop
                                        // top runs the cancel
                                        // path (turn/interrupt
                                        // ack, or kill before
                                        // acceptance) instead of
                                        // settling here with the
                                        // server turn still live.
                                        continue;
                                    }
                                    outcome = Err(e);
                                    break;
                                }
                            }
                        }
                        // session/todoListChanged, session/tokenUsage,
                        // session/contextUsage, userInput/requested|settled:
                        // no v1 mapping (approvals/questions are a follow-up).
                        _ => {
                            // A notification carrying view events applies
                            // them to the timeline.
                            if let Some(list) = params.get("events").and_then(|v| v.as_array()) {
                                for event in list {
                                    self.apply_view_event(event, &turn_id, events, &mut final_text);
                                }
                            } else if params.get("item").is_some() || params.get("delta").is_some()
                            {
                                self.apply_view_event(&params, &turn_id, events, &mut final_text);
                            }
                        }
                    }
                }
                Ok(Some(JsonRpcIncoming::Request { id, method, .. })) => {
                    let _ = method;
                    let _ = self
                        .transport
                        .inner
                        .respond_error(&id, -32601, "method not supported by agents-core")
                        .await;
                }
                Ok(None) => {
                    outcome = Err(AgentsError::provider(
                        "muse",
                        format!(
                            "MSP process ended mid-turn{}",
                            self.transport.stderr_suffix()
                        ),
                    ));
                    break;
                }
                Err(_) => {} // tick: re-check the cancel flag
            }
        }
        incoming.restore();
        *self.active_turn_id.lock().unwrap() = None;
        *self.native_turn_id.lock().unwrap() = None;
        if self.cancelled.load(Ordering::SeqCst) && outcome.is_err() {
            // Interrupt/close settles canceled, not as a
            // provider error (the kill/ack paths above already
            // bounded the server turn).
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: "muse".to_string(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id: self.native_id.clone(),
                final_text,
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        match outcome {
            Ok(()) => {
                let _ = events.send(AgentStreamEvent::TurnCompleted {
                    provider: "muse".to_string(),
                    usage: None,
                    turn_id: Some(turn_id),
                    metrics: None,
                });
                Ok(AgentRunResult {
                    session_id: self.native_id.clone(),
                    final_text,
                    usage: None,
                    timeline_count: 0,
                    canceled: false,
                    error: None,
                    code: None,
                })
            }
            Err(e) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: "muse".to_string(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                Err(e)
            }
        }
    }

    async fn steer_active_turn(&self, prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        // The orchestrator passes its own turn id
        // (`turn-<agent>-<gen>`), never this session's native id;
        // comparing them made steer always miss and fall back to
        // the queue (provider audit 2026-12-13). An active turn
        // here is the turn to steer.
        // TS steers by starting a turn with ifBusy "steer".
        // Cancelled/closed refuse: steering a turn being
        // torn down would start work nobody streams.
        if self.cancelled.load(Ordering::SeqCst) || self.closed.load(Ordering::SeqCst) {
            return Ok(false);
        }
        let active = self.active_turn_id.lock().unwrap().clone();
        match active {
            Some(_active) => {
                let started = self
                    .transport
                    .command_timeout(
                        "turn/start",
                        json!({
                            "sessionId": self.native_id,
                            "input": [{ "type": "text", "text": prompt }],
                            "displayText": prompt,
                            "ifBusy": "steer",
                        }),
                        crate::SETUP_RPC_TIMEOUT,
                    )
                    .await;
                match started {
                    Ok(started) => {
                        // `started` is not a clean steer: the
                        // server had no live turn to fold
                        // into and began a new one. The
                        // prompt was accepted either way, so
                        // reporting cannot-steer would queue
                        // a duplicate; log it and adopt the
                        // new native turn id (capped) so
                        // interrupt names the live turn.
                        match started.get("disposition").and_then(Value::as_str) {
                            Some("steered") | None => {}
                            Some(other) => {
                                eprintln!("{}", steer_disposition_warning(other, &self.native_id));
                                if let Ok(Some(turn_id)) =
                                    msp_capped_id(started.get("turnId"), "steer turnId")
                                {
                                    *self.native_turn_id.lock().unwrap() =
                                        Some(turn_id.to_string());
                                }
                            }
                        }
                        Ok(true)
                    }
                    Err(_) => Ok(false),
                }
            }
            _ => Ok(false),
        }
    }

    async fn interrupt(&self) -> Result<()> {
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        // A turn in flight settles canceled, not as a
        // provider failure from the shutdown kill.
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        self.transport.kill_child();
        Ok(())
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        Ok(crate::common::runtime_info(
            "muse".to_string(),
            Some(self.native_id.clone()),
            self.model.lock().unwrap().clone(),
            None,
            Some(self.mode.lock().unwrap().clone()),
        ))
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(msp_modes())
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some(self.mode.lock().unwrap().clone()))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        // No live mode surface is wired: re-selecting the
        // current (default) mode is a no-op, any change
        // refuses instead of stamping a mode this process
        // does not run with.
        validate_msp_mode(Some(mode_id))?;
        *self.mode.lock().unwrap() = mode_id.to_string();
        Ok(())
    }

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        // Model rides `session/start` only; no live MSP
        // model shape is wired in-tree. The already-applied
        // value is a no-op, a different value — clearing an
        // applied model included — refuses instead of
        // stamping a model this process does not run with.
        let current = self.model.lock().unwrap().clone();
        if current.as_deref() == model_id {
            return Ok(());
        }
        Err(AgentsError::InvalidConfig(format!(
            "model cannot be changed on a live session of provider 'muse' \
             (no proven live model surface is wired for this driver, so \
             the current model '{}' would keep running): start a new \
             session with the desired model (docs/providers.md \
             capability matrix)",
            agents_core::provider::bound_echo_key(current.as_deref().unwrap_or("none"))
        )))
    }

    fn is_dead(&self) -> bool {
        self.closed.load(Ordering::SeqCst) || self.transport.is_closed()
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

    fn is_turn_active(&self) -> bool {
        self.active_turn_id.lock().unwrap().is_some()
    }

    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(!self.is_turn_active())
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        Some(crate::common::persistence_handle(
            "muse".to_string(),
            self.native_id.clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steer_disposition_warning_bounds_and_sanitizes_fields() {
        // Ordinary values render exactly as before.
        assert_eq!(
            steer_disposition_warning("started", "sess-1"),
            "warning: MSP steer disposition 'started' for session sess-1; prompt accepted as a new turn, not folded"
        );
        // Hostile/long server fields cannot forge log lines
        // or flood stderr.
        let warning = steer_disposition_warning(
            &format!("x\u{1b}]8;;http://evil\u{7}\n{}", "y".repeat(4096)),
            &"s".repeat(4096),
        );
        assert!(!warning.contains('\u{1b}'), "{warning}");
        assert!(!warning.contains('\n'), "{warning}");
        assert!(warning.contains("[truncated]"), "{warning}");
        assert!(warning.len() < 1200, "{} bytes", warning.len());
    }

    #[tokio::test]
    async fn catalog_modes_publish_unknown_is_unattended() {
        // Only `default` is published: the mode id is never
        // sent (approvalMode is hardcoded), so ask/strict/
        // full-access would claim a selection the session
        // does not apply. Library-only/unproven: `default`
        // publishes absent isUnattended rather than a guessed
        // attended `false`, and dynamic modes are not claimed.
        let client = MspClient::with_command(PathBuf::from("/nonexistent/muse"), Vec::new());
        let catalog = client.fetch_catalog().await.unwrap();
        let modes: Vec<(&str, Option<bool>)> = catalog
            .modes
            .iter()
            .map(|m| (m.id.as_str(), m.is_unattended))
            .collect();
        assert_eq!(modes, vec![("default", None)]);
        assert!(!client.capabilities().supports_dynamic_modes);
        assert_eq!(msp_modes().len(), catalog.modes.len());
        // Unknown mode rejects at create/resume before spawn
        // and on the setter, against the MSP catalog modes.
        let bad = AgentSessionConfig {
            provider: "muse".into(),
            cwd: "/tmp".into(),
            mode_id: Some("paln".into()),
            ..Default::default()
        };
        let err = client.create_session(&bad).await.err().unwrap();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err
                    .to_string()
                    .contains("unknown mode 'paln' for provider 'muse'"),
            "{err:?}"
        );
        let handle = PersistenceHandle {
            provider: "muse".into(),
            session_id: "sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        let err = client.resume_session(&handle, &bad).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        // Previously catalogued non-default modes reject at
        // create/resume before spawn with the explicit
        // not-deliverable error, never a local-only stamp.
        for mode in ["ask", "strict", "full-access"] {
            let config = AgentSessionConfig {
                mode_id: Some(mode.into()),
                ..bad.clone()
            };
            for err in [
                client.create_session(&config).await.err().unwrap(),
                client.resume_session(&handle, &config).await.err().unwrap(),
            ] {
                assert!(
                    matches!(err, AgentsError::InvalidConfig(_))
                        && err.to_string().contains(&format!(
                            "mode '{mode}' cannot be applied on provider 'muse'"
                        )),
                    "{mode}: {err:?}"
                );
            }
        }
        // The default mode passes validation (spawn then
        // fails on the nonexistent binary, not InvalidConfig).
        let config = AgentSessionConfig {
            mode_id: Some("default".into()),
            ..bad.clone()
        };
        let err = client.create_session(&config).await.err().unwrap();
        assert!(
            !matches!(err, AgentsError::InvalidConfig(_)),
            "default mode must pass validation: {err:?}"
        );
        // Foreign/blank resume handles are stale before spawn.
        for handle in [
            PersistenceHandle {
                provider: "claude".into(),
                session_id: "sess-1".into(),
                native_handle: None,
                metadata: None,
            },
            PersistenceHandle {
                provider: "muse".into(),
                session_id: " ".into(),
                native_handle: None,
                metadata: None,
            },
        ] {
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(err.is_stale_session_handle(), "{handle:?}: {err:?}");
        }
    }

    #[tokio::test]
    async fn system_prompt_rejected_before_spawn() {
        // MSP is library-only and not in the built-in
        // registry, so the registry reject test cannot cover
        // it: no proven prompt shape, explicit rejection.
        let client = MspClient::with_command(PathBuf::from("/nonexistent/muse"), Vec::new());
        let config = AgentSessionConfig {
            provider: "muse".into(),
            cwd: "/tmp".into(),
            system_prompt: Some("be terse".into()),
            ..Default::default()
        };
        let err = client.create_session(&config).await.err().unwrap();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains("systemPrompt"),
            "{err:?}"
        );
        let handle = PersistenceHandle {
            provider: "muse".into(),
            session_id: "sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        let err = client.resume_session(&handle, &config).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        // Same for providerOptions: MSP consumes none, so a
        // non-null value rejects key-specific at create/resume;
        // null-only passes validation (spawn then fails).
        let options_config = AgentSessionConfig {
            system_prompt: None,
            provider_options: Some(std::collections::HashMap::from([(
                "fast".to_string(),
                serde_json::json!(true),
            )])),
            ..config.clone()
        };
        let err = client.create_session(&options_config).await.err().unwrap();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains("providerOptions.fast"),
            "{err:?}"
        );
        let err = client
            .resume_session(&handle, &options_config)
            .await
            .err()
            .unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        assert_eq!(client.capabilities().supports_provider_options, Some(false));
    }

    #[test]
    fn uuid_v7_shape_and_version() {
        let id = new_uuid_v7();
        assert_eq!(id.len(), 36);
        assert_eq!(id.chars().nth(14), Some('7'));
        assert!(matches!(id.chars().nth(19), Some('8' | '9' | 'a' | 'b')));
        assert_ne!(new_uuid_v7(), new_uuid_v7());
        // Timestamp prefix is within a few seconds of now. The UUID
        // string holds the 48-bit timestamp as its first 12 hex chars
        // (8 before the first dash, 4 after it).
        let hex_ts: String = id
            .chars()
            .take(8)
            .chain(id.chars().skip(9).take(4))
            .collect();
        let ms = u64::from_str_radix(&hex_ts, 16).unwrap();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        assert!(now_ms - ms < 5_000);
    }

    #[test]
    fn retryable_errors_are_overloaded_and_backpressured() {
        assert!(is_retryable_error(
            &json!({"code": -32000, "message": "busy", "data": {"kind": "overloaded"}})
        ));
        assert!(is_retryable_error(
            &json!({"code": -32000, "message": "busy", "data": {"kind": "backpressured"}})
        ));
        assert!(!is_retryable_error(
            &json!({"code": -32601, "message": "nope"})
        ));
    }

    #[test]
    fn backfill_charges_dense_values_by_retained_not_serialized() {
        // 10k zeros: ~20 KiB serialized, ~640 KiB retained.
        // With 100 KiB of budget left both a collected event
        // and a pending incoming carrying it must refuse —
        // serialized charging admitted both.
        let dense = Value::Array(vec![Value::from(0); 10_000]);
        assert!(
            agents_core::serialized_len_capped(&dense, usize::MAX) < 100 * 1024,
            "serialized fits the remaining budget"
        );
        let retained = MAX_BACKFILL_BYTES - 100 * 1024;
        assert_eq!(charge_backfill_event(retained, &dense), None);
        let guard = agents_core::parse_budget::ParseBudget::new(1024)
            .try_acquire(1)
            .unwrap();
        let incoming = JsonRpcIncoming::Notification {
            method: "session/tokenUsage".into(),
            params: dense.clone(),
            guard,
        };
        assert_eq!(charge_backfill_incoming(retained, &incoming), None);
        // A request's retained id charges too: dense id,
        // trivial params, same remaining budget.
        let guard = agents_core::parse_budget::ParseBudget::new(1024)
            .try_acquire(1)
            .unwrap();
        let incoming = JsonRpcIncoming::Request {
            id: dense,
            method: "approval/request".into(),
            params: json!({}),
            guard,
        };
        assert_eq!(charge_backfill_incoming(retained, &incoming), None);
        // String-heavy payloads charge near content size and
        // still fit the same remaining budget.
        let text = json!({ "text": "x".repeat(50 * 1024) });
        let charged = charge_backfill_event(retained, &text).expect("text event fits");
        assert!(charged > retained + 50 * 1024, "{charged}");
        assert!(charged <= MAX_BACKFILL_BYTES, "{charged}");
        // Already over budget refuses without walking.
        assert_eq!(
            charge_backfill_event(MAX_BACKFILL_BYTES + 1, &json!(0)),
            None
        );
    }

    #[test]
    fn session_start_params_shape() {
        let params = session_start_params("/work", Some("m1"));
        assert_eq!(params["workspaceRoot"], "/work");
        assert_eq!(params["modelId"], "m1");
        assert_eq!(params["approvalMode"], "onRequest");
    }

    /// Full MSP loop against a mock `muse` (shell script speaking MSP):
    /// initialize (fingerprint check) → session/start → view/subscribe →
    /// turn/start → view/gap backfill → turn/completed.
    #[tokio::test]
    async fn msp_run_against_mock() {
        let fingerprint = MSP_FINGERPRINT;
        let mock_script = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"schema\":{{\"fingerprint\":\"{fingerprint}\"}}}}}}"
      ;;
    *'"method":"session/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"session\":{{\"sessionId\":\"muse-sess-1\",\"modelId\":null}},\"viewCursor\":\"cur-1\"}}}}"
      ;;
    *'"method":"view/subscribe"'*|*'"method":"view/page"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"events\":[],\"nextCursor\":null}}}}"
      ;;
    *'"method":"turn/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"disposition\":\"started\",\"turnId\":\"turn-1\"}}}}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"view/gap","params":{{"sessionId":"muse-sess-1","viewCursor":"cur-2","after":"cur-1"}}}}'
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"sessionId":"muse-sess-1","viewCursor":"cur-3","turnId":"turn-1"}}}}'
      ;;
  esac
done
"#
        );
        let dir = std::env::temp_dir().join(format!("agents-msp-mock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-muse.sh", &mock_script);

        let client = MspClient::with_command(script.clone(), vec![]);
        assert!(client.is_available().await);
        let config = AgentSessionConfig {
            provider: "muse".into(),
            cwd: "/tmp".into(),
            model: Some("m1".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        // No live model shape: same value is a no-op, a
        // change or a clear refuses and keeps the stamp.
        session.set_model(Some("m1")).await.unwrap();
        for next in [Some("m2"), None] {
            let err = session.set_model(next).await.unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_))
                    && err.to_string().contains("model cannot be changed")
                    && err.to_string().contains("'m1'"),
                "{next:?}: {err:?}"
            );
        }
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("m1")
        );
        // Unknown and non-default modes refuse on the
        // setter, current unchanged; re-selecting default
        // is a no-op.
        session.set_mode("default").await.unwrap();
        for mode in ["paln", "ask", "full-access"] {
            let err = session.set_mode(mode).await.unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)),
                "{mode}: {err:?}"
            );
        }
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("default")
        );
        assert!(!session.capabilities().supports_dynamic_modes);
        assert_eq!(session.get_available_modes().await.unwrap().len(), 1);
        let (tx, mut rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.session_id, "muse-sess-1");
        drop(tx);
        let mut saw_completed = false;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentStreamEvent::TurnCompleted { .. }) {
                saw_completed = true;
            }
        }
        assert!(saw_completed);
        let handle = session.describe_persistence().unwrap();
        assert_eq!(handle.session_id, "muse-sess-1");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn resume_model_must_be_confirmed_by_server() {
        // session/resume sends no model: a requested model
        // the resumed session does not report refuses instead
        // of stamping locally; a confirmed model (and no
        // request, stamping the server's model) resumes.
        let fingerprint = MSP_FINGERPRINT;
        let mock_script = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"schema\":{{\"fingerprint\":\"{fingerprint}\"}}}}}}"
      ;;
    *'"method":"session/resume"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"session\":{{\"sessionId\":\"muse-sess-1\",\"modelId\":\"m1\"}},\"viewCursor\":\"cur-1\"}}}}"
      ;;
  esac
done
"#
        );
        let dir = std::env::temp_dir().join(format!("agents-msp-resume-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-muse.sh", &mock_script);
        let handle = PersistenceHandle {
            provider: "muse".into(),
            session_id: "muse-sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        for (requested, ok) in [(Some("m1"), true), (Some("m2"), false), (None, true)] {
            let client = MspClient::with_command(script.clone(), vec![]);
            let config = AgentSessionConfig {
                provider: "muse".into(),
                cwd: "/tmp".into(),
                model: requested.map(str::to_string),
                ..Default::default()
            };
            match client.resume_session(&handle, &config).await {
                Ok(session) => {
                    assert!(ok, "resume with {requested:?} must refuse");
                    assert_eq!(
                        session.get_runtime_info().await.unwrap().model.as_deref(),
                        Some("m1"),
                        "stamp is the server-reported model"
                    );
                    session.close().await.unwrap();
                }
                Err(err) => {
                    assert!(!ok, "resume with {requested:?} must succeed: {err:?}");
                    assert!(
                        matches!(err, AgentsError::InvalidConfig(_))
                            && err.to_string().contains("model 'm2'")
                            && err.to_string().contains("reports model 'm1'"),
                        "{err:?}"
                    );
                }
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn msp_flood_acceptance_error_and_backfill_recover() {
        // Idle flood after session/start, acceptance error on
        // turn 1 (session must stay usable), then turn 2 with a
        // view/gap whose page response sits behind another flood.
        let fingerprint = MSP_FINGERPRINT;
        let mock_script = format!(
            r#"#!/bin/sh
count=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"schema\":{{\"fingerprint\":\"{fingerprint}\"}}}}}}"
      ;;
    *'"method":"session/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"session\":{{\"sessionId\":\"muse-sess-1\"}},\"viewCursor\":\"cur-1\"}}}}"
      ;;
    *'"method":"view/subscribe"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      i=0
      while [ $i -lt 3000 ]; do
        printf '%s\n' '{{"jsonrpc":"2.0","method":"session/tokenUsage","params":{{"sessionId":"muse-sess-1"}}}}'
        i=$((i+1))
      done
      ;;
    *'"method":"turn/start"'*)
      count=$((count+1))
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      if [ $count -eq 1 ]; then
        printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":-32000,\"message\":\"busy\"}}}}"
      else
        printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"disposition\":\"started\",\"turnId\":\"turn-2\"}}}}"
        printf '%s\n' '{{"jsonrpc":"2.0","method":"view/gap","params":{{"sessionId":"muse-sess-1","after":"cur-1"}}}}'
      fi
      ;;
    *'"method":"view/page"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      i=0
      while [ $i -lt 3000 ]; do
        printf '%s\n' '{{"jsonrpc":"2.0","method":"session/tokenUsage","params":{{"sessionId":"muse-sess-1"}}}}'
        i=$((i+1))
      done
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"events\":[{{\"item\":{{\"kind\":\"message\",\"itemId\":\"m1\",\"text\":\"done\"}}}}],\"nextCursor\":null}}}}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"sessionId":"muse-sess-1","turnId":"turn-2"}}}}'
      ;;
  esac
done
"#
        );
        let dir = std::env::temp_dir().join(format!("agents-msp-flood-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-muse.sh", &mock_script);
        let client = MspClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "muse".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_inner(&config).await.unwrap();
        // Idle flood (after view/subscribe) fills the
        // bounded incoming queue; acceptance queues behind it.
        crate::wait_until(
            || {
                session
                    .incoming
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|rx| rx.len() >= crate::TRANSPORT_INCOMING_CAPACITY)
                    .unwrap_or(false)
            },
            "idle flood never filled the incoming queue",
        )
        .await;
        let (tx, _rx) = agents_core::agent_event_channel();
        let first = timeout(Duration::from_secs(15), session.run("hi", &tx))
            .await
            .expect("acceptance behind idle flood must not hang");
        assert!(first.is_err(), "{first:?}");
        let second = timeout(Duration::from_secs(15), session.run("again", &tx))
            .await
            .expect("backfill behind flood must not hang")
            .unwrap();
        assert_eq!(second.final_text, "done");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn msp_cancel_before_acceptance_settles() {
        let dir = std::env::temp_dir().join(format!("agents-msp-cancel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("requests.log");
        let fingerprint = MSP_FINGERPRINT;
        let mock_script = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"schema\":{{\"fingerprint\":\"{fingerprint}\"}}}}}}"
      ;;
    *'"method":"session/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"session\":{{\"sessionId\":\"muse-sess-1\"}},\"viewCursor\":\"cur-1\"}}}}"
      ;;
    *'"method":"view/subscribe"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"turn/start"'*)
      echo turn-start >> '{log}'
      : # never accept
      ;;
  esac
done
"#,
            log = log.display()
        );
        let script = crate::write_mock_script(&dir, "mock-muse.sh", &mock_script);
        let client = MspClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "muse".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, mut rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        // Turn/start is on the wire but never accepted.
        wait_log(&log, "turn-start").await;
        session.interrupt().await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .expect("cancel before acceptance must settle bounded")
            .unwrap()
            .unwrap();
        assert!(result.canceled, "interrupt settles canceled: {result:?}");
        let (canceled, failed) = drain_terminal(&mut rx).await;
        assert!(canceled && !failed, "canceled={canceled} failed={failed}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Mock MSP server for cancel/backfill tests: accepts
    /// turn/start (then optionally emits view/gap), never
    /// answers view/page, acks turn/interrupt. Requests of
    /// interest land in `log`.
    fn msp_turn_script(log: &std::path::Path, gap: bool) -> String {
        let gap_line = if gap {
            "printf '%s\\n' '{\"jsonrpc\":\"2.0\",\"method\":\"view/gap\",\"params\":{\"sessionId\":\"ses_1\",\"after\":\"cur-1\"}}'"
        } else {
            ":"
        };
        format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"turn/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"disposition\":\"started\",\"turnId\":\"turn-1\"}}}}"
      {gap_line}
      ;;
    *'"method":"view/page"'*)
      echo page >> '{log}'
      ;;
    *'"method":"turn/interrupt"'*)
      echo interrupt >> '{log}'
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
  esac
done
"#,
            log = log.display(),
            gap_line = gap_line,
        )
    }

    async fn msp_manual_session(
        script: &std::path::Path,
        backfill_timeout: Duration,
    ) -> Arc<MspSession> {
        let (transport, incoming) = MspTransport::spawn(script, &[], "/tmp").await.unwrap();
        Arc::new(MspSession {
            native_id: "ses_1".into(),
            view_cursor: Mutex::new(Some("cur-1".into())),
            transport,
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            active_turn_id: Arc::new(Mutex::new(None)),
            native_turn_id: Arc::new(Mutex::new(None)),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(None),
            mode: Mutex::new("default".into()),
            backfill_timeout,
        })
    }

    async fn drain_terminal(rx: &mut agents_core::provider::AgentEventReceiver) -> (bool, bool) {
        let mut canceled = false;
        let mut failed = false;
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::TurnCanceled { .. } => canceled = true,
                AgentStreamEvent::TurnFailed { .. } => failed = true,
                _ => {}
            }
        }
        (canceled, failed)
    }

    async fn wait_log(log: &std::path::Path, needle: &str) {
        for _ in 0..100 {
            if std::fs::read_to_string(log)
                .map(|text| text.contains(needle))
                .unwrap_or(false)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "{needle} never reached the mock server; log: {:?}",
            std::fs::read_to_string(log)
        );
    }

    #[tokio::test]
    async fn interrupt_and_close_settle_canceled_not_failed() {
        // Accepted turn, then silence: interrupt acked by the
        // server and close killing the child both used to
        // settle TurnFailed + Err. Both settle canceled.
        for action in ["interrupt", "close"] {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("requests.log");
            let script =
                crate::write_mock_script(dir.path(), "mock-muse.sh", &msp_turn_script(&log, false));
            let session = msp_manual_session(&script, crate::SETUP_RPC_TIMEOUT).await;
            let (tx, mut rx) = agents_core::agent_event_channel();
            let run_session = session.clone();
            let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
            crate::wait_until(|| session.is_turn_active(), "turn never became active").await;
            if action == "interrupt" {
                session.interrupt().await.unwrap();
            } else {
                session.close().await.unwrap();
            }
            let result = tokio::time::timeout(Duration::from_secs(10), run)
                .await
                .unwrap_or_else(|_| panic!("{action} must settle bounded"))
                .unwrap()
                .unwrap();
            assert!(result.canceled, "{action} settles canceled: {result:?}");
            let (canceled, failed) = drain_terminal(&mut rx).await;
            assert!(
                canceled && !failed,
                "{action}: canceled={canceled} failed={failed}"
            );
            if action == "interrupt" {
                wait_log(&log, "interrupt").await;
                assert!(!session.is_dead(), "acked interrupt leaves session usable");
                session.close().await.unwrap();
            } else {
                assert!(session.is_dead(), "closed session must read dead");
            }
        }
    }

    #[tokio::test]
    async fn backfill_interrupt_or_close_settles_canceled() {
        // view/page never answers: interrupt/close used to
        // hang in backfill forever (no cancel check, no
        // timeout). Backfill returns interrupted and the turn
        // loop runs its cancel path: interrupt is acked by
        // the server and leaves the session usable; close
        // kills the child and reads dead. Both settle
        // canceled, not failed.
        for action in ["interrupt", "close"] {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("requests.log");
            let script =
                crate::write_mock_script(dir.path(), "mock-muse.sh", &msp_turn_script(&log, true));
            let session = msp_manual_session(&script, crate::SETUP_RPC_TIMEOUT).await;
            let (tx, mut rx) = agents_core::agent_event_channel();
            let run_session = session.clone();
            let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
            wait_log(&log, "page").await;
            if action == "interrupt" {
                session.interrupt().await.unwrap();
            } else {
                session.close().await.unwrap();
            }
            let result = tokio::time::timeout(Duration::from_secs(10), run)
                .await
                .unwrap_or_else(|_| panic!("{action} during backfill must settle bounded"))
                .unwrap()
                .unwrap();
            assert!(result.canceled, "{action} in backfill canceled: {result:?}");
            let (canceled, failed) = drain_terminal(&mut rx).await;
            assert!(
                canceled && !failed,
                "{action}: canceled={canceled} failed={failed}"
            );
            if action == "interrupt" {
                wait_log(&log, "interrupt").await;
                assert!(!session.is_dead(), "acked interrupt leaves session usable");
                session.close().await.unwrap();
            } else {
                assert!(session.is_dead(), "closed session must read dead");
            }
        }
    }

    #[tokio::test]
    async fn backfill_page_timeout_kills_and_fails_bounded() {
        // No interrupt: a view/page that never answers fails
        // at the per-page deadline instead of hanging, and
        // the wedged child is killed + session closed so a
        // stale completion cannot settle the next turn.
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("requests.log");
        let script =
            crate::write_mock_script(dir.path(), "mock-muse.sh", &msp_turn_script(&log, true));
        let session = msp_manual_session(&script, Duration::from_millis(300)).await;
        let (tx, mut rx) = agents_core::agent_event_channel();
        let err = tokio::time::timeout(Duration::from_secs(10), session.run("hi", &tx))
            .await
            .expect("backfill timeout must settle bounded")
            .unwrap_err();
        assert!(err.to_string().contains("view/page timed out"), "{err}");
        drop(tx);
        let (canceled, failed) = drain_terminal(&mut rx).await;
        assert!(!canceled && failed, "canceled={canceled} failed={failed}");
        assert!(session.is_dead(), "timed-out backfill must mark dead");
        assert!(session.closed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn backfill_dense_page_event_refuses_by_retained_charge() {
        // One page event of 1.1M zeros: ~2.2 MiB serialized
        // (far under the 64 MiB backfill budget) but ~70 MiB
        // retained. Serialized charging collected it; the
        // retained charge refuses the backfill.
        let mock_script = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"turn/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}]*' | sed 's/"id"://')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"disposition\":\"started\",\"turnId\":\"turn-1\"}}"
      printf '%s\n' '{"jsonrpc":"2.0","method":"view/gap","params":{"sessionId":"ses_1","after":"cur-1"}}'
      ;;
    *'"method":"view/page"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}]*' | sed 's/"id"://')
      awk -v id="$id" 'BEGIN { printf "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"events\":[[0", id; for (i = 1; i < 1100000; i++) printf ",0"; printf "]],\"nextCursor\":null}}\n" }'
      ;;
  esac
done
"#;
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(dir.path(), "mock-muse.sh", mock_script);
        let session = msp_manual_session(&script, crate::SETUP_RPC_TIMEOUT).await;
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = tokio::time::timeout(Duration::from_secs(15), session.run("hi", &tx))
            .await
            .expect("dense backfill must settle bounded")
            .unwrap_err();
        assert!(
            err.to_string().contains("view backfill byte cap exceeded"),
            "{err}"
        );
        session.close().await.unwrap();
    }

    #[test]
    fn msp_id_cap_bounds_extraction_without_echoing_value() {
        // At the cap: retained. Past it: provider error
        // naming field + cap, never the value. Absent and
        // non-string read as missing (existing rules apply).
        let at_cap = json!("x".repeat(MAX_MSP_ID_BYTES));
        assert_eq!(
            msp_capped_id(Some(&at_cap), "sessionId").unwrap(),
            Some("x".repeat(MAX_MSP_ID_BYTES).as_str())
        );
        let over = json!("x".repeat(MAX_MSP_ID_BYTES + 1));
        let err = msp_capped_id(Some(&over), "sessionId").unwrap_err();
        assert!(
            err.to_string()
                .contains("MSP sessionId exceeds the 8192 byte id/cursor cap"),
            "{err}"
        );
        assert!(err.to_string().len() < 256, "error echoes the id: {err}");
        assert_eq!(msp_capped_id(None, "sessionId").unwrap(), None);
        assert_eq!(
            msp_capped_id(Some(&json!(null)), "sessionId").unwrap(),
            None
        );
        assert_eq!(msp_capped_id(Some(&json!(7)), "sessionId").unwrap(), None);
        // Wire item ids past the cap read as absent instead
        // of being retained into timeline events.
        let huge = "x".repeat(1024 * 1024);
        let item = MspWireItem::from_value(&json!({
            "itemId": huge,
            "callId": huge,
            "turnId": huge,
            "kind": "message",
            "text": "hi",
        }));
        assert_eq!(item.item_id, "");
        assert_eq!(item.call_id, None);
        assert_eq!(item.turn_id, None);
    }

    #[tokio::test]
    async fn oversize_session_id_and_view_cursor_refuse_create_without_echo() {
        // A 1 MiB sessionId / viewCursor from session/start
        // refuses creation (child killed) instead of being
        // retained as the native id / stored cursor and
        // echoed in view/subscribe.
        let fingerprint = MSP_FINGERPRINT;
        for field in ["sessionId", "viewCursor"] {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("requests.log");
            let started = if field == "sessionId" {
                r#"awk -v id="$id" 'BEGIN { printf "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"session\":{\"sessionId\":\"", id; for (i = 0; i < 1048576; i++) printf "x"; printf "\"},\"viewCursor\":\"cur-1\"}}\n" }'"#
            } else {
                r#"awk -v id="$id" 'BEGIN { printf "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"session\":{\"sessionId\":\"muse-sess-1\"},\"viewCursor\":\"", id; for (i = 0; i < 1048576; i++) printf "x"; printf "\"}}\n" }'"#
            };
            let mock_script = format!(
                r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"schema\":{{\"fingerprint\":\"{fingerprint}\"}}}}}}"
      ;;
    *'"method":"session/start"'*)
      echo start >> '{log}'
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      {started}
      ;;
    *'"method":"view/subscribe"'*)
      echo subscribe >> '{log}'
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
  esac
done
"#,
                log = log.display(),
            );
            let script = crate::write_mock_script(dir.path(), "mock-muse.sh", &mock_script);
            let client = MspClient::with_command(script, vec![]);
            let config = AgentSessionConfig {
                provider: "muse".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            };
            let err = timeout(Duration::from_secs(15), client.create_session(&config))
                .await
                .expect("oversize create must settle bounded")
                .err()
                .unwrap_or_else(|| panic!("{field}: oversize value created a session"));
            assert!(
                err.to_string()
                    .contains(&format!("MSP session/start {field} exceeds the 8192 byte")),
                "{field}: {err}"
            );
            assert!(
                err.to_string().len() < 256,
                "{field}: error echoes the value: {err}"
            );
            // Ordering, not a sleep: the mock logs
            // `subscribe` before answering it, and a
            // wrongly-sent subscribe is awaited by create —
            // so it would already be in the log here.
            let logged = std::fs::read_to_string(&log).unwrap_or_default();
            assert!(
                logged.contains("start") && !logged.contains("subscribe"),
                "{field}: oversize value echoed to view/subscribe: {logged}"
            );
        }
    }

    #[tokio::test]
    async fn oversize_next_cursor_view_cursor_and_turn_id_refuse_run() {
        // Mid-turn extract points: a 1 MiB nextCursor (page),
        // viewCursor (notification), or turnId (turn/start
        // acceptance) refuses the turn, kills + closes the
        // session, and is neither stored (stored cursor /
        // native turn id unchanged) nor echoed (no second
        // view/page carrying the huge cursor).
        let huge_page = r#"awk -v id="$id" 'BEGIN { printf "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"events\":[],\"nextCursor\":\"", id; for (i = 0; i < 1048576; i++) printf "x"; printf "\"}}\n" }'"#;
        let huge_turn = r#"awk -v id="$id" 'BEGIN { printf "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"disposition\":\"started\",\"turnId\":\"", id; for (i = 0; i < 1048576; i++) printf "x"; printf "\"}}\n" }'"#;
        let huge_notification = r#"awk 'BEGIN { printf "{\"jsonrpc\":\"2.0\",\"method\":\"session/tokenUsage\",\"params\":{\"sessionId\":\"ses_1\",\"viewCursor\":\""; for (i = 0; i < 1048576; i++) printf "x"; printf "\"}}\n" }'"#;
        for case in ["nextCursor", "viewCursor", "turnId"] {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("requests.log");
            let mock_script = format!(
                r#"#!/bin/sh
pages=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"turn/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      case '{case}' in
        nextCursor)
          printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"disposition\":\"started\",\"turnId\":\"turn-1\"}}}}"
          printf '%s\n' '{{"jsonrpc":"2.0","method":"view/gap","params":{{"sessionId":"ses_1","after":"cur-1"}}}}'
          ;;
        viewCursor)
          printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"disposition\":\"started\",\"turnId\":\"turn-1\"}}}}"
          {huge_notification}
          printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"sessionId":"ses_1","turnId":"turn-1"}}}}'
          ;;
        turnId)
          {huge_turn}
          ;;
      esac
      ;;
    *'"method":"view/page"'*)
      echo page >> '{log}'
      pages=$((pages+1))
      id=$(printf '%s' "$line" | grep -o '"id":[^,}}]*' | sed 's/"id"://')
      if [ $pages -eq 1 ]; then
        {huge_page}
      else
        printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"events\":[],\"nextCursor\":null}}}}"
        printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"sessionId":"ses_1","turnId":"turn-1"}}}}'
      fi
      ;;
  esac
done
"#,
                log = log.display(),
            );
            let script = crate::write_mock_script(dir.path(), "mock-muse.sh", &mock_script);
            let session = msp_manual_session(&script, crate::SETUP_RPC_TIMEOUT).await;
            let (tx, _rx) = agents_core::agent_event_channel();
            let err = timeout(Duration::from_secs(15), session.run("hi", &tx))
                .await
                .expect("oversize run must settle bounded")
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("exceeds the 8192 byte id/cursor cap"),
                "{case}: {err}"
            );
            assert!(
                err.to_string().len() < 256,
                "{case}: error echoes the value: {err}"
            );
            assert!(session.is_dead(), "{case}: session must read dead");
            assert_eq!(
                session.view_cursor.lock().unwrap().as_deref(),
                Some("cur-1"),
                "{case}: oversize cursor stored"
            );
            assert_eq!(
                session.native_turn_id.lock().unwrap().as_deref(),
                None,
                "{case}: oversize turn id retained"
            );
            if case == "nextCursor" {
                // Ordering, not a sleep: the mock logs
                // `page` before answering, and a wrongly-sent
                // second page is awaited by the run loop —
                // it would already be counted here (and the
                // run would not have errored above).
                let logged = std::fs::read_to_string(&log).unwrap_or_default();
                assert_eq!(
                    logged.matches("page").count(),
                    1,
                    "oversize nextCursor echoed in a second view/page: {logged}"
                );
            }
        }
    }

    #[tokio::test]
    async fn abort_run_marks_session_dead_and_clears_active() {
        // Aborting the turn future dropped the incoming
        // receiver and left active_turn_id stale. The
        // receiver guard marks the session dead instead.
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(dir.path(), "fake", "#!/bin/sh\ncat >/dev/null\n");
        let (transport, incoming) = MspTransport::spawn(&script, &[], "/tmp").await.unwrap();
        let session = Arc::new(MspSession {
            native_id: "ses_1".into(),
            view_cursor: Mutex::new(None),
            transport,
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            active_turn_id: Arc::new(Mutex::new(None)),
            native_turn_id: Arc::new(Mutex::new(None)),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(None),
            mode: Mutex::new("default".into()),
            backfill_timeout: crate::SETUP_RPC_TIMEOUT,
        });
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let task = tokio::spawn(async move { run_session.run("hi", &tx).await });
        crate::wait_until(|| session.is_turn_active(), "turn never became active").await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(session.is_dead(), "aborted session not marked dead");
        assert!(!session.is_turn_active(), "stale active turn id");
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = session.run("again", &tx).await.unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
    }
}
