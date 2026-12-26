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
//! -> { id, type: "prompt", message, streamingBehavior? }   (response is an
//!      acceptance ack; `agent_settled` ends the turn)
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
//! Proven real 2026-12-13 against Pi 1.10.0
//! (`@earendil-works/pi-coding-agent`) with a custom
//! OpenAI-compatible endpoint, model `xxx`: turn + file edit,
//! steer queueing, `clear_queue` + `abort` interrupt, close via
//! stdin EOF, cross-process resume (`--session <sessionFile>`,
//! codeword recall), and fork from a previous user message
//! (`get_fork_messages` + `fork`). Registered as the `pi`
//! default driver. Current Pi semantics differ from the TS port:
//! the `prompt` response is an acceptance ack
//! (`data.disposition`), and `agent_settled` marks turn end;
//! `get_state.data` carries `sessionId` + `sessionFile`, captured
//! as the persistence handle. NOT ported: session import from
//! `~/.pi/agent/sessions`, extension UI dialogs (auto-cancelled),
//! per-session MCP injection (Pi reads `mcp.json` from the agent
//! dir / trusted project, no per-session flag), usage polling (usage is accumulated from
//! `message_end` instead),
//! and the `rpc-ui` mode (not in official Pi; OMP fork only).
//!
//! Model ids: Pi resolves a bare `--model` itself at launch
//! (proven above with bare `xxx` on a custom endpoint, and
//! custom-provider catalog defaults are bare), so create/resume
//! accept bare ids and `provider/model` alike. The live
//! `set_model` RPC instead takes `provider` + `modelId` as
//! separate fields with no bare shape and no in-tree model-list
//! surface to resolve one against, so a live switch to a bare
//! id refuses explicitly (re-selecting the bare model already
//! running is a no-op) and the error points at create/resume,
//! where the bare id applies. Malformed ids (empty, or a `/`
//! with an empty side) reject at create/resume and on
//! `set_model` alike, before any spawn or stamp.
//!
//! Every stdout line charges its estimated JSON parse
//! expansion to the shared parse budget before parsing (see
//! `jsonrpc.rs`): refusal kills the child group and breaks
//! the reader like an oversize line, pending requests fail
//! via the drain, and the guard travels with the queued
//! event / response value until the consumer drops it. The
//! events channel's raw-byte budget is charged on top,
//! unchanged.
//!
//! Lifecycle guards: `steer` is only sent while a turn is
//! active (idle steer would queue into a turn nobody streams),
//! and `fork_current` is refused mid-turn. A fork whose
//! switch-back to the parent session fails or is cancelled
//! leaves this process on the clone, so it errors and marks
//! the session dead for eviction/resume of the parent instead
//! of silently continuing on the fork. A `message_end` error
//! is cleared by a later successful assistant `message_end`
//! (`stop`/`toolUse`) or a successful auto-retry, so a
//! recovered turn does not settle failed.

use crate::process::find_binary;
use agents_core::parse_budget::{ParseBudget, ParseGuard};
use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentEventSink, AgentModelDefinition,
    AgentPermissionRequest, AgentPermissionResponse, AgentRunResult, AgentSession,
    AgentSessionConfig, AgentStreamEvent, AgentUsage, ProviderCatalog, RewindTarget,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::io::BufReader;
use tokio::process::{Child, ChildStdin};
use tokio::sync::{oneshot, Semaphore};
use tokio::time::{timeout, Duration};

/// Default wall-clock timeout for control-plane RPCs (TS
/// `JSONL_RPC_DEFAULT_TIMEOUT_MS`).
/// 60s per `docs/custom-providers.md`; `options.rpcTimeoutMs`
/// overrides it (registry -> spec -> client -> session).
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

/// One incoming Pi event frame (anything that is not a
/// `response`), with the line's parse-expansion charge. The
/// guard stays held while the event queues and while the
/// consumer handles the frame, and releases when the event
/// drops. Derefs to the frame value.
#[derive(Debug)]
pub struct PiEvent(pub Value, pub ParseGuard);

impl std::ops::Deref for PiEvent {
    type Target = Value;

    fn deref(&self) -> &Value {
        &self.0
    }
}

/// JSONL-RPC transport over a Pi child process's stdio.
/// Pending waiters keyed by request id; the token identifies
/// one insertion so a guard dropping after its response removed
/// the entry cannot remove a successor that reused the id. A
/// successful response carries its parse guard with the
/// `data` value, held while it sits in the oneshot for a slow
/// waiter; an error response is reduced to its message string
/// in the reader, so its tree (and guard) drops there.
type PiPending = Mutex<
    HashMap<
        String,
        (
            u64,
            oneshot::Sender<std::result::Result<(Value, ParseGuard), String>>,
        ),
    >,
>;

/// RAII: dropping/aborting a request future must not leak its
/// pending entry (see `jsonrpc::PendingRequestGuard`).
/// Synchronous removal under the std mutex; poison-safe.
struct PendingRequestGuard {
    pending: Arc<PiPending>,
    id: String,
    token: u64,
}

impl Drop for PendingRequestGuard {
    fn drop(&mut self) {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if pending
            .get(&self.id)
            .is_some_and(|(token, _)| *token == self.token)
        {
            pending.remove(&self.id);
        }
    }
}

pub struct PiTransport {
    /// Registered provider id (`pi`, or a custom id like
    /// `pi-ultra` extending it): error prefixes name this id,
    /// like the other drivers, never the base `pi`.
    provider_id: String,
    stdin: tokio::sync::Mutex<Option<ChildStdin>>,
    next_id: AtomicU64,
    next_pending_token: AtomicU64,
    pending: Arc<PiPending>,
    closed: Arc<AtomicBool>,
    /// A write dropped mid-frame (or failed) poisoned stdin
    /// (see `jsonrpc.rs`): later sends refuse, child killed.
    write_poisoned: Arc<AtomicBool>,
    /// Test-only count of writes started under the stdin
    /// lock, so abort-mid-write tests condition-wait on the
    /// writer actually being mid-frame (see `jsonrpc.rs`).
    #[cfg(test)]
    writes_started: std::sync::atomic::AtomicUsize,
    detached: Arc<Semaphore>,
    /// Bounded stderr tail of the child (see
    /// `process::stderr_suffix`): process-ended errors append
    /// it instead of reporting a blind death.
    stderr_tail: crate::process::StderrTail,
    // Sole strong owner: the reader holds only a Weak, so dropping
    // the transport group-kills the child (see Drop) instead of
    // the reader Arc-cycle leaking the process and keeping the
    // events channel open forever (audit loop 8).
    _child: Arc<Mutex<Option<Child>>>,
}

impl PiTransport {
    /// Spawn the Pi process and start the reader task.
    pub async fn spawn(
        provider_id: &str,
        binary: &std::path::Path,
        args: &[String],
        cwd: &str,
        env: &HashMap<String, String>,
    ) -> Result<(
        Arc<Self>,
        crate::transport_channel::ByteBoundedReceiver<PiEvent>,
    )> {
        Self::spawn_with_parse_budget(
            provider_id,
            binary,
            args,
            cwd,
            env,
            agents_core::parse_budget::shared_parse_budget(),
        )
        .await
    }

    /// `spawn` against an explicit parse budget (production
    /// passes the shared account; tests inject a small one).
    pub(crate) async fn spawn_with_parse_budget(
        provider_id: &str,
        binary: &std::path::Path,
        args: &[String],
        cwd: &str,
        env: &HashMap<String, String>,
        parse_budget: Arc<ParseBudget>,
    ) -> Result<(
        Arc<Self>,
        crate::transport_channel::ByteBoundedReceiver<PiEvent>,
    )> {
        let crate::process::PipedChild {
            child,
            stdin,
            stdout,
            stderr_tail,
            mut stderr_task,
        } = crate::process::spawn_piped(binary, args, cwd, env, "Pi process")
            .await
            .map_err(|e| match e {
                // spawn_piped prefixes the binary path; the
                // registered id is the error identity.
                AgentsError::Provider { message, .. } => {
                    AgentsError::provider(provider_id, message)
                }
                other => other,
            })?;
        let (events_tx, events_rx) = crate::transport_channel::transport_incoming_channel();
        let transport = Arc::new(PiTransport {
            provider_id: provider_id.to_string(),
            stdin: tokio::sync::Mutex::new(Some(stdin)),
            next_id: AtomicU64::new(1),
            next_pending_token: AtomicU64::new(1),
            pending: Arc::new(Mutex::new(HashMap::new())),
            closed: Arc::new(AtomicBool::new(false)),
            write_poisoned: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            writes_started: std::sync::atomic::AtomicUsize::new(0),
            detached: Arc::new(Semaphore::new(crate::MAX_DETACHED_SENDS)),
            stderr_tail,
            _child: Arc::new(Mutex::new(Some(child))),
        });
        // Reader owns the only events sender (channel closes on
        // reader exit) and only Weak/Arc handles to shared state,
        // never the transport itself.
        let pending = transport.pending.clone();
        let reader_stderr_tail = transport.stderr_tail.clone();
        let closed = transport.closed.clone();
        let provider_id = transport.provider_id.clone();
        // Set by the reader when the malformed-line threshold
        // trips, so pending waiters fail with that reason
        // instead of a generic process-ended.
        let malformed_exceeded = Arc::new(AtomicBool::new(false));
        let reader_malformed = malformed_exceeded.clone();
        let child_weak: Weak<Mutex<Option<Child>>> = Arc::downgrade(&transport._child);
        tokio::spawn(async move {
            let mut reader_io = BufReader::new(stdout);
            let mut malformed = crate::common::MalformedLineTracker::default();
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
                        // Charge parse expansion before parsing;
                        // refusal kills the child group and
                        // breaks like an oversize line, so
                        // pending requests fail via the drain
                        // below instead of hanging.
                        let Some(parse_guard) = parse_budget.try_acquire_json(line.as_bytes())
                        else {
                            kill_weak_child(&child_weak);
                            break;
                        };
                        if !handle_pi_line(
                            &pending,
                            &events_tx,
                            &line,
                            parse_guard,
                            &mut malformed,
                            &provider_id,
                        )
                        .await
                        {
                            if malformed.exceeded() {
                                reader_malformed.store(true, Ordering::SeqCst);
                            }
                            kill_weak_child(&child_weak);
                            break;
                        }
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        kill_weak_child(&child_weak);
                        break;
                    }
                    Ok(_) => {
                        // EOF: kill the group (see jsonrpc.rs).
                        kill_weak_child(&child_weak);
                        break;
                    }
                    Err(_) => {
                        // IO / invalid-UTF8: process is unusable;
                        // kill rather than leaving a live child
                        // behind a dead reader.
                        kill_weak_child(&child_weak);
                        break;
                    }
                }
            }
            // Settle stderr before failing pending (see
            // jsonrpc.rs): the final stderr line may still
            // be in its pipe when stdout EOF lands.
            crate::process::settle_stderr_tail(&mut stderr_task).await;
            closed.store(true, Ordering::SeqCst);
            let suffix = crate::process::stderr_suffix(&reader_stderr_tail);
            let ended = if malformed_exceeded.load(Ordering::SeqCst) {
                format!(
                    "Pi process ended: {} consecutive malformed stdout lines{suffix}",
                    crate::common::MAX_CONSECUTIVE_MALFORMED_LINES
                )
            } else {
                format!("Pi process ended{suffix}")
            };
            let mut pending = pending.lock().unwrap();
            for (_, (_, tx)) in pending.drain() {
                let _ = tx.send(Err(ended.clone()));
            }
        });
        Ok((transport, events_rx))
    }
}

impl Drop for PiTransport {
    fn drop(&mut self) {
        // Last owner gone without shutdown — e.g. the
        // spawn-readiness `get_state` future was aborted
        // before a session took ownership. Dropping the
        // child slot alone is leader-only `kill_on_drop`
        // and orphans grandchildren; group-kill like
        // shutdown's backstop. After an orderly shutdown
        // the slot is already empty, so this is a no-op.
        crate::process::kill_child_slot(&self._child);
    }
}

fn kill_weak_child(child: &Weak<Mutex<Option<Child>>>) {
    if let Some(child) = child.upgrade() {
        crate::process::kill_child_slot(&child);
    }
}

/// Responses resolve their oneshot waiter directly; events await
/// space in the bounded channel (idle backpressure). The line
/// is already charged to the parse budget (`guard`), which
/// travels with the event / response `data`; `data` moves out
/// of the parsed object by value instead of cloning. Returns
/// false when the events receiver is gone or the malformed
/// threshold tripped. Malformed lines (unparseable, or not a
/// JSON object — no Pi frame is a scalar/array) are counted
/// in `malformed`: tolerated below the consecutive threshold
/// (banner noise), fatal at it, instead of being discarded
/// uncounted forever while pending requests hang.
async fn handle_pi_line(
    pending: &PiPending,
    events_tx: &crate::transport_channel::ByteBoundedSender<PiEvent>,
    line: &str,
    guard: ParseGuard,
    malformed: &mut crate::common::MalformedLineTracker,
    provider_id: &str,
) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return !malformed.record_malformed(provider_id);
    };
    if !value.is_object() {
        return !malformed.record_malformed(provider_id);
    }
    malformed.record_valid();
    if value.get("type").and_then(|t| t.as_str()) == Some("response") {
        if let Some(id) = value.get("id").and_then(|v| v.as_str()) {
            let tx = pending.lock().unwrap().remove(id).map(|(_, tx)| tx);
            if let Some(tx) = tx {
                let success = value
                    .get("success")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let out = if success {
                    let data = match value {
                        Value::Object(mut obj) => obj.remove("data").unwrap_or(Value::Null),
                        _ => Value::Null,
                    };
                    Ok((data, guard))
                } else {
                    // Only the message string is retained; the
                    // tree and its guard drop here.
                    Err(value
                        .get("error")
                        .and_then(|e| e.as_str())
                        .unwrap_or("Pi RPC error")
                        .to_string())
                };
                let _ = tx.send(out);
            }
            // Unknown-id response (timed out / canceled):
            // drop, never pollute the event queue.
            return true;
        }
    }
    // Charged on the raw line bytes: that is what the queue pins.
    events_tx
        .send(PiEvent(value, guard), line.len())
        .await
        .is_ok()
}

impl PiTransport {
    /// Send a command and await its response. `wait_timeout` of `None`
    /// waits indefinitely (turns); `Some` bounds control-plane calls.
    pub async fn request(&self, command: Value, wait_timeout: Option<Duration>) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst).to_string();
        let (tx, rx) = oneshot::channel();
        // Cap + duplicate + closed checks and the insert under
        // one pending lock hold (see jsonrpc.rs): the reader
        // sets closed before draining under the same lock, so an
        // insert either lands before the drain or is refused,
        // concurrent requests cannot insert past the cap, and a
        // reused in-flight id never overwrites the first waiter.
        // The guard removes the entry on every exit, including
        // the caller dropping this future.
        let token = self.next_pending_token.fetch_add(1, Ordering::SeqCst);
        let _pending_guard = {
            let mut pending = self.pending.lock().unwrap();
            if self.closed.load(Ordering::SeqCst) {
                return Err(AgentsError::provider(
                    &self.provider_id,
                    format!("Pi process ended{}", self.stderr_suffix()),
                ));
            }
            if pending.contains_key(&id) {
                return Err(AgentsError::provider(
                    &self.provider_id,
                    format!("duplicate pending Pi RPC request id {id}"),
                ));
            }
            if pending.len() >= crate::MAX_PENDING_REQUESTS {
                return Err(AgentsError::provider(
                    &self.provider_id,
                    format!(
                        "{} has {} requests already in flight",
                        self.provider_id,
                        crate::MAX_PENDING_REQUESTS
                    ),
                ));
            }
            pending.insert(id.clone(), (token, tx));
            PendingRequestGuard {
                pending: self.pending.clone(),
                id: id.clone(),
                token,
            }
        };
        let mut frame = command;
        if let Some(obj) = frame.as_object_mut() {
            obj.insert("id".to_string(), Value::String(id.clone()));
        }
        if let Err(e) = self.send_frame(&frame).await {
            // EPIPE against a just-died child beats the
            // reader's process-ended drain (see jsonrpc.rs).
            let suffix = crate::process::wait_stderr_suffix(&self.stderr_tail).await;
            return Err(match e {
                AgentsError::Provider { message, .. }
                    if !suffix.is_empty() && !message.contains("; stderr:") =>
                {
                    AgentsError::provider(&self.provider_id, format!("{message}{suffix}"))
                }
                other => other,
            });
        }
        let wait = async {
            // The response's parse guard held the charge while
            // it sat in the oneshot; it releases here, where
            // the value is handed to the caller.
            let (value, _parse_guard) = rx
                .await
                .map_err(|_| AgentsError::provider(&self.provider_id, "Pi RPC request canceled"))?
                .map_err(|e| AgentsError::provider(&self.provider_id, e))?;
            Ok(value)
        };
        match wait_timeout {
            Some(limit) => match timeout(limit, wait).await {
                Ok(result) => result,
                Err(_) => Err(AgentsError::provider(
                    &self.provider_id,
                    "Pi RPC request timed out",
                )),
            },
            None => wait.await,
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Redacted bounded stderr suffix for session-level
    /// process-ended errors (mid-turn channel close).
    pub fn stderr_suffix(&self) -> String {
        crate::process::stderr_suffix(&self.stderr_tail)
    }

    /// Kill the child process group now (cancel grace expiry:
    /// the live turn must not be reused by the next prompt).
    pub fn kill_child(&self) {
        crate::process::kill_child_slot(&self._child);
    }

    /// Orderly shutdown: closing stdin lets Pi exit on its own;
    /// kill the process group if it does not within the deadline.
    pub async fn shutdown(&self) {
        // Graceful stdin EOF only if no writer holds the lock:
        // waiting behind a wedged large write (30s progress
        // deadline) would stall shutdown, so kill the group
        // first in that case, then clear stdin boundedly.
        match self.stdin.try_lock() {
            Ok(mut guard) => *guard = None,
            Err(_) => {
                self.kill_child();
                if let Ok(mut guard) = timeout(Duration::from_secs(1), self.stdin.lock()).await {
                    *guard = None;
                }
            }
        }
        let mut child = {
            let mut guard = self._child.lock().unwrap();
            guard.take()
        };
        if let Some(child) = child.as_mut() {
            // Capture the pgid before the wait reaps the
            // leader (`child.id()` is None afterwards).
            let pid = child.id();
            if timeout(Duration::from_secs(5), child.wait()).await.is_err() {
                crate::process::kill_child_group(child);
                let _ = timeout(Duration::from_secs(5), child.wait()).await;
            }
            // Graceful leader exit is not group exit: tool
            // grandchildren Pi spawned stay in its process
            // group and were orphaned in the workspace when
            // shutdown only killed on deadline expiry.
            // Group-kill immediately after the reap (a group
            // with live members cannot have its pgid reused).
            if let Some(pid) = pid {
                crate::process::kill_process_group(pid);
            }
        }
    }

    /// Fire-and-forget frame (e.g. `extension_ui_response`).
    pub async fn send(&self, frame: Value) -> Result<()> {
        self.send_frame(&frame).await
    }

    /// Spawned `send`: the turn loop must not await the stdin
    /// lock inline while a large write is pending and the
    /// child floods stdout (self-deadlock, see jsonrpc.rs).
    pub fn send_detached(self: &Arc<Self>, frame: Value) {
        // Bounded detached sends; excess drops the frame and
        // kills the child group (see MAX_DETACHED_SENDS).
        let permit = match self.detached.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                self.kill_child();
                return;
            }
        };
        let transport = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = transport.send(frame).await;
        });
    }

    async fn send_frame(&self, frame: &Value) -> Result<()> {
        let mut line = serde_json::to_string(frame).map_err(AgentsError::Serde)?;
        line.push('\n');
        // Poison checked before and under the stdin lock;
        // dropping while waiting for the lock writes nothing
        // and poisons nothing (guard arms after the lock,
        // once stdin is present and the write starts).
        if self.write_poisoned.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "stdin poisoned by a cancelled write",
            ));
        }
        let mut guard = self.stdin.lock().await;
        if self.write_poisoned.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "stdin poisoned by a cancelled write",
            ));
        }
        let stdin = guard.as_mut().ok_or_else(|| {
            AgentsError::provider(&self.provider_id, "Pi process stdin is closed")
        })?;
        #[cfg(test)]
        self.writes_started.fetch_add(1, Ordering::SeqCst);
        let poisoned = self.write_poisoned.clone();
        let closed = self.closed.clone();
        let child = self._child.clone();
        let pending = self.pending.clone();
        let stderr_tail = self.stderr_tail.clone();
        let mut write_guard = crate::process::WriteGuard::armed(move || {
            // Partial frame: poison, close + drain pending,
            // kill the group (see `jsonrpc.rs`).
            poisoned.store(true, Ordering::SeqCst);
            closed.store(true, Ordering::SeqCst);
            crate::process::kill_child_slot(&child);
            let mut pending = pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let ended = format!(
                "Pi process ended{}",
                crate::process::stderr_suffix(&stderr_tail)
            );
            for (_, (_, tx)) in pending.drain() {
                let _ = tx.send(Err(ended.clone()));
            }
        });
        // No-progress deadline: a Pi that stops reading stdin
        // must not park the sender (and shutdown behind the
        // stdin lock) forever; the response-wait timeout alone
        // never starts while the send blocks.
        let result = crate::process::write_with_progress_deadline(
            stdin,
            line.as_bytes(),
            crate::process::SEND_PROGRESS_DEADLINE,
        )
        .await;
        match result {
            Ok(()) => {
                write_guard.disarm();
                Ok(())
            }
            // Guard stays armed: drop poisons + kills, as a
            // timed-out/failed write may be partial.
            Err(e) => Err(AgentsError::provider(&self.provider_id, e.to_string())),
        }
    }
}

/// Persistence handle from a `get_state` response data object:
/// `sessionId` is the id, `sessionFile` the native handle Pi
/// resumes from (`--session <path|id>`).
fn persistence_from_state(provider: &str, state: &Value) -> Option<PersistenceHandle> {
    // Over-cap either field reads as no handle (this
    // constructor has no error channel): a frame-sized
    // sessionId/sessionFile must not be retained, persisted,
    // or echoed as `--session <id|path>` on resume. Dropping
    // only the native handle would keep a session id whose
    // resumability is unproven, so the whole handle drops.
    let session_id = state.get("sessionId")?.as_str()?.trim();
    if session_id.is_empty() || !agents_core::provider_id_within_cap(session_id) {
        return None;
    }
    let native_handle = state
        .get("sessionFile")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty());
    if native_handle.is_some_and(|native| !agents_core::provider_id_within_cap(native)) {
        return None;
    }
    Some(PersistenceHandle {
        provider: provider.to_string(),
        session_id: session_id.to_string(),
        native_handle: native_handle.map(str::to_string),
        metadata: None,
    })
}

/// Resolve a rewind target to a Pi fork entry id from
/// `get_fork_messages` (`messages`: `(entryId, text)` user
/// messages on the active branch, in order). Owned timeline ids
/// are synthetic, so matching is by exact text: the target's
/// ordinal among user messages picks the entry when it points at
/// an exact match, a unique exact match resolves on its own
/// (ordinals can drift when steered/switch prompts entered Pi
/// without a timeline user row), and duplicate exact texts the
/// ordinal does not disambiguate are refused rather than forked
/// at a guessed point.
fn resolve_fork_entry(messages: &[(String, String)], target: &RewindTarget) -> Result<String> {
    if let Some(ordinal) = target.ordinal {
        // Batch-joined prompt covering the target ordinal
        // with the target as a component: refuse instead
        // of falling back to a later unique exact match
        // (same flaw as Codex rewind, loop 80).
        for (index, (_, text)) in messages.iter().enumerate() {
            if let Some(span) = crate::common::joined_component_span(text, &target.text) {
                if (index..index + span).contains(&ordinal) {
                    return Err(AgentsError::RewindNotApplied);
                }
            }
        }
        if let Some((entry_id, text)) = messages.get(ordinal) {
            if text == &target.text {
                return Ok(entry_id.clone());
            }
            // Ordinal identity is a joined prompt that is
            // not the target: history diverged, a later
            // unique match is not the same prompt.
            if text.contains('\n') {
                return Err(AgentsError::RewindNotApplied);
            }
        }
    }
    let matches: Vec<&(String, String)> = messages
        .iter()
        .filter(|(_, text)| text == &target.text)
        .collect();
    match matches.len() {
        1 => Ok(matches[0].0.clone()),
        0 => Err(AgentsError::RewindMessageNotFound {
            message_id: target.message_id.clone(),
        }),
        n => Err(AgentsError::RewindAmbiguous { matches: n }),
    }
}

/// Synthetic catalog model id served when no models are
/// configured: selectable in listings (it means "Pi's own
/// default"), but never sent to Pi — create/resume
/// normalize it to no model override and `set_model`
/// treats it as a clear (refused live when a model is
/// applied, since Pi has no clear shape). With
/// configured models the catalog is those models and this
/// id is not synthetic (an explicit user model of the same
/// name passes through).
pub const PI_SYNTHETIC_MODEL: &str = "pi-default";

fn normalize_pi_model(model: Option<String>, synthetic: bool) -> Option<String> {
    match model {
        Some(id) if synthetic && id == PI_SYNTHETIC_MODEL => None,
        other => other,
    }
}

/// A Pi client.
pub struct PiClient {
    id: String,
    /// Resolved at construction; re-resolved while missing
    /// (installed since; bare-name misses negative-cached
    /// briefly) at is_available/create/resume.
    binary: crate::common::BinarySlot,
    binary_name: String,
    args: Vec<String>,
    env: HashMap<String, String>,
    models: Vec<AgentModelDefinition>,
    models_configured: bool,
    modes: Vec<AgentMode>,
    rpc_timeout: Duration,
}

impl PiClient {
    // new() scans PATH/env for the provider binary; Default would hide that.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let spec = crate::cli::builtin_specs()
            .into_iter()
            .find(|s| s.base_id == "pi")
            .expect("pi spec exists");
        Self::from_spec(spec)
    }

    /// Custom providers extending `pi` keep the RPC driver under
    /// their own id, with their command/args/env/models.
    pub fn from_spec(spec: crate::cli::ProviderSpec) -> Self {
        PiClient {
            id: spec.id.to_string(),
            binary: crate::common::BinarySlot::new(find_binary(&spec.binary), &spec.binary),
            binary_name: spec.binary.to_string(),
            args: spec.extra_args.clone(),
            env: spec.env.clone(),
            models: spec.models.clone(),
            models_configured: spec.models_configured,
            modes: if spec.modes.is_empty() {
                crate::cli::builtin_modes("pi")
            } else {
                spec.modes.clone()
            },
            rpc_timeout: spec
                .rpc_timeout_ms
                .filter(|ms| *ms > 0)
                .map(Duration::from_millis)
                .unwrap_or(DEFAULT_TIMEOUT),
        }
    }

    /// Build a client around an explicit command (tests use a mock script).
    pub fn with_command(binary: PathBuf, args: Vec<String>) -> Self {
        Self::with_id_and_command("pi", binary, args)
    }

    /// [`Self::with_command`] under a custom registered id
    /// (the `extends: "pi"` shape): errors name this id.
    pub fn with_id_and_command(id: &str, binary: PathBuf, args: Vec<String>) -> Self {
        PiClient {
            id: id.to_string(),
            binary_name: binary.to_string_lossy().to_string(),
            binary: crate::common::BinarySlot::resolved(binary),
            args,
            env: HashMap::new(),
            models: Vec::new(),
            models_configured: false,
            modes: crate::cli::builtin_modes("pi"),
            rpc_timeout: DEFAULT_TIMEOUT,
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
        self.validate_provider_options(config.provider_options.as_ref())?;
        self.validate_system_prompt(config.system_prompt.as_deref())?;
        self.validate_mcp_servers(config.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            config.thinking_option_id.as_deref(),
            config.model.as_deref(),
            Some(&crate::common::models_catalog(&self.models)),
        )?;
        // Pi has only `default`: any other mode rejects here
        // instead of being ignored at spawn while the record
        // and runtime claim it (set_mode already refused).
        crate::common::validate_mode(&self.id, &self.modes, config.mode_id.as_deref())?;
        // Custom provider models[0] is the catalog default
        // (registry); it must reach the launch argv, not just
        // the session's reported model — otherwise Pi falls
        // back to its own default model on a custom endpoint.
        // Bare ids are fine here (Pi resolves `--model`
        // itself); malformed ids reject before spawn, the
        // same shape rule `set_model` applies.
        let effective_model = normalize_pi_model(config.model.clone(), self.models.is_empty())
            .or_else(|| crate::common::default_model(&self.models));
        validate_pi_model_shape(&self.id, effective_model.as_deref())?;
        let binary =
            crate::common::resolve_binary(&self.binary, &self.binary_name).ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "provider '{}' CLI binary '{}' not found on PATH",
                    self.id, self.binary_name
                ))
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
            effective_model.as_deref(),
            config.thinking_option_id.as_deref(),
            session_arg.as_deref(),
            false,
        ));
        let (transport, mut events) =
            PiTransport::spawn(&self.id, &binary, &args, &config.cwd, &self.env).await?;
        // Drain setup-phase events so a flooding child cannot
        // fill the bounded channel and strand the response.
        let state = crate::jsonrpc::drain_while(
            &mut events,
            transport.request(json!({ "type": "get_state" }), Some(self.rpc_timeout)),
        )
        .await?;
        // Proven shape (Pi 1.10.0): data.sessionId + data.sessionFile.
        let captured = persistence_from_state(&self.id, &state).or(resume);
        let session_id = captured.as_ref().map(|h| h.session_id.clone());
        Ok(Arc::new(PiSession {
            provider_id: self.id.clone(),
            transport,
            events: Arc::new(Mutex::new(Some(events))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: AtomicBool::new(false),
            active: AtomicBool::new(false),
            dead: Arc::new(AtomicBool::new(false)),
            steer_gate: crate::common::SteerGate::new(),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(effective_model),
            default_model: crate::common::default_model(&self.models),
            thinking_option_id: config.thinking_option_id.clone(),
            synthetic_model: self.models.is_empty(),
            modes: self.modes.clone(),
            session_id: Mutex::new(session_id),
            persistence: Mutex::new(captured),
            rpc_timeout: self.rpc_timeout,
            abort_grace: Duration::from_secs(5),
        }))
    }
}

/// Single capability constructor: client and session advertise
/// the same flags.
fn pi_caps() -> &'static AgentCapabilityFlags {
    static CAPS: std::sync::OnceLock<AgentCapabilityFlags> = std::sync::OnceLock::new();
    CAPS.get_or_init(|| AgentCapabilityFlags {
        supports_session_persistence: true,
        supports_reasoning_stream: true,
        // Pi reads MCP servers from mcp.json (agent dir /
        // trusted project); there is no per-session injection
        // surface, so paseo MCP is not offered to Pi sessions.
        supports_mcp_servers: false,
        // No proven Pi RPC/argv system prompt shape is wired
        // in-tree: reject, never silently drop.
        supports_system_prompt: Some(false),
        // Thinking selection rides `--thinking` at spawn.
        // No live Pi RPC shape is wired in-tree, so a live
        // change to a different value refuses explicitly
        // (set_thinking_option); it applies at next
        // create/resume when no live session is attached.
        supports_thinking_option: Some(true),
        // No Pi RPC/argv providerOptions shape is wired
        // in-tree: reject non-null values, never drop them.
        supports_provider_options: Some(false),
        supports_rewind_conversation: Some(true),
        supports_fork_current: Some(true),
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
impl AgentClient for PiClient {
    fn provider(&self) -> &str {
        &self.id
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        pi_caps()
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        self.spawn_session(config, None).await
    }

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        crate::common::resume_handle_id(&self.id, Some("pi"), "Pi", handle, true)?;
        self.spawn_session(overrides, Some(handle.clone())).await
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        let models = if self.models.is_empty() {
            vec![AgentModelDefinition {
                provider: self.id.clone(),
                id: PI_SYNTHETIC_MODEL.to_string(),
                aliases: None,
                is_selectable: Some(true),
                label: "Pi (default model)".to_string(),
                description: Some(
                    "Synthetic entry: selecting it keeps Pi's own default model; \
                     it is never sent to Pi."
                        .to_string(),
                ),
                is_default: Some(true),
                context_window_max_tokens: None,
                thinking_options: None,
                default_thinking_option_id: None,
                legacy: None,
            }]
        } else {
            self.models.clone()
        };
        Ok(ProviderCatalog {
            // Only explicit user-configured `models` are a
            // complete catalog: the synthetic entry and an
            // `additionalModels`-only list over the empty
            // built-in base are partial (registry sets
            // `models_configured` from `models` alone).
            incomplete: Some(!self.models_configured),
            models,
            modes: self.modes.clone(),
            default_mode_id: Some("default".into()),
        })
    }

    async fn is_available(&self) -> bool {
        crate::common::resolve_binary(&self.binary, &self.binary_name).is_some()
    }
}

/// One Pi RPC session.
pub struct PiSession {
    provider_id: String,
    transport: Arc<PiTransport>,
    events: Arc<Mutex<Option<crate::transport_channel::ByteBoundedReceiver<PiEvent>>>>,
    cancelled: AtomicBool,
    interrupt_epoch: crate::common::InterruptEpoch,
    closed: AtomicBool,
    /// A `run` turn is executing (steer/fork guards).
    active: AtomicBool,
    /// Process state no longer matches the parent handle
    /// (fork switch-back failed): evict, never reuse.
    dead: Arc<AtomicBool>,
    steer_gate: crate::common::SteerGate,
    turn_counter: AtomicU64,
    model: Mutex<Option<String>>,
    /// Configured catalog default a clear returns to
    /// (`set_model(None)` / the synthetic id). `None` with
    /// no configured models: Pi's own default id is
    /// unknown and Pi RPC has no clear shape, so clearing
    /// an applied model refuses instead of stamping `None`
    /// while the process keeps running it.
    default_model: Option<String>,
    /// Thinking selection this process was launched with
    /// (`--thinking`); immutable for the session's life.
    thinking_option_id: Option<String>,
    /// Catalog was the synthetic `pi-default` entry (no
    /// configured models): `set_model` normalizes it to
    /// no override instead of forwarding a bare id Pi
    /// would reject.
    synthetic_model: bool,
    modes: Vec<AgentMode>,
    /// Native session id; a fork replaces it, hence the lock.
    session_id: Mutex<Option<String>>,
    /// Captured at spawn from `get_state`, refreshed after each
    /// turn (the session file exists once Pi has messages).
    persistence: Mutex<Option<PersistenceHandle>>,
    rpc_timeout: Duration,
    /// Grace for `agent_settled` after abort before the child
    /// is killed (never reused with a live turn).
    abort_grace: Duration,
}

/// Shape gate shared by create/resume and `set_model`:
/// `None`, a bare id, and `provider/model` (the model side
/// may itself contain `/`) are well-formed; an empty id or
/// a `/` with an empty side is malformed and rejects before
/// spawn/stamp instead of reaching `--model` / the RPC as a
/// selection Pi never agreed to run.
fn validate_pi_model_shape(provider_id: &str, model: Option<&str>) -> Result<()> {
    match model {
        None => Ok(()),
        Some(id) if id.trim().is_empty() => Err(AgentsError::provider(
            provider_id,
            "model id is empty; use 'provider/model' or a bare model id",
        )),
        Some(id) => match id.split_once('/') {
            Some((provider, model)) if provider.is_empty() || model.is_empty() => {
                Err(AgentsError::provider(
                    provider_id,
                    format!(
                        "model '{id}' is malformed for Pi (empty provider or model side); use 'provider/model' or a bare model id"
                    ),
                ))
            }
            _ => Ok(()),
        },
    }
}

/// Resolve a `set_model` argument to Pi's `(provider, modelId)`
/// pair. `None` forwards nothing (callers resolve a clear to
/// the catalog default first, or refuse it). A bare id is
/// valid at create/resume, where Pi resolves `--model`
/// itself, but the live RPC has no bare shape and no
/// model-list surface is wired to resolve one, so it refuses
/// typed with that guidance; a malformed id refuses as
/// malformed, matching create/resume.
fn pi_set_model_target<'a>(
    provider_id: &str,
    model_id: Option<&'a str>,
) -> Result<Option<(&'a str, &'a str)>> {
    validate_pi_model_shape(provider_id, model_id)?;
    match model_id {
        None => Ok(None),
        Some(id) => match id.split_once('/') {
            Some((provider, model)) => Ok(Some((provider, model))),
            None => Err(AgentsError::provider(
                provider_id,
                format!(
                    "model '{id}' must be 'provider/model' for Pi set_model; bare model ids are not forwarded live (Pi resolves a bare --model at create/resume, so start or resume a session with '{id}', or set an explicit 'provider/model')"
                ),
            )),
        },
    }
}

impl PiSession {
    fn timeline_event(&self, turn_id: &str, kind: agents_core::TimelineKind) -> AgentStreamEvent {
        crate::common::timeline_event(&self.provider_id, turn_id, kind)
    }

    /// Idle control-plane request: drain and discard queued
    /// events while awaiting, so an idle flood filling the
    /// bounded channel cannot strand the response behind it.
    /// During a turn `run` holds the receiver and drains it, so
    /// go direct.
    async fn request_draining(
        &self,
        command: Value,
        wait_timeout: Option<Duration>,
    ) -> Result<Value> {
        // Restore-posture guard: aborting the idle request
        // returns the receiver instead of wedging the session.
        let mut events = crate::common::ReceiverGuard::take_restore(&self.events);
        let result = match events.as_mut() {
            Some(rx) => {
                crate::jsonrpc::drain_while(rx, self.transport.request(command, wait_timeout)).await
            }
            None => self.transport.request(command, wait_timeout).await,
        };
        if let Some(events) = events.as_mut() {
            events.restore();
        }
        result
    }

    fn accumulate_usage(event: &Value, usage: &mut Option<AgentUsage>) {
        if event.get("type").and_then(|v| v.as_str()) != Some("message_end") {
            return;
        }
        let Some(message) = event.get("message") else {
            return;
        };
        if message.get("role").and_then(|v| v.as_str()) != Some("assistant") {
            return;
        }
        let Some(u) = message.get("usage") else {
            return;
        };
        let get = |k: &str| u.get(k).and_then(|v| v.as_u64()).unwrap_or(0);
        let cost = u
            .get("cost")
            .and_then(|c| c.get("total"))
            .and_then(|v| v.as_f64());
        let entry = usage.get_or_insert_with(Default::default);
        entry.input_tokens = Some(entry.input_tokens.unwrap_or(0).saturating_add(get("input")));
        entry.cached_input_tokens = Some(
            entry
                .cached_input_tokens
                .unwrap_or(0)
                .saturating_add(get("cacheRead").saturating_add(get("cacheWrite"))),
        );
        entry.output_tokens = Some(
            entry
                .output_tokens
                .unwrap_or(0)
                .saturating_add(get("output")),
        );
        if let Some(cost) = cost {
            entry.total_cost_usd = Some(entry.total_cost_usd.unwrap_or(0.0) + cost);
        }
    }

    /// Control request while draining incoming, tracking
    /// whether `agent_settled` passed during the drain (the
    /// generic drain_while would discard it and the abort path
    /// would wait for a second settled that never comes).
    async fn request_tracking_settled(
        &self,
        incoming: &mut crate::transport_channel::ByteBoundedReceiver<PiEvent>,
        command: Value,
        wait: Duration,
        settled: &mut bool,
    ) {
        let request = self.transport.request(command, Some(wait));
        tokio::pin!(request);
        loop {
            tokio::select! {
                biased;
                _ = &mut request => break,
                msg = incoming.recv() => match msg {
                    Some(event) => {
                        if event.get("type").and_then(|v| v.as_str())
                            == Some("agent_settled")
                        {
                            *settled = true;
                        }
                    }
                    None => break,
                },
            }
        }
    }

    /// Handle one turn event frame; returns true on
    /// `agent_settled` (the turn is over). Shared by the prompt-ack
    /// wait and the main turn loop so events arriving before the
    /// ack are mapped, not queued behind a full bounded channel
    /// stranding the ack response.
    async fn handle_turn_event(
        &self,
        event: &Value,
        turn_id: &str,
        events: &AgentEventSink,
        final_text: &mut String,
        turn_error: &mut Option<String>,
        usage: &mut Option<AgentUsage>,
    ) -> bool {
        Self::accumulate_usage(event, usage);
        match event.get("type").and_then(|t| t.as_str()) {
            Some("agent_settled") => {
                if event.get("aborted").and_then(|a| a.as_bool()) == Some(true)
                    && turn_error.is_none()
                {
                    *turn_error = Some("turn aborted".to_string());
                }
                true
            }
            Some("message_end") => {
                let message = event.get("message");
                match message
                    .and_then(|m| m.get("stopReason"))
                    .and_then(|r| r.as_str())
                {
                    Some("error") => {
                        *turn_error = Some(
                            message
                                .and_then(|m| m.get("errorMessage"))
                                .and_then(|e| e.as_str())
                                .unwrap_or("Pi turn failed")
                                .to_string(),
                        );
                    }
                    // Truncation is not completion: a `length`
                    // stop settles failed unless a later
                    // successful assistant message recovers it
                    // (below). Settling Ok hid a cut-off answer
                    // as a finished turn.
                    Some("length") => {
                        *turn_error = Some(
                            "turn stopped at the length limit (stopReason: length)".to_string(),
                        );
                    }
                    // An aborted message is not completion
                    // either: it settles canceled when we asked
                    // for the abort (the cancelled flag decides
                    // at turn end) and failed when Pi aborted
                    // on its own. `agent_settled.aborted` alone
                    // missed this shape (settled can report
                    // `aborted: false` after it).
                    Some("aborted") => {
                        *turn_error = Some("turn aborted".to_string());
                    }
                    // A later successful assistant message (the
                    // auto-retry recovered) clears the earlier
                    // error: the turn must not settle failed on
                    // a stale failure.
                    Some("stop" | "toolUse")
                        if message.and_then(|m| m.get("role")).and_then(|r| r.as_str())
                            == Some("assistant") =>
                    {
                        *turn_error = None;
                    }
                    _ => {}
                }
                self.map_event(event, turn_id, events, final_text);
                false
            }
            Some("auto_retry_end") | Some("auto_retry_success") => {
                if event.get("success").and_then(|v| v.as_bool()) == Some(true)
                    || event.get("type").and_then(|t| t.as_str()) == Some("auto_retry_success")
                {
                    *turn_error = None;
                } else if let Some(final_error) = event.get("finalError").and_then(|e| e.as_str()) {
                    *turn_error = Some(final_error.to_string());
                }
                false
            }
            Some("extension_ui_request") => {
                // No UI surface in the core: cancel the dialog
                // instead of leaving Pi blocked.
                if let Some(id) = event.get("id").and_then(|v| v.as_str()) {
                    self.transport.send_detached(json!({
                        "type": "extension_ui_response",
                        "id": id,
                        "cancelled": true,
                    }));
                }
                false
            }
            _ => {
                self.map_event(event, turn_id, events, final_text);
                false
            }
        }
    }

    /// Map one Pi event frame to core events, accumulating assistant text.
    fn map_event(
        &self,
        event: &Value,
        turn_id: &str,
        events: &AgentEventSink,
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
                        agents_core::push_bounded_final_text(final_text, delta);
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
        &self.provider_id
    }

    fn id(&self) -> Option<String> {
        self.session_id.lock().unwrap().clone()
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        pi_caps()
    }

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is closed",
            ));
        }
        if self.dead.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is dead (fork switch-back failed); resume the parent session",
            ));
        }
        // Claim the turn before touching shared flags: a second
        // concurrent run must not reset `cancelled` under the
        // turn already executing. The guard clears `active` on
        // every exit path.
        let interrupt_epoch = self.interrupt_epoch.capture();
        let _turn_claim = crate::common::claim_turn(&self.active, &self.provider_id, "Pi")?;
        // Steer gate: setup until the prompt ack below;
        // guard returns it to idle on every exit.
        let _steer_turn = self.steer_gate.begin_setup();
        self.cancelled.store(false, Ordering::SeqCst);
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id("pi", turn_no);
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.provider_id.clone(),
            turn_id: Some(turn_id.clone()),
        });
        // Abandon-posture guard: aborting the turn future
        // marks the session dead (dead flag + child killed;
        // the turn claim clears `active`) instead of dropping
        // the receiver and wedging the slot empty.
        let abandon_transport = self.transport.clone();
        let abandon_dead = self.dead.clone();
        let mut incoming = crate::common::ReceiverGuard::take_abandon(&self.events, move || {
            abandon_dead.store(true, Ordering::SeqCst);
            abandon_transport.kill_child();
        })
        .ok_or_else(|| {
            AgentsError::provider(&self.provider_id, "Pi session already has a running turn")
        })?;
        // Interrupt landed after the claim, before the
        // prompt dispatch: settle canceled without sending
        // the prompt request.
        if self.interrupt_epoch.changed_since(interrupt_epoch) {
            incoming.restore();
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider_id.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id: self.session_id.lock().unwrap().clone().unwrap_or_default(),
                final_text: String::new(),
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        // Pi acks the prompt on acceptance (data.disposition);
        // agent_settled marks the real end of the turn, after
        // retries/compaction/steering drain. A "handled"
        // disposition means an extension consumed the prompt and
        // no run started, so there is nothing to wait for.
        // Events can arrive before the ack (a fast turn settles
        // first), so map them while awaiting it: with the bounded
        // incoming channel, not draining here would let a flood
        // fill the queue and strand the ack response behind it.
        let mut final_text = String::new();
        let mut turn_error: Option<String> = None;
        let mut usage: Option<AgentUsage> = None;
        let mut settled = false;
        let ack_fut = self.transport.request(
            json!({ "type": "prompt", "message": prompt }),
            Some(self.rpc_timeout),
        );
        tokio::pin!(ack_fut);
        let ack = loop {
            tokio::select! {
                ack = &mut ack_fut => break ack,
                incoming_msg = incoming.recv() => {
                    match incoming_msg {
                        Some(event) => {
                            if self
                                .handle_turn_event(
                                    &event,
                                    &turn_id,
                                    events,
                                    &mut final_text,
                                    &mut turn_error,
                                    &mut usage,
                                )
                                .await
                            {
                                settled = true;
                            }
                        }
                        None => {
                            break Err(AgentsError::provider(
                                &self.provider_id,
                                format!(
                                    "Pi process ended mid-turn{}",
                                    self.transport.stderr_suffix()
                                ),
                            ));
                        }
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(RECV_TICK_MS)) => {
                    if self.cancelled.load(Ordering::SeqCst) {
                        // Enter the main loop, whose cancel path
                        // clears the queue and aborts; the ack
                        // waiter is dropped and a late response
                        // resolves into the void.
                        break Ok(json!({ "disposition": "started" }));
                    }
                }
            }
        };
        let outcome: Result<()> = match ack {
            Err(e) => Err(e),
            Ok(data) if data.get("disposition").and_then(|d| d.as_str()) == Some("handled") => {
                Ok(())
            }
            Ok(_) => {
                // Prompt dispatched and acked `started`:
                // steers may enter unless the turn already
                // settled ahead of the ack or was cancelled.
                if !settled && !self.cancelled.load(Ordering::SeqCst) {
                    self.steer_gate.mark_active();
                } else {
                    self.steer_gate.close();
                }
                while !settled {
                    if self.cancelled.load(Ordering::SeqCst) {
                        // Esc semantics: clear queued steer/follow-up
                        // first, or abort lets them run afterwards.
                        // Drain incoming while awaiting: this
                        // loop is the only consumer, so a flood
                        // filling the bounded channel would
                        // strand the ack behind it until timeout.
                        // Events during abort belong to the turn
                        // being torn down.
                        self.request_tracking_settled(
                            &mut incoming,
                            json!({ "type": "clear_queue" }),
                            Duration::from_secs(5),
                            &mut settled,
                        )
                        .await;
                        self.request_tracking_settled(
                            &mut incoming,
                            json!({ "type": "abort" }),
                            Duration::from_secs(30),
                            &mut settled,
                        )
                        .await;
                        // Wait (bounded) for agent_settled: breaking
                        // now would let the stale settled terminate
                        // the NEXT turn early. No settled within the
                        // grace: kill, never reuse a live turn.
                        let deadline = tokio::time::Instant::now() + self.abort_grace;
                        while !settled {
                            match timeout(Duration::from_millis(RECV_TICK_MS), incoming.recv())
                                .await
                            {
                                Ok(Some(event)) => {
                                    if event.get("type").and_then(|v| v.as_str())
                                        == Some("agent_settled")
                                    {
                                        settled = true;
                                    }
                                }
                                Ok(None) => break,
                                Err(_) if tokio::time::Instant::now() >= deadline => {
                                    self.transport.kill_child();
                                    break;
                                }
                                Err(_) => {}
                            }
                        }
                        turn_error = Some("turn interrupted".to_string());
                        break;
                    }
                    tokio::select! {
                        incoming_msg = incoming.recv() => {
                            match incoming_msg {
                                Some(event) => {
                                    if self
                                        .handle_turn_event(
                                            &event,
                                            &turn_id,
                                            events,
                                            &mut final_text,
                                            &mut turn_error,
                                            &mut usage,
                                        )
                                        .await
                                    {
                                        settled = true;
                                    }
                                }
                                None => {
                                    turn_error = Some(format!(
                                        "Pi process ended mid-turn{}",
                                        self.transport.stderr_suffix()
                                    ));
                                    break;
                                }
                            }
                        }
                        _ = tokio::time::sleep(Duration::from_millis(RECV_TICK_MS)) => {
                            // Tick: re-check the cancel flag.
                        }
                    }
                }
                // Drain events queued just before agent_settled
                // through the same handler, so a successful
                // message_end / retry success queued there still
                // clears an earlier turn_error (and usage is not
                // double-counted).
                while let Ok(event) = incoming.try_recv() {
                    self.handle_turn_event(
                        &event,
                        &turn_id,
                        events,
                        &mut final_text,
                        &mut turn_error,
                        &mut usage,
                    )
                    .await;
                }
                match turn_error {
                    Some(message) => Err(AgentsError::provider(&self.provider_id, message)),
                    None => Ok(()),
                }
            }
        };
        // Settle flip through the gate: an in-flight steer
        // wire finishes first, later steers refuse instead
        // of queueing into a settled turn.
        self.steer_gate.begin_closing().await;
        // Refresh the persistence handle: the session file is
        // only guaranteed to exist after the first turn. Drain
        // queued events while awaiting so a post-turn flood
        // cannot strand the response behind a full channel.
        let state = crate::jsonrpc::drain_while(
            &mut incoming,
            self.transport
                .request(json!({ "type": "get_state" }), Some(self.rpc_timeout)),
        )
        .await;
        incoming.restore();
        if let Ok(state) = state {
            if let Some(handle) = persistence_from_state(&self.provider_id, &state) {
                *self.persistence.lock().unwrap() = Some(handle);
            }
        }
        if self.cancelled.load(Ordering::SeqCst) && outcome.is_err() {
            // Interrupt settles canceled, not as a provider error.
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider_id.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id: self.session_id.lock().unwrap().clone().unwrap_or_default(),
                final_text,
                usage,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        match outcome {
            Ok(()) => {
                let _ = events.send(AgentStreamEvent::TurnCompleted {
                    provider: self.provider_id.clone(),
                    usage: usage.clone(),
                    turn_id: Some(turn_id),
                    metrics: None,
                });
                Ok(AgentRunResult {
                    session_id: self.session_id.lock().unwrap().clone().unwrap_or_default(),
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
    }

    async fn steer_active_turn(&self, prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        // Gate check + wire under one hold: idle/setup/
        // closing refuse without sending (Pi would queue
        // an idle steer into a turn nobody streams; during
        // setup the steer frame could beat the prompt).
        // Cancelled/closed/dead refuse under the hold.
        let Some(_gate) = self.steer_gate.lock_active().await else {
            return Ok(false);
        };
        if self.cancelled.load(Ordering::SeqCst)
            || self.closed.load(Ordering::SeqCst)
            || self.dead.load(Ordering::SeqCst)
        {
            return Ok(false);
        }
        // Pi steers by sending a follow-up prompt into the live turn.
        match self
            .transport
            .request(
                json!({ "type": "steer", "message": prompt }),
                Some(self.rpc_timeout),
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(_) => Ok(false),
        }
    }

    async fn interrupt(&self) -> Result<()> {
        self.steer_gate.close();
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.steer_gate.close();
        self.closed.store(true, Ordering::SeqCst);
        // A turn in flight settles canceled, not as a
        // provider failure from the shutdown kill.
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        self.transport.shutdown().await;
        Ok(())
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        Ok(crate::common::runtime_info(
            self.provider_id.clone(),
            self.session_id.lock().unwrap().clone(),
            self.model.lock().unwrap().clone(),
            self.thinking_option_id.clone(),
            Some("default".into()),
        ))
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(self.modes.clone())
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some("default".into()))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        // Pi RPC has no mode switch; only the `default` mode
        // this session actually runs in is accepted. Anything
        // else is the shared unknown-mode refusal, not a
        // silent no-op success.
        crate::common::validate_mode(&self.provider_id, &self.modes, Some(mode_id))
    }

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        // `None` — and the synthetic catalog id, normalized
        // to it — is a clear: return to the catalog default
        // live through the same `set_model` RPC, or refuse
        // when no default is known / the default has no
        // `provider/model` shape to send. It never stamps
        // `None` while the process keeps its current model
        // (create/resume with no model applies the catalog
        // default in the launch argv, so live clear must
        // land on the same effective model).
        let clear =
            model_id.is_none() || (self.synthetic_model && model_id == Some(PI_SYNTHETIC_MODEL));
        if clear {
            let current = self.model.lock().unwrap().clone();
            return match &self.default_model {
                Some(default) if current.as_deref() != Some(default.as_str()) => {
                    // A bare catalog default applies at
                    // create/resume (`--model`) but has no
                    // live RPC shape: refuse the clear with
                    // that guidance, stamp untouched. (Already
                    // on the default is the `Some(_)` no-op.)
                    let (provider, model) =
                        pi_set_model_target(&self.provider_id, Some(default)).map_err(|e| {
                            AgentsError::InvalidConfig(format!(
                                "model cannot be cleared to the catalog default '{default}' on a live session of provider '{}': {e}",
                                self.provider_id
                            ))
                        })?.unwrap();
                    self.request_draining(
                        json!({ "type": "set_model", "provider": provider, "modelId": model }),
                        Some(self.rpc_timeout),
                    )
                    .await?;
                    *self.model.lock().unwrap() = Some(default.clone());
                    Ok(())
                }
                Some(_) => Ok(()),
                None if current.is_none() => Ok(()),
                None => Err(AgentsError::InvalidConfig(format!(
                    "model cannot be cleared on a live session of provider '{}' \
                     (Pi has no clear-model shape and its own default model \
                     is unknown, so the current model '{}' would keep \
                     running): set an explicit 'provider/model' or start a \
                     new session (docs/providers.md capability matrix)",
                    self.provider_id,
                    current.unwrap_or_default()
                ))),
            };
        }
        let model_id = model_id.unwrap();
        // Malformed rejects as at create/resume, even when it
        // matches a legacy stamp. Re-selecting the model
        // already running is a no-op success — including a
        // bare id launched via `--model`, which has no live
        // RPC shape to re-send. Any other bare id refuses
        // typed (see `pi_set_model_target`) instead of
        // reporting success while Pi keeps the old model.
        // The local model only moves after Pi acks.
        validate_pi_model_shape(&self.provider_id, Some(model_id))?;
        if self.model.lock().unwrap().as_deref() == Some(model_id) {
            return Ok(());
        }
        let (provider, model) = pi_set_model_target(&self.provider_id, Some(model_id))?.unwrap();
        self.request_draining(
            json!({ "type": "set_model", "provider": provider, "modelId": model }),
            Some(self.rpc_timeout),
        )
        .await?;
        *self.model.lock().unwrap() = Some(model_id.to_string());
        Ok(())
    }

    async fn set_thinking_option(&self, thinking_option_id: Option<&str>) -> Result<()> {
        // `--thinking` is launch argv and no live Pi RPC
        // shape is proven in-tree: the already-applied value
        // is a no-op success, a different value (or clearing
        // an applied one) refuses instead of stamping a
        // selection this process does not run with. The new
        // value applies when the session is next
        // created/resumed with no live session attached.
        let next = thinking_option_id.filter(|id| !id.trim().is_empty());
        if next == self.thinking_option_id.as_deref() {
            return Ok(());
        }
        Err(AgentsError::InvalidConfig(format!(
            "thinkingOptionId cannot be changed on a live session of \
             provider '{}' (Pi applies --thinking at session creation; \
             no proven live shape is wired): stop the runtime or \
             switch with no live session so the new value applies \
             at resume (docs/providers.md capability matrix)",
            self.provider_id
        )))
    }

    fn is_dead(&self) -> bool {
        // Closed is dead for reuse even before the transport
        // reader observes the shutdown kill: run refuses a
        // closed session, so evict/resume instead of reuse.
        self.closed.load(Ordering::SeqCst)
            || self.dead.load(Ordering::SeqCst)
            || self.transport.is_closed()
    }

    fn is_turn_active(&self) -> bool {
        self.active.load(Ordering::SeqCst)
    }

    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(!self.active.load(Ordering::SeqCst))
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
        self.persistence.lock().unwrap().clone()
    }

    async fn fork_current(&self) -> Result<PersistenceHandle> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is closed",
            ));
        }
        if self.active.load(Ordering::SeqCst) {
            // Clone mid-turn would switch this process to the
            // clone under the running turn. Refuse, no wire.
            return Err(AgentsError::provider(
                &self.provider_id,
                "cannot fork while a turn is running",
            ));
        }
        if self.dead.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is dead (fork switch-back failed); resume the parent session",
            ));
        }
        // Pi RPC `clone` duplicates the active branch into a new
        // session at the current position and switches this
        // process to the clone. Capture the parent handle first,
        // read the clone's handle, then switch back so the
        // parent agent keeps its own session file. Any failure
        // after the clone applied leaves this process on the
        // clone (or in unknown state): mark dead and kill the
        // child so the orchestrator evicts and resumes the
        // parent handle, instead of the parent silently
        // continuing on the fork. The error names the fork id
        // when known so it can be resumed manually.
        let parent = self.persistence.lock().unwrap().clone();
        let cloned = self
            .request_draining(json!({ "type": "clone" }), Some(self.rpc_timeout))
            .await?;
        if cloned.get("cancelled").and_then(|c| c.as_bool()) == Some(true) {
            return Err(AgentsError::RewindNotApplied);
        }
        let mark_dead = |message: String| {
            self.dead.store(true, Ordering::SeqCst);
            self.transport.kill_child();
            AgentsError::provider(&self.provider_id, message)
        };
        let state = match self
            .request_draining(json!({ "type": "get_state" }), Some(self.rpc_timeout))
            .await
        {
            Ok(state) => state,
            Err(e) => {
                return Err(mark_dead(format!(
                    "Pi clone applied but reading the fork handle failed ({e}); session marked dead"
                )));
            }
        };
        let fork = match persistence_from_state(&self.provider_id, &state) {
            Some(fork) => fork,
            None => {
                return Err(mark_dead(
                    "Pi clone applied but gave no session handle; session marked dead".into(),
                ));
            }
        };
        let Some(parent_path) = parent
            .as_ref()
            .and_then(|handle| handle.native_handle.clone())
        else {
            return Err(mark_dead(format!(
                "Pi clone applied (fork {}) but the parent session has no file to switch back to; session marked dead",
                fork.session_id
            )));
        };
        match self
            .request_draining(
                json!({ "type": "switch_session", "sessionPath": parent_path }),
                Some(self.rpc_timeout),
            )
            .await
        {
            Ok(data) if data.get("cancelled").and_then(|c| c.as_bool()) != Some(true) => {
                Ok(fork)
            }
            Ok(_) => Err(mark_dead(format!(
                "Pi clone applied (fork {}) but switching back to the parent session was cancelled; session marked dead",
                fork.session_id
            ))),
            Err(e) => Err(mark_dead(format!(
                "Pi clone applied (fork {}) but switching back to the parent session failed ({e}); session marked dead",
                fork.session_id
            ))),
        }
    }

    async fn rewind_conversation(
        &self,
        target: &RewindTarget,
    ) -> Result<Option<PersistenceHandle>> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is closed",
            ));
        }
        // Pi RPC (docs/rpc-commands.md in the Pi package):
        // `get_fork_messages` -> data.messages [{entryId, text}]
        // (user messages on the active branch); `fork {entryId}`
        // creates a new session forked before that user message
        // and answers data {text, cancelled}.
        let data = self
            .request_draining(
                json!({ "type": "get_fork_messages" }),
                Some(self.rpc_timeout),
            )
            .await?;
        let messages: Vec<(String, String)> = data
            .get("messages")
            .and_then(|m| m.as_array())
            .map(|list| {
                list.iter()
                    .filter_map(|m| {
                        // Over-cap entry ids are not retained
                        // or echoed in the fork request.
                        let entry_id = m.get("entryId")?.as_str()?;
                        if !agents_core::provider_id_within_cap(entry_id) {
                            return None;
                        }
                        Some((entry_id.to_string(), m.get("text")?.as_str()?.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let entry_id = resolve_fork_entry(&messages, target)?;
        let forked = self
            .request_draining(
                json!({ "type": "fork", "entryId": entry_id }),
                Some(self.rpc_timeout),
            )
            .await?;
        if forked.get("cancelled").and_then(|c| c.as_bool()) == Some(true) {
            // A session_before_fork extension cancelled: provider
            // history is unchanged, so the core must not retire.
            return Err(AgentsError::RewindNotApplied);
        }
        // The fork is a new session (new id + file): refresh both
        // so persistence/resume follow the rewound branch. A
        // failed refresh does not un-apply the fork; the next
        // turn's get_state refresh repairs the handle, so report
        // success with the stale handle left in place.
        match self
            .request_draining(json!({ "type": "get_state" }), Some(self.rpc_timeout))
            .await
        {
            Ok(state) => match persistence_from_state(&self.provider_id, &state) {
                Some(handle) => {
                    *self.session_id.lock().unwrap() = Some(handle.session_id.clone());
                    *self.persistence.lock().unwrap() = Some(handle.clone());
                    Ok(Some(handle))
                }
                None => Ok(None),
            },
            Err(e) => {
                eprintln!("warning: Pi fork applied but get_state refresh failed: {e}");
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversize_state_ids_read_as_no_handle() {
        // Over-cap sessionId or sessionFile drops the whole
        // handle: neither is retained, persisted, or echoed
        // as `--session <id|path>` on resume.
        let over = "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1);
        assert!(persistence_from_state(
            "pi",
            &serde_json::json!({"sessionId": over, "sessionFile": "/tmp/pi.jsonl"})
        )
        .is_none());
        assert!(persistence_from_state(
            "pi",
            &serde_json::json!({"sessionId": "s1", "sessionFile": over})
        )
        .is_none());
        let handle = persistence_from_state(
            "pi",
            &serde_json::json!({"sessionId": "s1", "sessionFile": "/tmp/pi.jsonl"}),
        )
        .unwrap();
        assert_eq!(handle.session_id, "s1");
    }

    #[test]
    fn fork_entry_batch_component_refuses_not_fallback() {
        let messages = vec![
            ("e1".to_string(), "a\nb".to_string()),
            ("e2".to_string(), "b".to_string()),
        ];
        let target = |ordinal: usize| RewindTarget {
            message_id: "m".into(),
            text: "b".into(),
            ordinal: Some(ordinal),
        };
        assert!(matches!(
            resolve_fork_entry(&messages, &target(0)),
            Err(AgentsError::RewindNotApplied)
        ));
        assert!(matches!(
            resolve_fork_entry(&messages, &target(1)),
            Err(AgentsError::RewindNotApplied)
        ));
        assert_eq!(resolve_fork_entry(&messages, &target(2)).unwrap(), "e2");
    }

    #[test]
    fn rpc_timeout_ms_option_overrides_default() {
        let mut spec = crate::cli::builtin_specs()
            .into_iter()
            .find(|s| s.base_id == "pi")
            .unwrap();
        assert_eq!(
            PiClient::from_spec(spec.clone()).rpc_timeout,
            DEFAULT_TIMEOUT
        );
        spec.rpc_timeout_ms = Some(1500);
        assert_eq!(
            PiClient::from_spec(spec.clone()).rpc_timeout,
            Duration::from_millis(1500)
        );
        spec.rpc_timeout_ms = Some(0);
        assert_eq!(PiClient::from_spec(spec).rpc_timeout, DEFAULT_TIMEOUT);
    }

    #[test]
    fn usage_accumulates_message_end_only() {
        let mut usage = None;
        for event in [
            json!({"type":"message_end","message":{"role":"assistant","usage":{"input":10,"output":3,"cacheRead":2,"cacheWrite":1,"cost":{"total":0.5}}}}),
            json!({"type":"turn_end","message":{"role":"assistant","usage":{"input":99,"output":99}}}),
            json!({"type":"message_end","message":{"role":"assistant","usage":{"input":5,"output":2,"cacheRead":0,"cacheWrite":0,"cost":{"total":0.25}}}}),
        ] {
            PiSession::accumulate_usage(&event, &mut usage);
        }
        let usage = usage.unwrap();
        assert_eq!(usage.input_tokens, Some(15));
        assert_eq!(usage.cached_input_tokens, Some(3));
        assert_eq!(usage.output_tokens, Some(5));
        assert_eq!(usage.total_cost_usd, Some(0.75));
    }

    #[test]
    fn bare_model_id_is_typed_error_not_silent_success() {
        // Bare is valid at create/resume (Pi resolves
        // `--model` itself; proven bare `xxx`) but has no
        // live set_model shape: the refusal says so and
        // points at create/resume, instead of a bare rule
        // that contradicts the launch path.
        assert!(validate_pi_model_shape("pi", Some("bare-model")).is_ok());
        assert!(validate_pi_model_shape("pi", Some("openai/gpt-x")).is_ok());
        assert!(validate_pi_model_shape("pi", None).is_ok());
        let err = pi_set_model_target("pi-ultra", Some("bare-model")).unwrap_err();
        assert!(
            err.to_string().starts_with("provider error (pi-ultra):"),
            "{err}"
        );
        assert!(
            err.to_string()
                .contains("must be 'provider/model' for Pi set_model")
                && err.to_string().contains("create/resume"),
            "{err}"
        );
        // Malformed rejects under the same shape rule at
        // create/resume and on set_model.
        for malformed in ["/model", "provider/", "/", ""] {
            let err = validate_pi_model_shape("pi", Some(malformed)).unwrap_err();
            assert!(
                err.to_string().contains("malformed") || err.to_string().contains("empty"),
                "{malformed}: {err}"
            );
            assert!(pi_set_model_target("pi", Some(malformed)).is_err());
        }
        assert_eq!(
            pi_set_model_target("pi", Some("openai/gpt-x")).unwrap(),
            Some(("openai", "gpt-x"))
        );
        assert_eq!(pi_set_model_target("pi", None).unwrap(), None);
    }

    #[tokio::test]
    async fn malformed_model_rejects_at_create_and_resume_before_spawn() {
        // Shape gate runs before the binary is even looked
        // up, so a nonexistent command still surfaces the
        // malformed model, never a spawn of `--model /x`.
        let client =
            PiClient::with_command(std::path::PathBuf::from("/nonexistent/pi-binary"), vec![]);
        for malformed in ["/x", "ultra/", ""] {
            let config = AgentSessionConfig {
                provider: "pi".into(),
                cwd: "/tmp".into(),
                model: Some(malformed.to_string()),
                ..Default::default()
            };
            let err = client
                .create_session(&config)
                .await
                .err()
                .expect("create must fail")
                .to_string();
            assert!(
                err.contains("malformed") || err.contains("empty"),
                "{malformed}: {err}"
            );
            let handle = crate::common::persistence_handle("pi".into(), "s1".into());
            let err = client
                .resume_session(&handle, &config)
                .await
                .err()
                .expect("resume must fail")
                .to_string();
            assert!(
                err.contains("malformed") || err.contains("empty"),
                "{malformed}: {err}"
            );
        }
    }

    /// A custom provider extending `pi` (`pi-ultra`) names
    /// itself in the error prefix, like the other drivers —
    /// never the base `provider error (pi)`.
    #[tokio::test]
    async fn custom_pi_id_names_itself_in_turn_error() {
        let dir = std::env::temp_dir().join(format!("agents-pi-ultra-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "mock-pi.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
  case "$line" in
    *'"type":"get_state"'*)
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"sessionId\":\"sess-1\",\"sessionFile\":\"/tmp/pi-ultra.jsonl\"}}"
      ;;
    *'"type":"prompt"'*)
      printf '%s\n' '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"endpoint exploded"}}'
      printf '%s\n' '{"type":"agent_settled","aborted":false}'
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"disposition\":\"started\"}}"
      ;;
  esac
done
"#,
        );
        let client = PiClient::with_id_and_command("pi-ultra", script, vec![]);
        let config = AgentSessionConfig {
            provider: "pi-ultra".into(),
            cwd: "/tmp".into(),
            thinking_option_id: Some("high".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(session.provider(), "pi-ultra");
        // --thinking applied at spawn: runtime reports it, a
        // live change to a different value refuses (no proven
        // live RPC shape), the same value is a no-op.
        assert_eq!(
            session
                .get_runtime_info()
                .await
                .unwrap()
                .thinking_option_id
                .as_deref(),
            Some("high")
        );
        session.set_thinking_option(Some("high")).await.unwrap();
        let err = session.set_thinking_option(Some("low")).await.unwrap_err();
        assert!(err.to_string().contains("thinkingOptionId"), "{err}");
        assert!(err.to_string().contains("pi-ultra"), "{err}");
        // Session-level refusals name the custom id too.
        // Mode refusal is the shared unknown-mode
        // InvalidConfig (Pi knows only `default`).
        let err = session.set_mode("plan").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err
                    .to_string()
                    .contains("unknown mode 'plan' for provider 'pi-ultra' (known: default)"),
            "{err:?}"
        );
        let err = session.set_model(Some("bare")).await.unwrap_err();
        assert!(
            err.to_string().starts_with("provider error (pi-ultra):"),
            "{err}"
        );
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = session.run("hi", &tx).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "provider error (pi-ultra): endpoint exploded"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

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

    #[tokio::test]
    async fn abort_during_get_state_readiness_group_kills_grandchildren() {
        // Spawn readiness (get_state) never answers;
        // aborting the owning future drops the transport,
        // whose Drop group-kills instead of orphaning
        // grandchildren behind leader-only kill_on_drop.
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let script = crate::write_mock_script(
            dir.path(),
            "mock-pi.sh",
            &format!(
                "#!/bin/sh\nsleep 30 & echo $! > {}\nwhile IFS= read -r line; do :; done\n",
                pidfile.display()
            ),
        );
        let task = tokio::spawn(async move {
            let (transport, _events) =
                PiTransport::spawn("pi", &script, &[], "/tmp", &HashMap::new())
                    .await
                    .unwrap();
            transport
                .request(json!({ "type": "get_state" }), None)
                .await
        });
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_pid_dead(grandchild, "get_state abort").await;
    }

    /// Full Pi loop against a mock `pi` (shell script speaking Pi's JSONL
    /// RPC): get_state → prompt with streamed text + tool execution →
    /// response.
    #[tokio::test]
    async fn pending_cap_duplicate_and_drop_cleanup() {
        // Regression: dropping a Pi request future leaked its
        // pending entry, a reused in-flight id overwrote the
        // first waiter, and nothing capped in-flight requests
        // against a wedged child.
        const HANG_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"type":"get_state"'*)
      id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"ok\":true}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-pi-pending-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-pi.sh", HANG_SCRIPT);
        let (transport, _events) = PiTransport::spawn("pi", &script, &[], "/tmp", &HashMap::new())
            .await
            .unwrap();
        // Drop cleanup: an aborted hang request leaves no entry.
        let hang = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.request(json!({ "type": "hang" }), None).await })
        };
        crate::wait_until(
            || transport.pending.lock().unwrap().len() == 1,
            "hang request never registered pending",
        )
        .await;
        hang.abort();
        assert!(hang.await.unwrap_err().is_cancelled());
        crate::wait_until(
            || transport.pending.lock().unwrap().is_empty(),
            "dropped request leaked its pending entry",
        )
        .await;
        // Duplicate: the next generated id is already in flight.
        let next = transport.next_id.load(Ordering::SeqCst).to_string();
        let (tx, _rx) = oneshot::channel();
        transport.pending.lock().unwrap().insert(next, (0, tx));
        let err = transport
            .request(json!({ "type": "get_state" }), Some(Duration::from_secs(5)))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{err}");
        transport.pending.lock().unwrap().clear();
        // Cap: a full pending map refuses before sending.
        {
            let mut pending = transport.pending.lock().unwrap();
            for i in 0..crate::MAX_PENDING_REQUESTS {
                let (tx, _rx) = oneshot::channel();
                pending.insert(format!("filler-{i}"), (0, tx));
            }
        }
        let err = transport
            .request(json!({ "type": "get_state" }), Some(Duration::from_secs(5)))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("already in flight"), "{err}");
        transport.pending.lock().unwrap().clear();
        // Transport still usable after every refusal.
        let result = transport
            .request(json!({ "type": "get_state" }), Some(Duration::from_secs(5)))
            .await
            .unwrap();
        assert_eq!(result, json!({ "ok": true }));
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pi_run_against_mock() {
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"type":"get_state"'*)
      id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"sessionId\":\"sess-mock\",\"sessionFile\":\"/tmp/pi-mock.jsonl\"}}"
      ;;
    *'"type":"prompt"'*)
      id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
      printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Hello "}}'
      printf '%s\n' '{"type":"tool_execution_start","toolCallId":"tc1","toolName":"read","args":{"path":"/x"}}'
      printf '%s\n' '{"type":"tool_execution_end","toolCallId":"tc1","toolName":"read","result":"contents"}'
      printf '%s\n' '{"type":"agent_end","messages":[]}'
      printf '%s\n' '{"type":"agent_settled","aborted":false}'
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"disposition\":\"started\"}}"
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
        let (tx, mut rx) = agents_core::agent_event_channel();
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
        assert_eq!(session.id().as_deref(), Some("sess-mock"));
        assert_eq!(
            session
                .describe_persistence()
                .unwrap()
                .native_handle
                .as_deref(),
            Some("/tmp/pi-mock.jsonl")
        );
        assert!(client.capabilities().supports_session_persistence);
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
        assert_eq!(session.id().as_deref(), Some("sess-9"));
        assert_eq!(
            session
                .describe_persistence()
                .unwrap()
                .native_handle
                .as_deref(),
            Some("/tmp/pi-session.jsonl")
        );
        assert!(client.capabilities().supports_session_persistence);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Mock `pi` for rewind: `get_fork_messages` serves
    /// `messages_json`, `fork` flips `get_state` to the forked
    /// session, and every frame is logged for sequence assertions.
    fn fork_mock(dir: &std::path::Path, messages_json: &str) -> (PathBuf, PathBuf) {
        let log = dir.join("frames.log");
        let script_body = r#"#!/bin/sh
forked=0
while IFS= read -r line; do
  printf '%s\n' "$line" >> '__LOG__'
  id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
  case "$line" in
    *'"type":"get_state"'*)
      if [ "$forked" = 1 ]; then
        printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"sessionId\":\"sess-fork\",\"sessionFile\":\"/tmp/pi-fork.jsonl\"}}"
      else
        printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"sessionId\":\"sess-orig\",\"sessionFile\":\"/tmp/pi-orig.jsonl\"}}"
      fi
      ;;
    *'"type":"get_fork_messages"'*)
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"messages\":__MESSAGES__}}"
      ;;
    *'"type":"fork"'*)
      forked=1
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"text\":\"x\",\"cancelled\":false}}"
      ;;
  esac
done
"#
        .replace("__LOG__", &log.display().to_string())
        .replace("__MESSAGES__", &messages_json.replace('"', "\\\""));
        let script = crate::write_mock_script(dir, "mock-pi.sh", &script_body);
        (script, log)
    }

    #[tokio::test]
    async fn pi_steer_and_fork_idle_vs_active_guards() {
        let dir = std::env::temp_dir().join(format!("agents-pi-steer-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("frames.log");
        let script_body = r#"#!/bin/sh
while IFS= read -r line; do
  printf '%s\n' "$line" >> '__LOG__'
  id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
  case "$line" in
    *'"type":"get_state"'*)
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"sessionId\":\"sess-orig\",\"sessionFile\":\"/tmp/pi-orig.jsonl\"}}"
      ;;
    *'"type":"prompt"'*)
      printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"working"}}'
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"disposition\":\"started\"}}"
      ;;
    *'"type":"steer"'*)
      printf '%s\n' '{"type":"agent_settled","aborted":false}'
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{}}"
      ;;
  esac
done
"#
        .replace("__LOG__", &log.display().to_string());
        let script = crate::write_mock_script(&dir, "mock-pi.sh", &script_body);
        let client = PiClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        // Idle steer: refused, nothing sent.
        assert!(!session.steer_active_turn("too soon", "t").await.unwrap());
        let frames = std::fs::read_to_string(&log).unwrap();
        assert!(!frames.contains(r#""type":"steer""#), "{frames}");

        let (tx, mut rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        // TurnStarted is emitted after `active` is claimed.
        loop {
            match rx.recv().await {
                Some(AgentStreamEvent::TurnStarted { .. }) => break,
                Some(_) => continue,
                None => panic!("event channel closed before TurnStarted"),
            }
        }
        assert!(session.is_turn_active());
        // Fork mid-turn: refused, no clone on the wire.
        let err = session.fork_current().await.unwrap_err();
        assert!(err.to_string().contains("turn is running"), "{err}");
        let frames = std::fs::read_to_string(&log).unwrap();
        assert!(!frames.contains(r#""type":"clone""#), "{frames}");
        // Active steer: sent once, settles the turn. A
        // steer landing in Setup (prompt ack not yet
        // processed) refuses without wire, so retry the
        // refused steer until the gate opens.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if session.steer_active_turn("more", "t").await.unwrap() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "steer gate never opened"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let result = run.await.unwrap().unwrap();
        assert_eq!(result.final_text, "working");
        assert!(!session.is_turn_active());
        let frames = std::fs::read_to_string(&log).unwrap();
        assert_eq!(frames.matches(r#""type":"steer""#).count(), 1, "{frames}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pi_turn_error_cleared_by_recovery_not_by_failure() {
        let dir = std::env::temp_dir().join(format!("agents-pi-retry-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "mock-pi.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
  case "$line" in
    *'"type":"get_state"'*)
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"sessionId\":\"sess-orig\",\"sessionFile\":\"/tmp/pi-orig.jsonl\"}}"
      ;;
    *'"type":"prompt"'*)
      printf '%s\n' '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"provider exploded"}}'
      case "$line" in
        *recover-message*)
          printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"recovered"}}'
          printf '%s\n' '{"type":"message_end","message":{"role":"assistant","stopReason":"stop"}}'
          ;;
        *recover-retry*)
          printf '%s\n' '{"type":"auto_retry_end","success":true,"attempt":1}'
          printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"retried"}}'
          ;;
        *retry-fails*)
          printf '%s\n' '{"type":"auto_retry_end","success":false,"attempt":3,"finalError":"retry exhausted"}'
          ;;
        *length-recover*)
          printf '%s\n' '{"type":"message_end","message":{"role":"assistant","stopReason":"length"}}'
          printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"continued"}}'
          printf '%s\n' '{"type":"message_end","message":{"role":"assistant","stopReason":"stop"}}'
          ;;
        *length-stop*)
          printf '%s\n' '{"type":"message_end","message":{"role":"assistant","stopReason":"length"}}'
          ;;
        *aborted-stop*)
          printf '%s\n' '{"type":"message_end","message":{"role":"assistant","stopReason":"aborted"}}'
          ;;
      esac
      printf '%s\n' '{"type":"agent_settled","aborted":false}'
      printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"disposition\":\"started\"}}"
      ;;
  esac
done
"#,
        );
        let client = PiClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        for (prompt, expected) in [
            ("recover-message", "recovered"),
            ("recover-retry", "retried"),
            // A length truncation a later successful message
            // recovers from is not a failed turn.
            ("length-recover", "continued"),
        ] {
            let (tx, mut rx) = agents_core::agent_event_channel();
            let result = session.run(prompt, &tx).await.unwrap();
            assert_eq!(result.final_text, expected, "{prompt}");
            drop(tx);
            let mut completed = false;
            while let Some(event) = rx.recv().await {
                match event {
                    AgentStreamEvent::TurnCompleted { .. } => completed = true,
                    AgentStreamEvent::TurnFailed { error, .. } => {
                        panic!("{prompt} must not fail after recovery: {error}")
                    }
                    _ => {}
                }
            }
            assert!(completed, "{prompt}");
        }
        // No recovery: the error still fails the turn, and a
        // failed retry reports its final error.
        let (tx, mut rx) = agents_core::agent_event_channel();
        let err = session.run("still-fails", &tx).await.unwrap_err();
        assert!(err.to_string().contains("provider exploded"), "{err}");
        drop(tx);
        let mut failed = false;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentStreamEvent::TurnFailed { .. }) {
                failed = true;
            }
        }
        assert!(failed);
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = session.run("retry-fails", &tx).await.unwrap_err();
        assert!(err.to_string().contains("retry exhausted"), "{err}");
        // `length` / `aborted` message stops settle failed
        // (agent_settled reports aborted:false here, and we
        // never asked to cancel), never fake success.
        for (prompt, needle) in [
            ("length-stop", "length limit"),
            ("aborted-stop", "turn aborted"),
        ] {
            let (tx, mut rx) = agents_core::agent_event_channel();
            let err = session.run(prompt, &tx).await.unwrap_err();
            assert!(err.to_string().contains(needle), "{prompt}: {err}");
            drop(tx);
            let mut failed = false;
            while let Some(event) = rx.recv().await {
                match event {
                    AgentStreamEvent::TurnFailed { error, .. } => {
                        assert!(error.contains(needle), "{prompt}: {error}");
                        failed = true;
                    }
                    AgentStreamEvent::TurnCompleted { .. } => {
                        panic!("{prompt} must not complete the turn")
                    }
                    _ => {}
                }
            }
            assert!(failed, "{prompt} must emit TurnFailed");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Mock `pi` for fork_current: `clone` flips get_state to
    /// the fork; `switch_session` behaves per `switch_mode`
    /// (`ok` flips back, `cancelled`/`error` leave the process
    /// on the clone). `clone-cancelled` refuses the clone.
    fn fork_current_mock(dir: &std::path::Path, switch_mode: &str) -> (PathBuf, PathBuf) {
        let log = dir.join("frames.log");
        let script_body = r#"#!/bin/sh
cloned=0
while IFS= read -r line; do
  printf '%s\n' "$line" >> '__LOG__'
  id=$(printf '%s' "$line" | grep -o '"id":"[^"]*"' | sed 's/"id":"//;s/"//')
  case "$line" in
    *'"type":"get_state"'*)
      if [ "$cloned" = 1 ]; then
        printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"sessionId\":\"sess-fork\",\"sessionFile\":\"/tmp/pi-fork.jsonl\"}}"
      else
        printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"sessionId\":\"sess-orig\",\"sessionFile\":\"/tmp/pi-orig.jsonl\"}}"
      fi
      ;;
    *'"type":"clone"'*)
      if [ '__MODE__' = clone-cancelled ]; then
        printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"cancelled\":true}}"
      else
        cloned=1
        printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"cancelled\":false}}"
      fi
      ;;
    *'"type":"switch_session"'*)
      case '__MODE__' in
        ok)
          cloned=0
          printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"cancelled\":false}}"
          ;;
        cancelled)
          printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":true,\"data\":{\"cancelled\":true}}"
          ;;
        *)
          printf '%s\n' "{\"type\":\"response\",\"id\":\"$id\",\"success\":false,\"error\":\"switch refused\"}"
          ;;
      esac
      ;;
  esac
done
"#
        .replace("__LOG__", &log.display().to_string())
        .replace("__MODE__", switch_mode);
        let script = crate::write_mock_script(dir, "mock-pi.sh", &script_body);
        (script, log)
    }

    #[tokio::test]
    async fn pi_fork_current_switch_back_outcomes() {
        for mode in ["ok", "cancelled", "error", "clone-cancelled"] {
            let dir =
                std::env::temp_dir().join(format!("agents-pi-fork-{mode}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let (script, log) = fork_current_mock(&dir, mode);
            let client = PiClient::with_command(script, vec![]);
            let config = AgentSessionConfig {
                provider: "pi".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            };
            let session = client.create_session(&config).await.unwrap();
            let outcome = session.fork_current().await;
            // Parent identity/handle never moves to the fork.
            assert_eq!(session.id().as_deref(), Some("sess-orig"), "{mode}");
            assert_eq!(
                session.describe_persistence().unwrap().session_id,
                "sess-orig",
                "{mode}"
            );
            match mode {
                "ok" => {
                    let fork = outcome.unwrap();
                    assert_eq!(fork.session_id, "sess-fork");
                    assert_eq!(fork.native_handle.as_deref(), Some("/tmp/pi-fork.jsonl"));
                    assert!(!session.is_dead());
                    let frames = std::fs::read_to_string(&log).unwrap();
                    assert!(
                        frames.contains(
                            r#""type":"switch_session","sessionPath":"/tmp/pi-orig.jsonl""#
                        ),
                        "{frames}"
                    );
                }
                "clone-cancelled" => {
                    assert!(
                        matches!(outcome.unwrap_err(), AgentsError::RewindNotApplied),
                        "{mode}"
                    );
                    assert!(!session.is_dead(), "cancelled clone leaves session usable");
                }
                _ => {
                    let err = outcome.unwrap_err();
                    assert!(err.to_string().contains("sess-fork"), "{mode}: {err}");
                    assert!(err.to_string().contains("marked dead"), "{mode}: {err}");
                    assert!(session.is_dead(), "{mode}: switch-back failure marks dead");
                }
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[tokio::test]
    async fn pi_rewind_forks_and_refreshes_handle() {
        let dir = std::env::temp_dir().join(format!("agents-pi-rewind-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (script, log) = fork_mock(
            &dir,
            r#"[{"entryId":"e1","text":"first prompt"},{"entryId":"e2","text":"second prompt"}]"#,
        );
        let client = PiClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(session.id().as_deref(), Some("sess-orig"));
        let handle = session
            .rewind_conversation(&RewindTarget {
                message_id: "user-2".into(),
                text: "second prompt".into(),
                ordinal: Some(1),
            })
            .await
            .unwrap()
            .expect("fork returns the new handle");
        assert_eq!(handle.session_id, "sess-fork");
        assert_eq!(handle.native_handle.as_deref(), Some("/tmp/pi-fork.jsonl"));
        assert_eq!(session.id().as_deref(), Some("sess-fork"));
        assert_eq!(
            session.describe_persistence().unwrap().session_id,
            "sess-fork"
        );
        // Sequence: spawn get_state, get_fork_messages, fork
        // {entryId:e2}, get_state refresh.
        let frames = std::fs::read_to_string(&log).unwrap();
        let types: Vec<&str> = frames
            .lines()
            .map(|line| {
                if line.contains(r#""type":"get_fork_messages""#) {
                    "get_fork_messages"
                } else if line.contains(r#""type":"fork""#) {
                    assert!(line.contains(r#""entryId":"e2""#), "{line}");
                    "fork"
                } else if line.contains(r#""type":"get_state""#) {
                    "get_state"
                } else {
                    "other"
                }
            })
            .collect();
        assert_eq!(
            types,
            vec!["get_state", "get_fork_messages", "fork", "get_state"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pi_rewind_refuses_ambiguous_duplicate_text() {
        let dir = std::env::temp_dir().join(format!("agents-pi-rewind-dup-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (script, log) = fork_mock(
            &dir,
            r#"[{"entryId":"e1","text":"same"},{"entryId":"e2","text":"same"}]"#,
        );
        let client = PiClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        // No ordinal: duplicate exact text is refused, no fork sent.
        let err = session
            .rewind_conversation(&RewindTarget {
                message_id: "user-x".into(),
                text: "same".into(),
                ordinal: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, AgentsError::RewindAmbiguous { matches: 2 }),
            "{err}"
        );
        // Unknown text is a typed not-found, still no fork.
        let err = session
            .rewind_conversation(&RewindTarget {
                message_id: "user-y".into(),
                text: "never sent".into(),
                ordinal: Some(0),
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, AgentsError::RewindMessageNotFound { .. }),
            "{err}"
        );
        let frames = std::fs::read_to_string(&log).unwrap();
        assert!(!frames.contains(r#""type":"fork""#), "{frames}");
        // The ordinal disambiguates the duplicate.
        session
            .rewind_conversation(&RewindTarget {
                message_id: "user-2".into(),
                text: "same".into(),
                ordinal: Some(1),
            })
            .await
            .unwrap();
        let frames = std::fs::read_to_string(&log).unwrap();
        assert!(frames.contains(r#""entryId":"e2""#), "{frames}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn custom_first_model_is_launch_default() {
        // models[0] flagged default by the registry must reach
        // the launch argv when the session config has no model.
        let dir = std::env::temp_dir().join(format!("agents-pi-default-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let argv_file = dir.join("argv.txt");
        let script_text = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nwhile IFS= read -r line; do\n  case \"$line\" in\n    *'\"type\":\"get_state\"'*)\n      id=$(printf '%s' \"$line\" | grep -o '\"id\":\"[^\"]*\"' | sed 's/\"id\":\"//;s/\"//')\n      printf '%s\\n' \"{{\\\"type\\\":\\\"response\\\",\\\"id\\\":\\\"$id\\\",\\\"success\\\":true,\\\"data\\\":{{\\\"sessionId\\\":\\\"s1\\\"}}}}\"\n      ;;\n    *)\n      id=$(printf '%s' \"$line\" | grep -o '\"id\":\"[^\"]*\"' | sed 's/\"id\":\"//;s/\"//')\n      printf '%s\\n' \"{{\\\"type\\\":\\\"response\\\",\\\"id\\\":\\\"$id\\\",\\\"success\\\":true,\\\"data\\\":{{}}}}\"\n      ;;\n  esac\ndone\n",
            argv_file.display()
        );
        let script = crate::write_mock_script(&dir, "mock-pi.sh", &script_text);
        let mut client = PiClient::with_command(script, vec![]);
        client.models = vec![AgentModelDefinition {
            provider: "pi-ultra".into(),
            id: "xxx".into(),
            aliases: None,
            is_selectable: Some(true),
            label: "xxx".into(),
            description: None,
            is_default: Some(true),
            context_window_max_tokens: None,
            thinking_options: None,
            default_thinking_option_id: None,
            legacy: None,
        }];
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let argv = std::fs::read_to_string(&argv_file).unwrap();
        assert!(argv.contains("--model\nxxx"), "argv: {argv}");
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        // Re-selecting the bare model already running, and
        // clearing while already on the bare default, are
        // no-ops: no live RPC shape is needed to stay put.
        session.set_model(Some("xxx")).await.unwrap();
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        // The bare catalog default has no live set_model
        // shape (provider/model only): clearing an applied
        // model refuses and keeps the current stamp.
        session.set_model(Some("ultra/yyy")).await.unwrap();
        // Switching live to a different bare id refuses too.
        let err = session.set_model(Some("zzz")).await.unwrap_err();
        assert!(err.to_string().contains("create/resume"), "{err}");
        let err = session.set_model(None).await.unwrap_err();
        assert!(
            err.to_string().contains("must be 'provider/model'"),
            "{err}"
        );
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/yyy")
        );
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn clear_returns_to_configured_default_live() {
        // Configured default in provider/model shape: a
        // live clear applies it through the set_model RPC,
        // landing on the same effective model create with
        // no model launches with.
        let dir = std::env::temp_dir().join(format!("agents-pi-clear-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log_file = dir.join("lines.log");
        let script_text = format!(
            "#!/bin/sh\nwhile IFS= read -r line; do\n  printf '%s\\n' \"$line\" >> '{}'\n  id=$(printf '%s' \"$line\" | grep -o '\"id\":\"[^\"]*\"' | sed 's/\"id\":\"//;s/\"//')\n  case \"$line\" in\n    *'\"type\":\"get_state\"'*) printf '%s\\n' \"{{\\\"type\\\":\\\"response\\\",\\\"id\\\":\\\"$id\\\",\\\"success\\\":true,\\\"data\\\":{{\\\"sessionId\\\":\\\"s1\\\"}}}}\" ;;\n    *) printf '%s\\n' \"{{\\\"type\\\":\\\"response\\\",\\\"id\\\":\\\"$id\\\",\\\"success\\\":true,\\\"data\\\":{{}}}}\" ;;\n  esac\ndone\n",
            log_file.display()
        );
        let script = crate::write_mock_script(&dir, "mock-pi.sh", &script_text);
        let mut client = PiClient::with_command(script, vec![]);
        let mut default = crate::common::model("pi", "ultra/xxx", "xxx");
        default.is_default = Some(true);
        client.models = vec![default];
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/xxx")
        );
        session.set_model(Some("ultra/yyy")).await.unwrap();
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/xxx")
        );
        let lines = std::fs::read_to_string(&log_file).unwrap();
        assert!(
            lines.contains(r#""type":"set_model","provider":"ultra","modelId":"xxx""#),
            "lines: {lines}"
        );
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn synthetic_catalog_model_not_sent_on_create_or_set_model() {
        // Choosing the catalog's synthetic `pi-default` means
        // Pi's own default: no --model argv, no set_model RPC,
        // no local model override. The mock logs every line
        // and answers set_model so a regression fails fast on
        // the log instead of hanging.
        let dir = std::env::temp_dir().join(format!("agents-pi-synth-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let argv_file = dir.join("argv.txt");
        let log_file = dir.join("lines.log");
        let script_text = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nwhile IFS= read -r line; do\n  printf '%s\\n' \"$line\" >> '{}'\n  id=$(printf '%s' \"$line\" | grep -o '\"id\":\"[^\"]*\"' | sed 's/\"id\":\"//;s/\"//')\n  case \"$line\" in\n    *'\"type\":\"get_state\"'*) printf '%s\\n' \"{{\\\"type\\\":\\\"response\\\",\\\"id\\\":\\\"$id\\\",\\\"success\\\":true,\\\"data\\\":{{\\\"sessionId\\\":\\\"s1\\\"}}}}\" ;;\n    *) printf '%s\\n' \"{{\\\"type\\\":\\\"response\\\",\\\"id\\\":\\\"$id\\\",\\\"success\\\":true,\\\"data\\\":{{}}}}\" ;;\n  esac\ndone\n",
            argv_file.display(),
            log_file.display()
        );
        let script = crate::write_mock_script(&dir, "mock-pi.sh", &script_text);
        let client = PiClient::with_command(script, vec![]);
        let catalog = client.fetch_catalog().await.unwrap();
        assert_eq!(catalog.models[0].id, "pi-default");
        assert_eq!(catalog.incomplete, Some(true));
        let config = AgentSessionConfig {
            provider: "pi".into(),
            cwd: "/tmp".into(),
            model: Some(catalog.models[0].id.clone()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let argv = std::fs::read_to_string(&argv_file).unwrap();
        assert!(!argv.contains("--model"), "argv: {argv}");
        assert_eq!(session.get_runtime_info().await.unwrap().model, None);
        session.set_model(Some("pi-default")).await.unwrap();
        assert_eq!(session.get_runtime_info().await.unwrap().model, None);
        let lines = std::fs::read_to_string(&log_file).unwrap();
        assert!(!lines.contains("set_model"), "lines: {lines}");
        assert!(!lines.contains("pi-default"), "lines: {lines}");
        // After an explicit model, a clear (None or the
        // synthetic id) refuses: Pi has no clear shape and
        // its own default is unknown, so stamping None
        // would leave the process on ultra/yyy under a
        // cleared stamp.
        session.set_model(Some("ultra/yyy")).await.unwrap();
        for clear in [None, Some("pi-default")] {
            let err = session.set_model(clear).await.unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_))
                    && err.to_string().contains("model cannot be cleared")
                    && err.to_string().contains("'ultra/yyy'"),
                "{clear:?}: {err:?}"
            );
            assert_eq!(
                session.get_runtime_info().await.unwrap().model.as_deref(),
                Some("ultra/yyy")
            );
        }
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Parse-budget mock: `hang` never answers, `dense-event`
    /// emits a number-dense event (8000 nodes, ~16 KiB raw,
    /// over 512 KiB charged), `pad-event`/`pad-result` emit one
    /// string of `size` bytes (charged ~2x raw).
    const PARSE_SCRIPT: &str = r#"#!/usr/bin/env python3
import sys, json
for line in sys.stdin:
    msg = json.loads(line)
    kind = msg.get('type')
    if kind == 'hang':
        continue
    if kind == 'dense-event':
        print(json.dumps({'type':'dense','data':[0]*8000}), flush=True)
        continue
    if kind == 'pad-event':
        print(json.dumps({'type':'pad','pad':'x'*msg.get('size',0)}), flush=True)
    if 'id' in msg:
        if kind == 'pad-result':
            data = {'pad':'x'*msg.get('size',0)}
        else:
            data = {'ok':True}
        print(json.dumps({'type':'response','id':msg['id'],'success':True,'data':data}), flush=True)
"#;

    /// Small enough that the dense line is refused and a
    /// 64 KiB string-heavy line still fits.
    const SMALL_PARSE_BUDGET: usize = 256 * 1024;

    async fn spawn_parse_mock(
        name: &str,
        budget: Arc<ParseBudget>,
    ) -> (
        std::path::PathBuf,
        Arc<PiTransport>,
        crate::transport_channel::ByteBoundedReceiver<PiEvent>,
    ) {
        let dir = std::env::temp_dir().join(format!("agents-pi-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "parse.py", PARSE_SCRIPT);
        let (transport, events) = PiTransport::spawn_with_parse_budget(
            "pi",
            &script,
            &[],
            "/tmp",
            &HashMap::new(),
            budget,
        )
        .await
        .unwrap();
        (dir, transport, events)
    }

    async fn wait_child_dead(transport: &PiTransport) {
        for _ in 0..50 {
            if transport
                ._child
                .lock()
                .unwrap()
                .as_mut()
                .is_some_and(|c| matches!(c.try_wait(), Ok(Some(_))))
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        panic!("child was not killed");
    }

    #[tokio::test]
    async fn dense_line_refused_child_killed_pending_fails() {
        // A number-dense line whose parse expansion does not
        // fit the budget is refused before parsing: the child
        // group is killed like an oversize line and the
        // pending request fails via the reader drain instead
        // of hanging on a dropped line.
        let budget = ParseBudget::new(SMALL_PARSE_BUDGET);
        let (dir, transport, mut events) = spawn_parse_mock("parse-dense", budget.clone()).await;
        let hang = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.request(json!({ "type": "hang" }), None).await })
        };
        for _ in 0..200 {
            if transport.pending.lock().unwrap().len() == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(transport.pending.lock().unwrap().len(), 1);
        transport
            .send(json!({ "type": "dense-event" }))
            .await
            .unwrap();
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), hang)
            .await
            .expect("pending request must fail, not hang")
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("process ended"), "{err}");
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
            .await
            .expect("events channel must close on refusal");
        assert!(closed.is_none());
        assert!(transport.is_closed());
        wait_child_dead(&transport).await;
        assert_eq!(budget.used_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn string_heavy_response_passes_small_budget() {
        // One large string charges ~2x raw, not per byte of
        // content as nodes: a 64 KiB pad fits the budget the
        // 16 KiB dense line blew, and the response guard
        // releases when the waiter takes the value.
        let budget = ParseBudget::new(SMALL_PARSE_BUDGET);
        let (dir, transport, _events) = spawn_parse_mock("parse-string", budget.clone()).await;
        let result = transport
            .request(
                json!({ "type": "pad-result", "size": 64 * 1024 }),
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert_eq!(
            result.get("pad").and_then(|p| p.as_str()).map(str::len),
            Some(64 * 1024)
        );
        assert_eq!(budget.used_bytes(), 0);
        let result = transport
            .request(json!({ "type": "get_state" }), Some(Duration::from_secs(5)))
            .await
            .unwrap();
        assert_eq!(result, json!({ "ok": true }));
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn queued_event_holds_guard_until_dropped() {
        // The guard travels with the queued event: the charge
        // is held while it sits in the events channel (on top
        // of the channel's raw-byte charge) and after receipt,
        // and releases only when the event drops.
        let budget = ParseBudget::new(SMALL_PARSE_BUDGET);
        let (dir, transport, mut events) = spawn_parse_mock("parse-queue", budget.clone()).await;
        let result = transport
            .request(
                json!({ "type": "pad-event", "size": 32 * 1024 }),
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert_eq!(result, json!({ "ok": true }));
        assert_eq!(events.len(), 1);
        assert!(events.queued_bytes() > 32 * 1024, "raw charge kept");
        assert!(
            budget.used_bytes() > 32 * 1024,
            "queued guard held: {}",
            budget.used_bytes()
        );
        let event = events.recv().await.unwrap();
        assert_eq!(event.get("type").and_then(|t| t.as_str()), Some("pad"));
        assert_eq!(
            event.get("pad").and_then(|p| p.as_str()).map(str::len),
            Some(32 * 1024)
        );
        assert!(event.1.charged_bytes() > 32 * 1024);
        assert_eq!(budget.used_bytes(), event.1.charged_bytes());
        drop(event);
        assert_eq!(budget.used_bytes(), 0);
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn abort_mid_write_poisons_kills_and_fails_pending() {
        // See jsonrpc.rs: a send dropped mid-frame poisons
        // stdin, kills the child group, and fails pending
        // instead of corrupting the next frame.
        let dir = std::env::temp_dir().join(format!("agents-pi-abort-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "sleep.sh", "#!/bin/sh\nsleep 30\n");
        let (transport, _events) = PiTransport::spawn("pi", &script, &[], "/tmp", &HashMap::new())
            .await
            .unwrap();
        let hang = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.request(json!({ "type": "hang" }), None).await })
        };
        crate::wait_until(
            || transport.pending.lock().unwrap().len() == 1,
            "hang request never registered pending",
        )
        .await;
        let writes = transport.writes_started.load(Ordering::SeqCst);
        let big = "y".repeat(1024 * 1024);
        let writer = {
            let transport = transport.clone();
            tokio::spawn(async move {
                transport
                    .send(json!({ "type": "prompt", "message": big }))
                    .await
            })
        };
        crate::wait_until(
            || transport.writes_started.load(Ordering::SeqCst) > writes,
            "big write never started",
        )
        .await;
        writer.abort();
        assert!(writer.await.unwrap_err().is_cancelled());
        assert!(transport.write_poisoned.load(Ordering::SeqCst));
        assert!(transport.is_closed());
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), hang)
            .await
            .expect("pending must fail on poison, not hang")
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("process ended"), "{err}");
        wait_child_dead(&transport).await;
        let err = transport
            .send(json!({ "type": "abort" }))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("poisoned"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn graceful_shutdown_group_kills_grandchildren() {
        // Leader exits cleanly on stdin EOF while a tool
        // grandchild stays in its process group: shutdown
        // must group-kill after the reap, not orphan it.
        let dir = std::env::temp_dir().join(format!("agents-pi-shutdown-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let pidfile = dir.join("grandchild.pid");
        let script = crate::write_mock_script(
            &dir,
            "graceful.sh",
            &format!(
                "#!/bin/sh\nsleep 30 & echo $! > {}\ncat >/dev/null\n",
                pidfile.display()
            ),
        );
        let (transport, _events) = PiTransport::spawn("pi", &script, &[], "/tmp", &HashMap::new())
            .await
            .unwrap();
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        transport.shutdown().await;
        assert_pid_dead(grandchild, "graceful shutdown").await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn process_ended_error_carries_redacted_stderr_tail() {
        // Pi startup death: pending and later requests carry
        // the redacted stderr tail, not a blind process-ended.
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(
            dir.path(),
            "die.sh",
            "#!/bin/sh\nread -r line\necho 'pi auth exploded api_key=sk-fakefakefake1234' >&2\nexit 3\n",
        );
        let (transport, _events) = PiTransport::spawn("pi", &script, &[], "/tmp", &HashMap::new())
            .await
            .unwrap();
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            transport.request(json!({ "type": "get_state" }), None),
        )
        .await
        .expect("startup death must fail pending, not hang")
        .unwrap_err();
        let message = err.to_string();
        assert!(message.contains("Pi process ended"), "{message}");
        assert!(message.contains("; stderr: pi auth exploded"), "{message}");
        assert!(!message.contains("sk-fakefakefake1234"), "{message}");
        let err = transport
            .request(json!({ "type": "get_state" }), None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("; stderr: pi auth exploded"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn malformed_flood_fails_pending_at_threshold() {
        // Below-threshold banner lines are tolerated and the
        // request still resolves; a consecutive flood past
        // the threshold kills the child and fails pending
        // with the malformed reason instead of hanging.
        let dir = std::env::temp_dir().join(format!("agents-pi-malformed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let banner = crate::write_mock_script(
            &dir,
            "banner.py",
            "#!/usr/bin/env python3\nimport sys, json\nfor i in range(50): print('banner', flush=True)\nfor line in sys.stdin:\n    msg=json.loads(line)\n    print(json.dumps({'type':'response','id':msg['id'],'success':True,'data':{'ok':True}}), flush=True)\n",
        );
        let (transport, _events) = PiTransport::spawn("pi", &banner, &[], "/tmp", &HashMap::new())
            .await
            .unwrap();
        let result = transport
            .request(json!({ "type": "get_state" }), Some(Duration::from_secs(5)))
            .await
            .unwrap();
        assert_eq!(result, json!({ "ok": true }));
        transport.kill_child();

        let flood = crate::write_mock_script(
            &dir,
            "flood.py",
            "#!/usr/bin/env python3\nimport sys, time\nfor line in sys.stdin:\n    for i in range(500): print('garbage', flush=True)\n    time.sleep(30)\n",
        );
        let (transport, _events) = PiTransport::spawn("pi", &flood, &[], "/tmp", &HashMap::new())
            .await
            .unwrap();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            transport.request(json!({ "type": "get_state" }), None),
        )
        .await
        .expect("malformed flood must fail pending, not hang")
        .unwrap_err();
        assert!(err.to_string().contains("malformed"), "{err}");
        assert!(transport.is_closed());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn is_dead_includes_closed() {
        // Closed alone (transport reader has not observed the
        // shutdown yet) must read dead: run refuses a closed
        // session, so reuse would hand back a brick.
        let (transport, events) = PiTransport::spawn(
            "pi",
            std::path::Path::new("/bin/cat"),
            &[],
            "/tmp",
            &HashMap::new(),
        )
        .await
        .unwrap();
        let session = PiSession {
            provider_id: "pi".into(),
            transport,
            events: Arc::new(Mutex::new(Some(events))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: AtomicBool::new(false),
            active: AtomicBool::new(false),
            dead: Arc::new(AtomicBool::new(false)),
            steer_gate: crate::common::SteerGate::new(),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(None),
            default_model: None,
            thinking_option_id: None,
            synthetic_model: false,
            modes: crate::cli::builtin_modes("pi"),
            session_id: Mutex::new(Some("ses_1".into())),
            persistence: Mutex::new(None),
            rpc_timeout: Duration::from_secs(30),
            abort_grace: Duration::from_secs(5),
        };
        assert!(!session.is_dead());
        session.closed.store(true, Ordering::SeqCst);
        assert!(session.is_dead(), "closed session must read dead");
        assert!(!session.dead.load(Ordering::SeqCst));
        assert!(!session.transport.is_closed());
        session.transport.kill_child();
    }

    #[tokio::test]
    async fn abort_run_marks_session_dead() {
        // Aborting the turn future dropped the events
        // receiver: slot empty forever behind a live child.
        // The receiver guard marks the session dead instead.
        let (transport, events) = PiTransport::spawn(
            "pi",
            std::path::Path::new("/bin/cat"),
            &[],
            "/tmp",
            &HashMap::new(),
        )
        .await
        .unwrap();
        let session = Arc::new(PiSession {
            provider_id: "pi".into(),
            transport,
            events: Arc::new(Mutex::new(Some(events))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: AtomicBool::new(false),
            active: AtomicBool::new(false),
            dead: Arc::new(AtomicBool::new(false)),
            steer_gate: crate::common::SteerGate::new(),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(None),
            default_model: None,
            thinking_option_id: None,
            synthetic_model: false,
            modes: crate::cli::builtin_modes("pi"),
            session_id: Mutex::new(Some("ses_1".into())),
            persistence: Mutex::new(None),
            rpc_timeout: Duration::from_secs(30),
            abort_grace: Duration::from_secs(5),
        });
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let task = tokio::spawn(async move { run_session.run("hi", &tx).await });
        crate::wait_until(|| session.is_turn_active(), "turn never became active").await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(session.is_dead(), "aborted session not marked dead");
        assert!(!session.is_turn_active());
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = session.run("again", &tx).await.unwrap_err();
        assert!(err.to_string().contains("dead"), "{err}");
    }
}
