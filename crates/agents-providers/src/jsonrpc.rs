//! Shared newline-delimited JSON-RPC 2.0 transport over a child process's
//! stdio.
//!
//! One framing, three protocols: ACP (`acp.rs`, numeric ids), the Codex
//! AppServer (`codex.rs`, numeric ids) and the Muse Session Protocol
//! (`msp.rs`, string ids). A request carries an `id` and awaits its
//! `result`/`error`; a server request or notification (a `method` with or
//! without `id`) is forwarded to the session's incoming channel. When the
//! child exits, every pending request fails so no caller hangs.
//!
//! Every stdout line charges its estimated JSON parse expansion
//! to the shared parse budget before parsing (the 100 MiB line
//! cap alone let a number-dense line expand many times past
//! its raw size, per provider child). Refusal kills the child
//! group and breaks the reader like an oversize line, so
//! pending requests fail via the drain instead of hanging on a
//! dropped response. The guard travels with the parsed item —
//! queued incoming message or response oneshot — and releases
//! when the consumer drops it; the incoming channel's raw-byte
//! budget is charged on top, unchanged.
//!
//! Stdin writes arm a shared `WriteGuard` (see `process.rs`)
//! once the stdin lock is held: dropping a send mid-frame
//! poisons the stream, drains pending, and kills the child
//! group instead of letting the next frame append to the
//! partial one. Dropping while waiting for the lock writes
//! nothing and poisons nothing.

use agents_core::parse_budget::{ParseBudget, ParseGuard};
use agents_core::{AgentsError, Result};
use serde_json::{json, Value};
use std::collections::HashMap;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::io::BufReader;
use tokio::process::{Child, ChildStdin};
use tokio::sync::{oneshot, Semaphore};

/// One incoming server-side message that is not a response to our request.
/// `guard` is the line's parse-expansion charge: it stays held
/// while the message queues and while the consumer handles
/// `params`, and releases when the message drops.
#[derive(Debug)]
pub enum JsonRpcIncoming {
    Notification {
        method: String,
        params: Value,
        guard: ParseGuard,
    },
    Request {
        id: Value,
        method: String,
        params: Value,
        guard: ParseGuard,
    },
}

/// Newline-delimited JSON-RPC transport over a child process's stdio.
/// Pending waiters keyed by request id. The token identifies
/// one insertion: a guard dropping after its response already
/// removed the entry (and a new request reused the id) must not
/// remove the successor's waiter. The response carries its
/// parse guard with the `result`/`error` value, so the charge
/// is held while the response sits in the oneshot for a slow
/// waiter; `None` is only the reader's synthesized
/// process-ended error, which parsed nothing.
type JsonRpcPending = Mutex<
    HashMap<
        Value,
        (
            u64,
            oneshot::Sender<(std::result::Result<Value, Value>, Option<ParseGuard>)>,
        ),
    >,
>;

/// RAII: dropping/aborting a request future (caller timeout
/// wrapper, task abort) must not leak its pending entry — it
/// would count against the pending cap forever and a late
/// response would resolve a dead waiter. Removal is synchronous
/// (`pending` is a std mutex), so drop outside a runtime or
/// during runtime shutdown cannot panic; a poisoned lock still
/// removes (the entry is ours either way).
struct PendingRequestGuard {
    pending: Arc<JsonRpcPending>,
    id: Value,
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

pub struct JsonRpcTransport {
    label: String,
    stdin: tokio::sync::Mutex<ChildStdin>,
    next_id: AtomicU64,
    next_pending_token: AtomicU64,
    pending: Arc<JsonRpcPending>,
    closed: Arc<AtomicBool>,
    /// A write dropped mid-frame (or failed) poisoned stdin:
    /// later sends refuse instead of appending to the partial
    /// frame, and the child group is already killed.
    write_poisoned: Arc<AtomicBool>,
    /// Test-only synchronization: sends waiting on the stdin
    /// lock / writes started under it, so abort tests poll a
    /// condition instead of sleeping a fixed window.
    #[cfg(test)]
    stdin_waiters: AtomicUsize,
    #[cfg(test)]
    writes_started: AtomicUsize,
    detached: Arc<Semaphore>,
    /// Bounded stderr tail of the child (see
    /// `process::stderr_suffix`): process-ended errors append
    /// it instead of reporting a blind death.
    stderr_tail: crate::process::StderrTail,
    // Sole strong owner (reader holds a Weak): dropping the
    // transport kills the child instead of an Arc cycle leaking
    // it and keeping the incoming channel open (audit loop 8).
    _child: Arc<Mutex<Option<Child>>>,
}

impl JsonRpcTransport {
    /// Spawn the child process and start the reader task.
    pub async fn spawn(
        binary: &std::path::Path,
        args: &[String],
        cwd: &str,
        label: &str,
    ) -> Result<(
        Arc<Self>,
        crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    )> {
        Self::spawn_with_env(binary, args, cwd, label, &std::collections::HashMap::new()).await
    }

    pub async fn spawn_with_env(
        binary: &std::path::Path,
        args: &[String],
        cwd: &str,
        label: &str,
        extra_env: &std::collections::HashMap<String, String>,
    ) -> Result<(
        Arc<Self>,
        crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    )> {
        Self::spawn_with_env_and_parse_budget(
            binary,
            args,
            cwd,
            label,
            extra_env,
            agents_core::parse_budget::shared_parse_budget(),
        )
        .await
    }

    /// `spawn_with_env` against an explicit parse budget
    /// (production passes the shared account; tests inject a
    /// small one so refusal is reachable without a 512 MiB
    /// line, and share one account across transports to prove
    /// the charge is not per-child).
    pub(crate) async fn spawn_with_env_and_parse_budget(
        binary: &std::path::Path,
        args: &[String],
        cwd: &str,
        label: &str,
        extra_env: &std::collections::HashMap<String, String>,
        parse_budget: Arc<ParseBudget>,
    ) -> Result<(
        Arc<Self>,
        crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    )> {
        let crate::process::PipedChild {
            child,
            stdin,
            stdout,
            stderr_tail,
            mut stderr_task,
        } = crate::process::spawn_piped(binary, args, cwd, extra_env, "child process").await?;
        let (incoming_tx, incoming_rx) = crate::transport_channel::transport_incoming_channel();
        let transport = Arc::new(JsonRpcTransport {
            label: label.to_string(),
            stdin: tokio::sync::Mutex::new(stdin),
            next_id: AtomicU64::new(1),
            next_pending_token: AtomicU64::new(1),
            pending: Arc::new(Mutex::new(HashMap::new())),
            closed: Arc::new(AtomicBool::new(false)),
            write_poisoned: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            stdin_waiters: AtomicUsize::new(0),
            #[cfg(test)]
            writes_started: AtomicUsize::new(0),
            detached: Arc::new(Semaphore::new(crate::MAX_DETACHED_SENDS)),
            stderr_tail,
            _child: Arc::new(Mutex::new(Some(child))),
        });
        let pending = transport.pending.clone();
        let reader_stderr_tail = transport.stderr_tail.clone();
        let closed = transport.closed.clone();
        let child_weak: Weak<Mutex<Option<Child>>> = Arc::downgrade(&transport._child);
        let label = transport.label.clone();
        // Set by the reader when the malformed-line threshold
        // trips, so pending waiters fail with that reason
        // instead of a generic process-ended.
        let malformed_exceeded = Arc::new(AtomicBool::new(false));
        let reader_malformed = malformed_exceeded.clone();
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
                        if !handle_jsonrpc_line(
                            &pending,
                            &incoming_tx,
                            &line,
                            parse_guard,
                            &mut malformed,
                            &label,
                        )
                        .await
                        {
                            if malformed.exceeded() {
                                reader_malformed.store(true, Ordering::SeqCst);
                            }
                            // Incoming receiver dropped: the
                            // session is gone, kill the child
                            // instead of reading its stdout into
                            // a dead channel forever.
                            kill_weak_child(&child_weak);
                            break;
                        }
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        kill_weak_child(&child_weak);
                        break;
                    }
                    Ok(_) => {
                        // EOF: stdout closed but the child (or a
                        // grandchild holding the group) may still
                        // be alive; kill the group so death does
                        // not leak a live process behind a dead
                        // transport.
                        kill_weak_child(&child_weak);
                        break;
                    }
                    Err(_) => {
                        kill_weak_child(&child_weak);
                        break;
                    }
                }
            }
            // Settle stderr before failing pending: the
            // child's final stderr line (the real startup /
            // auth error) may still be in its pipe when
            // stdout EOF lands.
            crate::process::settle_stderr_tail(&mut stderr_task).await;
            closed.store(true, Ordering::SeqCst);
            let suffix = crate::process::stderr_suffix(&reader_stderr_tail);
            let ended = if malformed_exceeded.load(Ordering::SeqCst) {
                format!(
                    "{label} process ended: {} consecutive malformed stdout lines{suffix}",
                    crate::common::MAX_CONSECUTIVE_MALFORMED_LINES
                )
            } else {
                format!("{label} process ended{suffix}")
            };
            let mut pending = pending.lock().unwrap();
            for (_, (_, tx)) in pending.drain() {
                let _ = tx.send((Err(Value::String(ended.clone())), None));
            }
        });
        Ok((transport, incoming_rx))
    }

    /// Kill the child process group (session close). Pending
    /// requests fail via the reader task's EOF path.
    /// Reader exited (EOF / too-long / IO error): no request
    /// will ever be answered on this transport again.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Redacted bounded stderr suffix for session-level
    /// process-ended errors (mid-turn channel close), which
    /// are constructed outside this transport.
    pub fn stderr_suffix(&self) -> String {
        crate::process::stderr_suffix(&self.stderr_tail)
    }

    pub fn kill_child(&self) {
        crate::process::kill_child_slot(&self._child);
    }
}

impl Drop for JsonRpcTransport {
    fn drop(&mut self) {
        // Last owner gone without an explicit close — e.g.
        // the spawn-readiness future (Codex/ACP `initialize`,
        // `thread/resume`, `session/new`) was aborted before
        // a session took ownership. `kill_on_drop` on the
        // child slot alone kills only the leader and orphans
        // grandchildren; group-kill like close does. The
        // reader holds only a Weak, so this runs while the
        // slot (and its unreaped pid) is still ours.
        crate::process::kill_child_slot(&self._child);
    }
}

fn kill_weak_child(child: &Weak<Mutex<Option<Child>>>) {
    if let Some(child) = child.upgrade() {
        crate::process::kill_child_slot(&child);
    }
}

/// Handle one line, already charged to the parse budget
/// (`guard`). Responses resolve their oneshot waiter directly
/// and never queue; notifications/requests await space in the
/// bounded incoming channel (backpressure to the child's
/// stdout when no turn is draining). The guard travels with
/// whichever item carries the parsed tree. `result`/`error`/
/// `params`/`id` move out of the parsed object by value: a
/// maximum-size line otherwise retained the raw text, the
/// parsed tree, and a clone of the payload at once. Returns
/// false when the incoming receiver is gone or the malformed
/// threshold tripped. Malformed lines (unparseable, not a
/// JSON object, or an object that is neither a response nor
/// a method frame) are counted in `malformed`: tolerated
/// below the consecutive threshold (banner noise), fatal at
/// it, instead of being discarded uncounted forever while
/// pending requests hang.
async fn handle_jsonrpc_line(
    pending: &JsonRpcPending,
    incoming_tx: &crate::transport_channel::ByteBoundedSender<JsonRpcIncoming>,
    line: &str,
    guard: ParseGuard,
    malformed: &mut crate::common::MalformedLineTracker,
    label: &str,
) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return !malformed.record_malformed(label);
    };
    // Response to one of our requests: has `id` and (`result`|`error`).
    if let Some(id) = value.get("id") {
        if value.get("result").is_some() || value.get("error").is_some() {
            malformed.record_valid();
            let tx = pending.lock().unwrap().remove(id).map(|(_, tx)| tx);
            if let Some(tx) = tx {
                let mut obj = match value {
                    Value::Object(obj) => obj,
                    // `get("id")` matched, so this is an object.
                    _ => return true,
                };
                let out = match obj.remove("result") {
                    Some(result) => Ok(result),
                    // Keep the whole error object: callers like MSP
                    // classify retries from `error.data.kind`.
                    None => Err(obj.remove("error").unwrap_or(Value::Null)),
                };
                let _ = tx.send((out, Some(guard)));
                return true;
            }
        }
    }
    // Server request (has id + method) or notification (method only).
    let Value::Object(mut obj) = value else {
        return !malformed.record_malformed(label);
    };
    let Some(method) = obj
        .get("method")
        .and_then(|m| m.as_str())
        .map(str::to_string)
    else {
        // An object with id + result/error that matched no
        // waiter is a late response (timed-out request), a
        // valid frame; anything else cannot be dispatched.
        if obj.contains_key("id") && (obj.contains_key("result") || obj.contains_key("error")) {
            malformed.record_valid();
            return true;
        }
        return !malformed.record_malformed(label);
    };
    malformed.record_valid();
    let params = obj.remove("params").unwrap_or(Value::Null);
    let incoming = match obj.remove("id") {
        Some(id) => JsonRpcIncoming::Request {
            id,
            method,
            params,
            guard,
        },
        None => JsonRpcIncoming::Notification {
            method,
            params,
            guard,
        },
    };
    // Charged on the raw line bytes: that is what the queue pins.
    incoming_tx.send(incoming, line.len()).await.is_ok()
}

/// Run `fut` (a control-plane request) while draining and
/// discarding queued incoming messages. With a bounded incoming
/// channel, an idle flood fills the queue and the reader stops
/// reading stdout, so a response sitting behind the flood in the
/// pipe would never be dispatched to its waiter; draining while
/// awaiting keeps the reader moving. Discarded messages are
/// setup-phase/replay/idle traffic nobody is consuming — a live
/// turn holds the receiver itself and never goes through here.
/// If the channel closes, the future is awaited directly (the
/// transport's pending-drain fails it fast).
pub(crate) async fn drain_while<T, F>(
    rx: &mut crate::transport_channel::ByteBoundedReceiver<T>,
    fut: F,
) -> F::Output
where
    F: std::future::Future,
{
    tokio::pin!(fut);
    loop {
        tokio::select! {
            // Biased toward the future: once the response is
            // ready, return before consuming another queued
            // message — messages after the response in stream
            // order belong to the caller's next phase (e.g. a
            // Codex turn's notifications), only pre-response
            // traffic is discarded.
            biased;
            out = &mut fut => return out,
            msg = rx.recv() => {
                if msg.is_none() {
                    return fut.await;
                }
            }
        }
    }
}

impl JsonRpcTransport {
    /// `request` with a deadline on the *response wait*. On
    /// expiry the pending entry is removed, so repeated
    /// timeouts against a wedged server do not leak one waiter
    /// per call. The deadline deliberately does not wrap the
    /// send: dropping a write future mid-frame leaves a partial
    /// line in the pipe and the next frame appends to it, losing
    /// both. The send has its own no-progress deadline
    /// (`send_line`), which kills the child on expiry.
    pub async fn request_timeout(
        &self,
        method: &str,
        params: Value,
        limit: std::time::Duration,
    ) -> Result<Value> {
        let id = Value::from(self.next_id.fetch_add(1, Ordering::SeqCst));
        self.request_with_id_raw_deadline(id, method, params, Some(limit))
            .await
            .map_err(|e| AgentsError::provider(&self.label, json_rpc_error_message(&e)))
    }

    /// `request_with_id_raw` with a response-wait deadline and
    /// pending-entry cleanup on expiry (see `request_timeout`).
    pub async fn request_with_id_raw_timeout(
        &self,
        id: Value,
        method: &str,
        params: Value,
        limit: std::time::Duration,
    ) -> std::result::Result<Value, Value> {
        self.request_with_id_raw_deadline(id, method, params, Some(limit))
            .await
    }

    /// `request_raw` with a deadline and pending cleanup.
    pub async fn request_raw_timeout(
        &self,
        method: &str,
        params: Value,
        limit: std::time::Duration,
    ) -> std::result::Result<Value, Value> {
        let id = Value::from(self.next_id.fetch_add(1, Ordering::SeqCst));
        self.request_with_id_raw_timeout(id, method, params, limit)
            .await
    }

    /// Send a request with a fresh numeric id and await its result.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let id = Value::from(self.next_id.fetch_add(1, Ordering::SeqCst));
        self.request_with_id(id, method, params).await
    }

    /// Send a request and await its result, returning the raw JSON-RPC
    /// error object (not just its message) on failure.
    pub async fn request_raw(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, Value> {
        let id = Value::from(self.next_id.fetch_add(1, Ordering::SeqCst));
        self.request_with_id_raw(id, method, params).await
    }

    /// Send a request with a caller-chosen id (MSP uses string ids) and
    /// await its result.
    pub async fn request_with_id(&self, id: Value, method: &str, params: Value) -> Result<Value> {
        self.request_with_id_raw(id, method, params)
            .await
            .map_err(|e| AgentsError::provider(&self.label, json_rpc_error_message(&e)))
    }

    /// `request_with_id` with the raw error object preserved.
    pub async fn request_with_id_raw(
        &self,
        id: Value,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, Value> {
        self.request_with_id_raw_deadline(id, method, params, None)
            .await
    }

    async fn request_with_id_raw_deadline(
        &self,
        id: Value,
        method: &str,
        params: Value,
        wait_limit: Option<std::time::Duration>,
    ) -> std::result::Result<Value, Value> {
        let (tx, rx) = oneshot::channel();
        // Cap + duplicate + closed checks and the insert happen
        // under one pending lock hold: concurrent requests
        // cannot all pass the cap and insert past it, a reused
        // in-flight id is refused instead of overwriting (and
        // canceling) the first waiter, and the reader's
        // closed-then-drain either precedes this insert (refused
        // here) or follows it (drains this entry). The guard
        // removes the entry on every exit — response, send
        // failure, deadline, or the caller dropping this future.
        let token = self.next_pending_token.fetch_add(1, Ordering::SeqCst);
        let _pending_guard = {
            let mut pending = self.pending.lock().unwrap();
            if self.closed.load(Ordering::SeqCst) {
                return Err(Value::String(format!(
                    "{} process ended{}",
                    self.label,
                    self.stderr_suffix()
                )));
            }
            if pending.contains_key(&id) {
                return Err(Value::String(format!(
                    "duplicate pending JSON-RPC request id {id}"
                )));
            }
            if pending.len() >= crate::MAX_PENDING_REQUESTS {
                return Err(Value::String(format!(
                    "{} has {} requests already in flight",
                    self.label,
                    crate::MAX_PENDING_REQUESTS
                )));
            }
            pending.insert(id.clone(), (token, tx));
            PendingRequestGuard {
                pending: self.pending.clone(),
                id: id.clone(),
                token,
            }
        };
        let message = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if let Err(e) = self.send_line(&message).await {
            // EPIPE against a just-died child beats the
            // reader's process-ended drain: wait boundedly
            // for the stderr tail so this startup error is
            // not blind either.
            let suffix = crate::process::wait_stderr_suffix(&self.stderr_tail).await;
            let message = e.to_string();
            return Err(Value::String(if message.contains("; stderr:") {
                format!("send failed: {message}")
            } else {
                format!("send failed: {message}{suffix}")
            }));
        }
        let wait = async {
            // The response's parse guard held the charge while
            // it sat in the oneshot; it releases here, where
            // the value is handed to the caller.
            let (result, _parse_guard) = rx
                .await
                .map_err(|_| Value::String("JSON-RPC request canceled".to_string()))?;
            result
        };
        match wait_limit {
            Some(limit) => match tokio::time::timeout(limit, wait).await {
                Ok(result) => result,
                Err(_) => Err(Value::String(format!("{method} timed out"))),
            },
            None => wait.await,
        }
    }

    /// Answer a server request.
    pub async fn respond(&self, id: &Value, result: Value) -> Result<()> {
        let message = json!({ "jsonrpc": "2.0", "id": id, "result": result });
        self.send_line(&message).await
    }

    /// Answer a server request with an error.
    pub async fn respond_error(&self, id: &Value, code: i64, message: &str) -> Result<()> {
        let message = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message },
        });
        self.send_line(&message).await
    }

    /// Answer a server request from a spawned task instead of
    /// inline. The turn loop is the only incoming consumer; if
    /// it awaits `respond` while a large write (steer/prompt)
    /// holds the stdin lock and the child is blocked flooding
    /// stdout, neither side moves — the loop cannot drain, the
    /// child cannot read stdin, the large write never finishes
    /// (self-deadlock until the send deadline kills the child).
    /// Spawning frees the loop to drain; the respond frame
    /// queues behind the large write on the stdin lock.
    /// Acquire a detached-send slot or apply the excess policy
    /// (drop frame + kill child group; see MAX_DETACHED_SENDS).
    fn detached_permit(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        match self.detached.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                self.kill_child();
                None
            }
        }
    }

    pub fn respond_detached(self: &Arc<Self>, id: Value, result: Value) {
        let Some(permit) = self.detached_permit() else {
            return;
        };
        let transport = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = transport.respond(&id, result).await;
        });
    }

    pub fn respond_error_detached(self: &Arc<Self>, id: Value, code: i64, message: &str) {
        let Some(permit) = self.detached_permit() else {
            return;
        };
        let transport = self.clone();
        let message = message.to_string();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = transport.respond_error(&id, code, &message).await;
        });
    }

    pub fn notify_detached(self: &Arc<Self>, method: &str, params: Value) {
        let Some(permit) = self.detached_permit() else {
            return;
        };
        let transport = self.clone();
        let method = method.to_string();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = transport.notify(&method, params).await;
        });
    }

    /// Fire-and-forget notification.
    pub async fn notify(&self, method: &str, params: Value) -> Result<()> {
        let message = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        self.send_line(&message).await
    }

    async fn send_line(&self, message: &Value) -> Result<()> {
        let mut line = serde_json::to_string(message).map_err(AgentsError::Serde)?;
        line.push('\n');
        // Poison is checked before and rechecked under the
        // stdin lock: a writer queued behind the frame that
        // poisoned the stream must refuse, not append to it.
        // Dropping this future while it waits for the lock
        // writes nothing and poisons nothing — the guard arms
        // only once the lock is held and the write starts.
        if self.write_poisoned.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.label,
                "stdin poisoned by a cancelled write",
            ));
        }
        #[cfg(test)]
        self.stdin_waiters.fetch_add(1, Ordering::SeqCst);
        let mut stdin = self.stdin.lock().await;
        #[cfg(test)]
        self.stdin_waiters.fetch_sub(1, Ordering::SeqCst);
        #[cfg(test)]
        self.writes_started.fetch_add(1, Ordering::SeqCst);
        if self.write_poisoned.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.label,
                "stdin poisoned by a cancelled write",
            ));
        }
        let poisoned = self.write_poisoned.clone();
        let closed = self.closed.clone();
        let child = self._child.clone();
        let pending = self.pending.clone();
        let label = self.label.clone();
        let stderr_tail = self.stderr_tail.clone();
        let mut write_guard = crate::process::WriteGuard::armed(move || {
            // Partial frame in the pipe: poison first so no
            // queued writer reuses the stream, mark closed
            // and drain pending (a grandchild holding stdout
            // could otherwise delay reader EOF indefinitely),
            // then kill the group.
            poisoned.store(true, Ordering::SeqCst);
            closed.store(true, Ordering::SeqCst);
            crate::process::kill_child_slot(&child);
            let mut pending = pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let ended = format!(
                "{label} process ended{}",
                crate::process::stderr_suffix(&stderr_tail)
            );
            for (_, (_, tx)) in pending.drain() {
                let _ = tx.send((Err(Value::String(ended.clone())), None));
            }
        });
        let result = crate::process::write_with_progress_deadline(
            &mut *stdin,
            line.as_bytes(),
            crate::process::SEND_PROGRESS_DEADLINE,
        )
        .await;
        match result {
            Ok(()) => {
                write_guard.disarm();
                Ok(())
            }
            // Guard stays armed: its drop poisons + kills. A
            // timed-out or failed write may be partial, so
            // the stream must never be reused either way.
            Err(e) => Err(AgentsError::provider(&self.label, e.to_string())),
        }
    }
}

/// Human-readable message for a raw JSON-RPC error object.
pub fn json_rpc_error_message(error: &Value) -> String {
    error
        .get("message")
        .and_then(|m| m.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| {
            if let Some(text) = error.as_str() {
                text.to_string()
            } else {
                "JSON-RPC error".to_string()
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A mock JSON-RPC server in shell: answers `initialize` and `echo`,
    /// then emits one notification. Ids are extracted with grep so the
    /// client can match responses.
    const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"ok\":true}}"
      ;;
    *'"method":"echo"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"echoed\":true}}"
      printf '%s\n' '{"jsonrpc":"2.0","method":"ping","params":{"n":1}}'
      ;;
  esac
done
"#;

    #[tokio::test]
    async fn request_response_and_notification_round_trip() {
        let dir = std::env::temp_dir().join(format!("agents-jsonrpc-mock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock.sh", MOCK_SCRIPT);

        let (transport, mut incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let result = transport.request("initialize", json!({})).await.unwrap();
        assert_eq!(result, json!({"ok": true}));
        let result = transport.request("echo", json!({"x": 1})).await.unwrap();
        assert_eq!(result, json!({"echoed": true}));
        match incoming.recv().await.unwrap() {
            JsonRpcIncoming::Notification { method, params, .. } => {
                assert_eq!(method, "ping");
                assert_eq!(params, json!({"n": 1}));
            }
            other => panic!("unexpected incoming: {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn abort_during_initialize_group_kills_grandchildren() {
        // Readiness (initialize) never answers; aborting the
        // owning future drops the transport, whose Drop
        // group-kills instead of orphaning grandchildren
        // behind leader-only kill_on_drop.
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let script = crate::write_mock_script(
            dir.path(),
            "mock.sh",
            &format!(
                "#!/bin/sh\nsleep 30 & echo $! > {}\nwhile IFS= read -r line; do :; done\n",
                pidfile.display()
            ),
        );
        let task = tokio::spawn(async move {
            let (transport, _incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
                .await
                .unwrap();
            transport.request("initialize", json!({})).await
        });
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_pid_dead(grandchild, "initialize abort").await;
    }

    #[tokio::test]
    async fn child_exit_closes_channel_and_later_requests_fail_fast() {
        // Regression (audit loop 8): the reader task held an Arc
        // to the transport, so the incoming channel never closed
        // and requests after reader death hung forever.
        let dir = std::env::temp_dir().join(format!("agents-jsonrpc-exit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "exit.sh", "#!/bin/sh\nexit 0\n");
        let (transport, mut incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), incoming.recv())
            .await
            .expect("channel must close on child exit");
        assert!(closed.is_none());
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            transport.request("initialize", json!({})),
        )
        .await
        .expect("request after death must not hang")
        .unwrap_err();
        assert!(err.to_string().contains("process ended"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn process_ended_error_carries_redacted_stderr_tail() {
        // Startup death (Codex/ACP/MSP initialize shape): the
        // real error is only on stderr. The pending request
        // and a later request against the closed transport
        // both carry the tail, redacted and bounded like
        // Claude's, instead of a blind "process ended".
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(
            dir.path(),
            "die.sh",
            "#!/bin/sh\nread -r line\necho 'auth exploded api_key=sk-fakefakefake1234' >&2\nexit 3\n",
        );
        let (transport, _incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            transport.request("initialize", json!({})),
        )
        .await
        .expect("startup death must fail pending, not hang")
        .unwrap_err();
        let message = err.to_string();
        assert!(message.contains("process ended"), "{message}");
        assert!(message.contains("; stderr: auth exploded"), "{message}");
        assert!(!message.contains("sk-fakefakefake1234"), "{message}");
        let err = transport
            .request("initialize", json!({}))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("; stderr: auth exploded"), "{err}");
    }

    #[tokio::test]
    async fn malformed_flood_fails_pending_at_threshold() {
        // Below-threshold banner lines are tolerated and the
        // request still resolves; a consecutive flood past
        // the threshold kills the child and fails pending
        // with the malformed reason instead of hanging.
        let dir =
            std::env::temp_dir().join(format!("agents-jsonrpc-malformed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let banner = crate::write_mock_script(
            &dir,
            "banner.py",
            "#!/usr/bin/env python3\nimport sys, json\nfor i in range(50): print('banner', flush=True)\nfor line in sys.stdin:\n    msg=json.loads(line)\n    print(json.dumps({'jsonrpc':'2.0','id':msg['id'],'result':{'ok':True}}), flush=True)\n",
        );
        let (transport, _incoming) = JsonRpcTransport::spawn(&banner, &[], "/tmp", "mock")
            .await
            .unwrap();
        let result = transport
            .request_timeout("echo", json!({}), std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(result, json!({ "ok": true }));
        transport.kill_child();

        let flood = crate::write_mock_script(
            &dir,
            "flood.py",
            "#!/usr/bin/env python3\nimport sys, time\nfor line in sys.stdin:\n    for i in range(500): print('garbage', flush=True)\n    time.sleep(30)\n",
        );
        let (transport, _incoming) = JsonRpcTransport::spawn(&flood, &[], "/tmp", "mock")
            .await
            .unwrap();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            transport.request("echo", json!({})),
        )
        .await
        .expect("malformed flood must fail pending, not hang")
        .unwrap_err();
        assert!(err.to_string().contains("malformed"), "{err}");
        assert!(transport.is_closed());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn stdout_eof_kills_live_child_group() {
        // Child closes stdout but keeps running (grandchild
        // sleeping in its group, its own stdout redirected so
        // it does not hold the pipe open): EOF must kill the
        // group, not leak a live process behind a dead
        // transport.
        let dir = std::env::temp_dir().join(format!("agents-jsonrpc-eof-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let pidfile = dir.join("grandchild.pid");
        let script = crate::write_mock_script(
            &dir,
            "eof.sh",
            &format!(
                "#!/bin/sh\nsleep 30 >/dev/null 2>&1 & echo $! > {}\nexec 1>&-\nsleep 30\n",
                pidfile.display()
            ),
        );
        let (transport, mut incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), incoming.recv())
            .await
            .expect("channel must close on stdout EOF");
        assert!(closed.is_none());
        assert!(transport.is_closed());
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        assert_pid_dead(grandchild, "EOF kill").await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn detached_send_cap_kills_child_on_excess() {
        let dir = std::env::temp_dir().join(format!(
            "agents-jsonrpc-detached-cap-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "sleep.sh", "#!/bin/sh\nsleep 30\n");
        let (transport, _incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let mut permits = Vec::new();
        for _ in 0..crate::MAX_DETACHED_SENDS {
            permits.push(transport.detached_permit().expect("within cap"));
        }
        assert!(transport.detached_permit().is_none(), "cap must refuse");
        // Excess policy killed the child group.
        let mut dead = false;
        for _ in 0..50 {
            if transport
                ._child
                .lock()
                .unwrap()
                .as_mut()
                .is_some_and(|c| matches!(c.try_wait(), Ok(Some(_))))
            {
                dead = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(dead, "excess detached send must kill the child");
        drop(permits);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn respond_detached_does_not_deadlock_behind_large_write() {
        // Child floods notifications before reading stdin; a
        // large request write parks on the full stdin pipe
        // holding the stdin lock. An inline respond would park
        // the only incoming consumer behind that lock while the
        // child blocks on its stdout pipe — self-deadlock.
        // respond_detached returns at once; draining incoming
        // unblocks the child, the large write lands, and the
        // request resolves.
        let dir =
            std::env::temp_dir().join(format!("agents-jsonrpc-detached-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "flood.py",
            "#!/usr/bin/env python3\nimport sys, json\nfor i in range(3000):\n    print(json.dumps({'jsonrpc':'2.0','method':'tick','params':{'pad':'x'*200}}), flush=True)\nfor line in sys.stdin:\n    msg=json.loads(line)\n    if 'method' in msg:\n        print(json.dumps({'jsonrpc':'2.0','id':msg['id'],'result':{'ok':True}}), flush=True)\n",
        );
        let (transport, mut incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let big = "y".repeat(2 * 1024 * 1024);
        let request = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.request("echo", json!({ "pad": big })).await })
        };
        // Large write started (and parks: child floods before
        // reading stdin).
        wait_until(
            || transport.writes_started.load(Ordering::SeqCst) >= 1,
            "large write started",
        )
        .await;
        // Detached respond must not wait for the lock.
        transport.respond_detached(json!(999), json!({ "decision": "decline" }));
        // Drain the flood; the child then reads stdin.
        let drain = tokio::spawn(async move { while incoming.recv().await.is_some() {} });
        let result = tokio::time::timeout(std::time::Duration::from_secs(15), request)
            .await
            .expect("large request deadlocked behind flood")
            .unwrap()
            .unwrap();
        assert_eq!(result, json!({ "ok": true }));
        transport.kill_child();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), drain).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Mock that answers `echo` and never answers `hang`.
    const HANG_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"echo"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[^,]*' | sed 's/"id"://')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"echoed\":true}}"
      ;;
  esac
done
"#;

    async fn wait_pending(transport: &JsonRpcTransport, want: usize) {
        // Deadline, not a fixed poll count: 200x10ms = 2s
        // flaked under parallel build load.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if transport.pending.lock().unwrap().len() == want {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "pending never reached {want}: {}",
                transport.pending.lock().unwrap().len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if cond() {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "{what}");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn dropped_request_removes_pending_and_duplicate_id_rejected() {
        // Regression: dropping a request future leaked its
        // pending entry forever, and a second request reusing
        // the id overwrote (canceled) the first waiter.
        let dir = std::env::temp_dir().join(format!("agents-jsonrpc-drop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "hang.sh", HANG_SCRIPT);
        let (transport, _incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let first = {
            let transport = transport.clone();
            tokio::spawn(async move {
                transport
                    .request_with_id_raw(json!("dup"), "hang", json!({}))
                    .await
            })
        };
        wait_pending(&transport, 1).await;
        // Let the hang frame land before aborting, so the abort
        // cannot drop a write mid-frame (that corruption is the
        // send deadline's job, not this test's): condition-wait
        // on the write having started and the stdin lock being
        // free again (write finished), not a fixed sleep.
        wait_until(
            || {
                transport.writes_started.load(Ordering::SeqCst) >= 1
                    && transport.stdin.try_lock().is_ok()
            },
            "hang frame landed",
        )
        .await;
        let err = transport
            .request_with_id_raw(json!("dup"), "echo", json!({}))
            .await
            .unwrap_err();
        assert!(
            err.as_str().is_some_and(|e| e.contains("duplicate")),
            "{err}"
        );
        // The first waiter is untouched by the refused duplicate.
        assert_eq!(transport.pending.lock().unwrap().len(), 1);
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        wait_pending(&transport, 0).await;
        // Transport still usable, and the id is free again.
        let result = transport
            .request_with_id(json!("dup"), "echo", json!({}))
            .await
            .unwrap();
        assert_eq!(result, json!({"echoed": true}));
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pending_cap_refuses_before_sending() {
        // A wedged child plus unbounded callers must not pin
        // unbounded waiters: at the cap the next request is
        // refused before sending. The cap state is filled
        // directly with filler oneshots instead of spawning
        // MAX_PENDING_REQUESTS tasks whose serialized stdin
        // writes raced the wait under load; guard cleanup
        // on abort is proven separately at small N below.
        let dir =
            std::env::temp_dir().join(format!("agents-jsonrpc-pending-cap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "hang.sh", HANG_SCRIPT);
        let (transport, _incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let mut fillers = Vec::new();
        {
            let mut pending = transport.pending.lock().unwrap();
            for i in 0..crate::MAX_PENDING_REQUESTS {
                let (tx, rx) = oneshot::channel();
                pending.insert(json!(format!("filler-{i}")), (i as u64, tx));
                fillers.push(rx);
            }
        }
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            transport.request("echo", json!({})),
        )
        .await
        .expect("cap refusal must be immediate")
        .unwrap_err();
        assert!(err.to_string().contains("already in flight"), "{err}");
        // Refused before sending: no frame reached the child.
        assert_eq!(transport.writes_started.load(Ordering::SeqCst), 0);
        transport.pending.lock().unwrap().clear();
        drop(fillers);
        wait_pending(&transport, 0).await;

        // Small-N abort drain: real in-flight requests
        // whose frames have landed (writes started and the
        // stdin lock free again, so no abort drops a write
        // mid-frame) drain the map back to empty.
        const N: usize = 8;
        let mut handles = Vec::new();
        for _ in 0..N {
            let transport = transport.clone();
            handles.push(tokio::spawn(async move {
                transport.request("hang", json!({})).await
            }));
        }
        wait_pending(&transport, N).await;
        wait_until(
            || {
                transport.writes_started.load(Ordering::SeqCst) >= N
                    && transport.stdin.try_lock().is_ok()
            },
            "hang frames never landed",
        )
        .await;
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            assert!(handle.await.unwrap_err().is_cancelled());
        }
        wait_pending(&transport, 0).await;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            transport.request("echo", json!({})),
        )
        .await
        .expect("final echo must not hang")
        .unwrap();
        assert_eq!(result, json!({"echoed": true}));
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn idle_flood_is_bounded_and_response_not_lost() {
        // The child floods notifications before reading any
        // request. With nobody draining, the incoming queue must
        // stop at capacity (reader backpressured, child blocked
        // on its stdout pipe) instead of accumulating; once the
        // consumer drains, every notification arrives and the
        // request response behind the flood is not lost.
        const FLOOD: usize = crate::TRANSPORT_INCOMING_CAPACITY + 500;
        let script_body = format!(
            "#!/bin/sh\ni=0\nwhile [ $i -lt {FLOOD} ]; do\n  printf '%s\\n' '{{\"jsonrpc\":\"2.0\",\"method\":\"tick\",\"params\":{{}}}}'\n  i=$((i+1))\ndone\nwhile IFS= read -r line; do\n  id=$(printf '%s' \"$line\" | grep -o '\"id\":[0-9]*' | grep -o '[0-9]*')\n  printf '%s\\n' \"{{\\\"jsonrpc\\\":\\\"2.0\\\",\\\"id\\\":$id,\\\"result\\\":{{\\\"ok\\\":true}}}}\"\ndone\n"
        );
        let dir = std::env::temp_dir().join(format!("agents-jsonrpc-flood-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "flood.sh", &script_body);
        let (transport, mut incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        // Flood fills the queue and stops at capacity.
        wait_until(
            || incoming.len() == crate::TRANSPORT_INCOMING_CAPACITY,
            "incoming queue at capacity",
        )
        .await;
        // Drain concurrently with the request: all flood
        // notifications arrive (none dropped) and the response
        // behind them resolves.
        let drain = tokio::spawn(async move {
            let mut count = 0usize;
            while count < FLOOD {
                match incoming.recv().await {
                    Some(JsonRpcIncoming::Notification { method, .. }) => {
                        assert_eq!(method, "tick");
                        count += 1;
                    }
                    other => panic!("unexpected incoming: {other:?}"),
                }
            }
            count
        });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            transport.request("echo", json!({})),
        )
        .await
        .expect("response behind flood must not hang")
        .unwrap();
        assert_eq!(result, json!({"ok": true}));
        assert_eq!(drain.await.unwrap(), FLOOD);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Parse-budget mock: `hang` never answers, `dense-notify`
    /// emits a number-dense notification (8000 nodes, ~16 KiB
    /// raw, >512 KiB charged), `pad-notify`/`pad-result` emit
    /// one string of `params.size` bytes (charged ~2x raw).
    const PARSE_SCRIPT: &str = r#"#!/usr/bin/env python3
import sys, json
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get('method')
    params = msg.get('params') or {}
    if method == 'hang':
        continue
    if method == 'dense-notify':
        print(json.dumps({'jsonrpc':'2.0','method':'dense','params':[0]*8000}), flush=True)
        continue
    if method == 'pad-notify':
        print(json.dumps({'jsonrpc':'2.0','method':'pad','params':{'pad':'x'*params.get('size',0)}}), flush=True)
    if 'id' in msg:
        if method == 'pad-result':
            result = {'pad':'x'*params.get('size',0)}
        else:
            result = {'ok':True}
        print(json.dumps({'jsonrpc':'2.0','id':msg['id'],'result':result}), flush=True)
"#;

    /// Small enough that the dense line is refused and a
    /// 64 KiB string-heavy line still fits.
    const SMALL_PARSE_BUDGET: usize = 256 * 1024;

    async fn spawn_parse_mock(
        name: &str,
        budget: Arc<ParseBudget>,
    ) -> (
        std::path::PathBuf,
        Arc<JsonRpcTransport>,
        crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    ) {
        let dir =
            std::env::temp_dir().join(format!("agents-jsonrpc-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "parse.py", PARSE_SCRIPT);
        let (transport, incoming) = JsonRpcTransport::spawn_with_env_and_parse_budget(
            &script,
            &[],
            "/tmp",
            "mock",
            &std::collections::HashMap::new(),
            budget,
        )
        .await
        .unwrap();
        (dir, transport, incoming)
    }

    async fn wait_child_dead(transport: &JsonRpcTransport) {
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
        let (dir, transport, mut incoming) = spawn_parse_mock("parse-dense", budget.clone()).await;
        let hang = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.request("hang", json!({})).await })
        };
        wait_pending(&transport, 1).await;
        transport.notify("dense-notify", json!({})).await.unwrap();
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), hang)
            .await
            .expect("pending request must fail, not hang")
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("process ended"), "{err}");
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), incoming.recv())
            .await
            .expect("incoming channel must close on refusal");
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
        let (dir, transport, _incoming) = spawn_parse_mock("parse-string", budget.clone()).await;
        let result = transport
            .request("pad-result", json!({ "size": 64 * 1024 }))
            .await
            .unwrap();
        assert_eq!(
            result.get("pad").and_then(|p| p.as_str()).map(str::len),
            Some(64 * 1024)
        );
        assert_eq!(budget.used_bytes(), 0);
        let result = transport.request("echo", json!({})).await.unwrap();
        assert_eq!(result, json!({"ok": true}));
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn queued_notification_holds_guard_until_dropped() {
        // The guard travels with the queued message: the
        // charge is held while it sits in the incoming channel
        // (on top of the channel's raw-byte charge) and after
        // receipt, and releases only when the item drops.
        let budget = ParseBudget::new(SMALL_PARSE_BUDGET);
        let (dir, transport, mut incoming) = spawn_parse_mock("parse-queue", budget.clone()).await;
        let result = transport
            .request("pad-notify", json!({ "size": 32 * 1024 }))
            .await
            .unwrap();
        assert_eq!(result, json!({"ok": true}));
        assert_eq!(incoming.len(), 1);
        assert!(incoming.queued_bytes() > 32 * 1024, "raw charge kept");
        assert!(
            budget.used_bytes() > 32 * 1024,
            "queued guard held: {}",
            budget.used_bytes()
        );
        let item = incoming.recv().await.unwrap();
        match &item {
            JsonRpcIncoming::Notification {
                method,
                params,
                guard,
            } => {
                assert_eq!(method, "pad");
                assert_eq!(
                    params.get("pad").and_then(|p| p.as_str()).map(str::len),
                    Some(32 * 1024)
                );
                assert!(guard.charged_bytes() > 32 * 1024);
                assert_eq!(budget.used_bytes(), guard.charged_bytes());
            }
            other => panic!("unexpected incoming: {other:?}"),
        }
        drop(item);
        assert_eq!(budget.used_bytes(), 0);
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn abort_mid_write_poisons_kills_and_fails_pending() {
        // Dropping a send future mid-frame (task abort) may
        // leave a partial frame in the pipe: the WriteGuard
        // must poison stdin, kill the child group, and fail
        // pending waiters instead of letting the next frame
        // append to the fragment and corrupting both.
        let dir = std::env::temp_dir().join(format!("agents-jsonrpc-abort-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "sleep.sh", "#!/bin/sh\nsleep 30\n");
        let (transport, _incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let hang = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.request("hang", json!({})).await })
        };
        wait_pending(&transport, 1).await;
        let big = "y".repeat(1024 * 1024);
        let writer = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.notify("big", json!({ "pad": big })).await })
        };
        // Large write started and parks on the full pipe
        // (hang request was write 1).
        wait_until(
            || transport.writes_started.load(Ordering::SeqCst) >= 2,
            "large write started",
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
        // Later sends refuse on the poisoned stream.
        let err = transport.notify("echo", json!({})).await.unwrap_err();
        assert!(err.to_string().contains("poisoned"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn abort_waiting_for_stdin_lock_does_not_poison() {
        // A send dropped while queued behind the stdin lock
        // has written nothing: no poison, no kill, and the
        // transport keeps working once the large write lands.
        let dir =
            std::env::temp_dir().join(format!("agents-jsonrpc-lockwait-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "slow.py",
            "#!/usr/bin/env python3\nimport sys, json, time\ntime.sleep(1)\nfor line in sys.stdin:\n    msg = json.loads(line)\n    if 'id' in msg:\n        print(json.dumps({'jsonrpc':'2.0','id':msg['id'],'result':{'ok':True}}), flush=True)\n",
        );
        let (transport, _incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let big = "y".repeat(1024 * 1024);
        let writer = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.notify("big", json!({ "pad": big })).await })
        };
        wait_until(
            || transport.writes_started.load(Ordering::SeqCst) >= 1,
            "large write started",
        )
        .await;
        let queued = {
            let transport = transport.clone();
            tokio::spawn(async move { transport.notify("queued", json!({})).await })
        };
        wait_until(
            || transport.stdin_waiters.load(Ordering::SeqCst) >= 1,
            "queued send waiting on stdin lock",
        )
        .await;
        queued.abort();
        assert!(queued.await.unwrap_err().is_cancelled());
        assert!(
            !transport.write_poisoned.load(Ordering::SeqCst),
            "lock-wait drop must not poison"
        );
        assert!(!transport.is_closed());
        tokio::time::timeout(std::time::Duration::from_secs(10), writer)
            .await
            .expect("large write must land once child reads")
            .unwrap()
            .unwrap();
        let result = transport.request("echo", json!({})).await.unwrap();
        assert_eq!(result, json!({ "ok": true }));
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn two_transports_share_one_parse_budget() {
        // The account is shared, not per child: a 96 KiB pad
        // queued on the first transport (~192 KiB charged)
        // leaves no room for the same line on the second,
        // which is refused and killed while the first keeps
        // working.
        let budget = ParseBudget::new(SMALL_PARSE_BUDGET);
        let (dir_a, first, mut incoming_a) =
            spawn_parse_mock("parse-shared-a", budget.clone()).await;
        let (dir_b, second, mut incoming_b) =
            spawn_parse_mock("parse-shared-b", budget.clone()).await;
        let result = first
            .request("pad-notify", json!({ "size": 96 * 1024 }))
            .await
            .unwrap();
        assert_eq!(result, json!({"ok": true}));
        assert!(budget.used_bytes() > 96 * 1024);
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            second.request("pad-notify", json!({ "size": 96 * 1024 })),
        )
        .await
        .expect("second transport must be refused, not hang")
        .unwrap_err();
        assert!(err.to_string().contains("process ended"), "{err}");
        wait_child_dead(&second).await;
        assert!(second.is_closed());
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), incoming_b.recv())
            .await
            .expect("second incoming channel must close");
        assert!(closed.is_none());
        // First transport is untouched: it still answers, and
        // draining its queued pad releases the whole charge.
        let result = first.request("echo", json!({})).await.unwrap();
        assert_eq!(result, json!({"ok": true}));
        let item = incoming_a.recv().await.unwrap();
        drop(item);
        assert_eq!(budget.used_bytes(), 0);
        first.kill_child();
        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);
    }
}
