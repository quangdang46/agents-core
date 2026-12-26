//! WebSocket server: accept loop, per-connection tasks, event fan-out.
//!
//! Transport adapter only. The daemon owns no agent state — it translates
//! between WebSocket frames and `AgentsCore` (see `rpc.rs`) and fans core
//! events out to subscribed sockets (see below).
//!
//! Auth (issue #8): required by default — a deliberate break from the TS
//! daemon's unprotected loopback default. `--unsafe-disable-auth` is an
//! explicit opt-in and loopback-only. Non-loopback binds fail closed
//! unless auth is enabled *and* a password is configured or a live
//! credential principal exists (the local credential alone does not
//! count: it only proves same-user filesystem access). The local
//! credential file is written on bind and removed on shutdown.
//!
//! WebSocket framing uses `tokio-tungstenite` (RFC 6455). The crate was
//! chosen over a hand-rolled transport because crates.io is reachable
//! from this environment and a maintained implementation handles masking,
//! fragmentation, and control frames correctly; a hand-rolled fallback
//! would be strictly worse. See the PORTING.md daemon draft for the
//! decision record.
//!
//! Shutdown: `serve` returns when the shutdown receiver fires (SIGTERM /
//! SIGINT in `main.rs`). Accepting stops, live sockets are closed, the
//! local credential is removed, and the core is stopped. In-flight agent
//! turns are interrupted by the core's `stop()` closing live sessions.
//! Configured plugins start concurrently (bounded) alongside the accept
//! loop — a slow git-source resolve blocks neither accepting nor
//! shutdown — while connection dispatch waits for startup to settle
//! (see `StartupGate`). Aborting or dropping the `serve` future instead
//! of shutting down still cleans up via `ServeGuard`: spawned tasks
//! abort, sessions evict, credential/discovery are removed, and
//! plugins/host links shut down from a spawned task; only the core is
//! left running for a possible re-serve.

use crate::auth::{is_loopback_host, owner_permissions, AuthManager};
use crate::protocol::{
    agent_json, plugin_hook_payload, queue_invalidated_json, queue_snapshot_json_bounded,
    queue_snapshot_oversize,
};
use crate::rpc::{
    close_admitted_sessions, close_code, echo_id_capped, evict_revoked_sessions, handle_inbound,
    ConnHandle, Out, Outbound, RpcContext, SessionRegistry, SessionState, MAX_GLOBAL_LONG_RPCS,
    MAX_OUTBOUND_QUEUED_BYTES, MIN_OUTBOUND_FRAME_BYTES,
};
use agents_core::events::CoreEvent;
use agents_core::AgentsCore;
use agents_host::host_route::MAX_WEBSOCKET_MESSAGE_BYTES;
use agents_host::hostnames::{
    is_hostname_allowed, merge_hostnames, normalize_allowed_origin, parse_hostnames_env,
    HostnamesConfig, Origin,
};
use agents_host::loopback::is_loopback_ip;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, Mutex};
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message, WebSocketConfig};
use tokio_tungstenite::tungstenite::Utf8Bytes;
use uuid::Uuid;

/// How long a connection may take to complete admission (hello).
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the HTTP upgrade handshake may take before the socket is
/// dropped (slowloris guard; same budget as hello admission).
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Hard cap on simultaneous connections (admitted or not). Each
/// connection holds a registry entry, a writer task, and up to
/// the 64 MiB outbound budget, so unbounded accepts are a
/// memory/fd exhaustion vector even before admission.
pub const MAX_CONNECTIONS: usize = 256;

/// Admitted connections get a server ping this often; a peer
/// with no inbound frame (pong included) for `IDLE_TIMEOUT`
/// is closed. Host-link keepalive already pings at this cadence.
pub const IDLE_PING_INTERVAL: Duration = Duration::from_secs(30);
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Writer stall bound: one outbound frame may take as long as
/// it keeps making write progress (a large frame on a slow
/// link), but `WRITE_STALL_TIMEOUT` with zero bytes written
/// means a dead/slow consumer — the writer exits and drops
/// the socket instead of pinning the frame's outbound-budget
/// reservation (and every frame queued behind it, close
/// included) forever. Same bound as the host-link writer's
/// per-frame deadline, progress-based here because daemon
/// frames can be far larger than host-link control frames.
pub const WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Await `fut` (one socket write) while `progress` (bytes
/// written to the socket) keeps advancing; `None` when a
/// whole `stall` window passes with no progress. Progress
/// is sampled at each window expiry, so a write that moved
/// just before the deadline gets one more window — the
/// bound is between one and two stall windows of silence.
async fn await_write_progress<F: Future>(
    fut: F,
    progress: &AtomicU64,
    stall: Duration,
) -> Option<F::Output> {
    tokio::pin!(fut);
    let mut last = progress.load(Ordering::SeqCst);
    let mut deadline = tokio::time::Instant::now() + stall;
    loop {
        match tokio::time::timeout_at(deadline, &mut fut).await {
            Ok(output) => return Some(output),
            Err(_) => {
                let now = progress.load(Ordering::SeqCst);
                if now == last {
                    return None;
                }
                last = now;
                deadline = tokio::time::Instant::now() + stall;
            }
        }
    }
}

fn idle_expired(
    admitted: bool,
    last_inbound: tokio::time::Instant,
    now: tokio::time::Instant,
) -> bool {
    admitted && now.duration_since(last_inbound) >= IDLE_TIMEOUT
}

/// Binary frames have no consumer; a few are tolerated for
/// compat and a flood closes the socket. The budget is a
/// time window, not a connection-lifetime cap: a long-lived
/// client that occasionally sends a binary frame must not be
/// killed for its seventeenth frame hours later, while a
/// flood inside one window still closes promptly. Within
/// the window the rate is bounded, so an accepted binary
/// frame counts as inbound liveness (like a pong) and
/// refreshes the idle timer instead of letting a peer that
/// is demonstrably sending look idle-dead.
const MAX_BINARY_FRAMES_PER_WINDOW: u32 = 16;
const MAX_BINARY_BYTES_PER_WINDOW: usize = 1024 * 1024;
const BINARY_FRAME_WINDOW: Duration = Duration::from_secs(60);

#[derive(Default)]
struct BinaryFrameWindow {
    window_start: Option<std::time::Instant>,
    frames: u32,
    bytes: usize,
}

impl BinaryFrameWindow {
    /// Charge one binary frame; `false` = window budget
    /// exceeded, close the socket.
    fn charge(&mut self, bytes: usize, now: std::time::Instant) -> bool {
        let start = *self.window_start.get_or_insert(now);
        if now.saturating_duration_since(start) >= BINARY_FRAME_WINDOW {
            self.window_start = Some(now);
            self.frames = 0;
            self.bytes = 0;
        }
        self.frames = self.frames.saturating_add(1);
        self.bytes = self.bytes.saturating_add(bytes);
        self.frames <= MAX_BINARY_FRAMES_PER_WINDOW && self.bytes <= MAX_BINARY_BYTES_PER_WINDOW
    }
}

/// Coalesce a repeatable log line (accept-cap refusals): the
/// first occurrence logs immediately, repeats inside the
/// window are counted silently, and the first occurrence
/// after the window logs again with the suppressed count.
/// Without it, a connect flood against a full daemon wrote
/// one stderr line per refused connection — unbounded log
/// volume from an unauthenticated peer.
struct CoalescedLog {
    window: Duration,
    last_logged: Option<std::time::Instant>,
    suppressed: u64,
}

impl CoalescedLog {
    fn new(window: Duration) -> Self {
        CoalescedLog {
            window,
            last_logged: None,
            suppressed: 0,
        }
    }

    /// `Some(suppressed)` = log now, noting that many repeats
    /// were coalesced since the previous line; `None` =
    /// suppress this occurrence.
    fn check(&mut self, now: std::time::Instant) -> Option<u64> {
        match self.last_logged {
            Some(last) if now.saturating_duration_since(last) < self.window => {
                self.suppressed = self.suppressed.saturating_add(1);
                None
            }
            _ => {
                self.last_logged = Some(now);
                Some(std::mem::take(&mut self.suppressed))
            }
        }
    }
}

/// Explicit WebSocket limits matching the settled 100 MiB message
/// contract (docs/connected-hosts.md) instead of tungstenite's
/// 64 MiB message / 16 MiB frame defaults, which cut valid routed
/// frames. A single frame may carry a whole message.
pub fn websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_WEBSOCKET_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_WEBSOCKET_MESSAGE_BYTES))
}

/// Pre-admission frame/message cap. The app layer already rejects
/// pre-auth frames over 64 KiB, but that check runs after
/// tungstenite has read the frame header and reserved/buffered by
/// its declared length: an unauthenticated peer could declare a
/// 100 MiB frame and make the daemon allocate for it before any
/// credential is presented. Accepting with this small config makes
/// the framing layer itself reject the declared length; admission
/// raises the config to the settled 100 MiB contract (see
/// `AsyncWs::set_limits`, driven from the reader loop, and lowered
/// again if the session loses admission).
pub const MAX_PRE_AUTH_WEBSOCKET_BYTES: usize = 64 * 1024;

pub fn pre_auth_websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_PRE_AUTH_WEBSOCKET_BYTES))
        .max_frame_size(Some(MAX_PRE_AUTH_WEBSOCKET_BYTES))
}

// --- Async tungstenite adapter with mutable limits ---
//
// `tokio_tungstenite::WebSocketStream` exposes `get_config` but no
// `set_config`, and rebuilding it from the raw socket after hello
// would drop bytes tungstenite already buffered from a pipelined
// next frame. So the daemon drives tungstenite's core `WebSocket`
// directly over an `AllowStd` shim (the same waker-proxy design
// tokio-tungstenite uses internally) and keeps the socket unsplit:
// reader, writer, and the limits handle are clones sharing one
// mutex that is only ever held for a single non-blocking poll.

use futures_util::task::{waker_ref, ArcWake, AtomicWaker};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::tungstenite::handshake::server::{
    Callback, ErrorResponse, Request, Response, ServerHandshake,
};
use tokio_tungstenite::tungstenite::handshake::{HandshakeError, MidHandshake};
use tokio_tungstenite::tungstenite::{Error as WsError, WebSocket};

#[derive(Debug, Default)]
struct WakerProxy {
    read_waker: AtomicWaker,
    write_waker: AtomicWaker,
}

impl ArcWake for WakerProxy {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.read_waker.wake();
        arc_self.write_waker.wake();
    }
}

/// `std::io` view of a tokio `TcpStream`. Read and write readiness
/// each register a proxy waker so a wakeup reaches both the reader
/// and writer tasks (either can trigger writes: pongs flush from
/// the read path).
struct AllowStd {
    inner: TcpStream,
    read_proxy: Arc<WakerProxy>,
    write_proxy: Arc<WakerProxy>,
    /// Total bytes written to the socket; the writer task's
    /// stall bound samples this (see `await_write_progress`).
    bytes_written: Arc<AtomicU64>,
}

impl AllowStd {
    fn new(inner: TcpStream, waker: &Waker) -> Self {
        let this = AllowStd {
            inner,
            read_proxy: Arc::default(),
            write_proxy: Arc::default(),
            bytes_written: Arc::new(AtomicU64::new(0)),
        };
        this.set_read_waker(waker);
        this
    }

    fn set_read_waker(&self, waker: &Waker) {
        self.read_proxy.read_waker.register(waker);
        self.write_proxy.read_waker.register(waker);
    }

    fn set_write_waker(&self, waker: &Waker) {
        self.read_proxy.write_waker.register(waker);
        self.write_proxy.write_waker.register(waker);
    }
}

impl std::io::Read for AllowStd {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let waker = waker_ref(&self.read_proxy);
        let mut cx = Context::from_waker(&waker);
        let mut read_buf = ReadBuf::new(buf);
        match Pin::new(&mut self.inner).poll_read(&mut cx, &mut read_buf) {
            Poll::Ready(Ok(())) => Ok(read_buf.filled().len()),
            Poll::Ready(Err(err)) => Err(err),
            Poll::Pending => Err(std::io::ErrorKind::WouldBlock.into()),
        }
    }
}

impl std::io::Write for AllowStd {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let waker = waker_ref(&self.write_proxy);
        let mut cx = Context::from_waker(&waker);
        match Pin::new(&mut self.inner).poll_write(&mut cx, buf) {
            Poll::Ready(Ok(written)) => {
                self.bytes_written
                    .fetch_add(written as u64, Ordering::SeqCst);
                Ok(written)
            }
            Poll::Ready(Err(err)) => Err(err),
            Poll::Pending => Err(std::io::ErrorKind::WouldBlock.into()),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let waker = waker_ref(&self.write_proxy);
        let mut cx = Context::from_waker(&waker);
        match Pin::new(&mut self.inner).poll_flush(&mut cx) {
            Poll::Ready(result) => result,
            Poll::Pending => Err(std::io::ErrorKind::WouldBlock.into()),
        }
    }
}

struct WsShared {
    inner: WebSocket<AllowStd>,
    ready: bool,
    closing: bool,
    ended: bool,
}

/// Cloneable handle to one WebSocket: `Stream` for the reader task,
/// `Sink` for the writer task, `set_limits` for admission changes.
#[derive(Clone)]
struct AsyncWs {
    shared: Arc<std::sync::Mutex<WsShared>>,
    /// Socket write progress, shared with the `AllowStd`
    /// inside the tungstenite stream (see `WRITE_STALL_TIMEOUT`).
    bytes_written: Arc<AtomicU64>,
}

impl AsyncWs {
    fn lock(&self) -> std::sync::MutexGuard<'_, WsShared> {
        self.shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Raise to the admitted 100 MiB config, or lower back to the
    /// pre-auth cap when admission is lost. Bytes already buffered
    /// from a pipelined frame are judged by the new config on the
    /// next read, which is exactly the admission boundary.
    fn set_limits(&self, admitted: bool) {
        let config = if admitted {
            websocket_config()
        } else {
            pre_auth_websocket_config()
        };
        self.lock().inner.set_config(|current| *current = config);
    }
}

fn cvt<T>(result: Result<T, WsError>) -> Poll<Result<T, WsError>> {
    match result {
        Ok(value) => Poll::Ready(Ok(value)),
        Err(WsError::Io(err)) if err.kind() == std::io::ErrorKind::WouldBlock => Poll::Pending,
        Err(err) => Poll::Ready(Err(err)),
    }
}

impl futures_util::Stream for AsyncWs {
    type Item = Result<Message, WsError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut shared = self.lock();
        if shared.ended {
            return Poll::Ready(None);
        }
        shared.inner.get_mut().set_read_waker(cx.waker());
        match cvt(shared.inner.read()) {
            Poll::Ready(Ok(message)) => Poll::Ready(Some(Ok(message))),
            Poll::Ready(Err(WsError::ConnectionClosed | WsError::AlreadyClosed)) => {
                shared.ended = true;
                Poll::Ready(None)
            }
            Poll::Ready(Err(err)) => {
                shared.ended = true;
                Poll::Ready(Some(Err(err)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl futures_util::Sink<Message> for AsyncWs {
    type Error = WsError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
        let mut shared = self.lock();
        if shared.ready {
            return Poll::Ready(Ok(()));
        }
        shared.inner.get_mut().set_write_waker(cx.waker());
        match cvt(shared.inner.flush()) {
            Poll::Ready(result) => {
                shared.ready = true;
                Poll::Ready(result)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), WsError> {
        let mut shared = self.lock();
        match shared.inner.write(item) {
            Ok(()) => {
                shared.ready = true;
                Ok(())
            }
            // Accepted and queued by tungstenite; `poll_ready`
            // flushes the blockage.
            Err(WsError::Io(err)) if err.kind() == std::io::ErrorKind::WouldBlock => {
                shared.ready = false;
                Ok(())
            }
            Err(err) => {
                shared.ready = true;
                Err(err)
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
        let mut shared = self.lock();
        shared.inner.get_mut().set_write_waker(cx.waker());
        match cvt(shared.inner.flush()) {
            Poll::Ready(result) => {
                shared.ready = true;
                // Flushing a just-closed connection is completion.
                Poll::Ready(match result {
                    Err(WsError::ConnectionClosed) => Ok(()),
                    other => other,
                })
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
        let mut shared = self.lock();
        shared.ready = true;
        shared.inner.get_mut().set_write_waker(cx.waker());
        let result = if shared.closing {
            shared.inner.flush()
        } else {
            shared.inner.close(None)
        };
        match result {
            Ok(()) | Err(WsError::ConnectionClosed) => Poll::Ready(Ok(())),
            Err(WsError::Io(err)) if err.kind() == std::io::ErrorKind::WouldBlock => {
                shared.closing = true;
                Poll::Pending
            }
            Err(err) => Poll::Ready(Err(err)),
        }
    }
}

/// Server handshake future over `AllowStd`, mirroring
/// tokio-tungstenite's: an interrupted (would-block) handshake is
/// resumed on the next poll with the new waker registered.
struct AcceptWs<F>
where
    F: Callback,
{
    state: AcceptState<F>,
}

enum AcceptState<F>
where
    F: Callback,
{
    Start(Option<(TcpStream, F, WebSocketConfig)>),
    Mid(Option<MidHandshake<ServerHandshake<AllowStd, F>>>),
    Done,
}

fn accept_ws_with_config<F>(stream: TcpStream, callback: F, config: WebSocketConfig) -> AcceptWs<F>
where
    F: FnOnce(&Request, Response) -> Result<Response, ErrorResponse>,
{
    AcceptWs {
        state: AcceptState::Start(Some((stream, callback, config))),
    }
}

// No self-referential state: the handshake machine owns its stream.
impl<F> Unpin for AcceptWs<F> where F: Callback {}

impl<F> Future for AcceptWs<F>
where
    F: Callback,
{
    type Output = Result<AsyncWs, WsError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let result = match &mut this.state {
            AcceptState::Start(start) => {
                let (stream, callback, config) = start.take().expect("polled after completion");
                let allow = AllowStd::new(stream, cx.waker());
                tokio_tungstenite::tungstenite::accept_hdr_with_config(
                    allow,
                    callback,
                    Some(config),
                )
            }
            AcceptState::Mid(mid) => {
                let mut mid = mid.take().expect("polled after completion");
                mid.get_mut().get_mut().set_read_waker(cx.waker());
                mid.handshake()
            }
            AcceptState::Done => panic!("polled after completion"),
        };
        match result {
            Ok(inner) => {
                this.state = AcceptState::Done;
                let bytes_written = inner.get_ref().bytes_written.clone();
                Poll::Ready(Ok(AsyncWs {
                    shared: Arc::new(std::sync::Mutex::new(WsShared {
                        inner,
                        ready: true,
                        closing: false,
                        ended: false,
                    })),
                    bytes_written,
                }))
            }
            Err(HandshakeError::Interrupted(mid)) => {
                this.state = AcceptState::Mid(Some(mid));
                Poll::Pending
            }
            Err(HandshakeError::Failure(err)) => {
                this.state = AcceptState::Done;
                Poll::Ready(Err(err))
            }
        }
    }
}

/// Typed daemon construction/startup/serve failure: the
/// process exit is decided by the variant, never by sniffing
/// an `io::ErrorKind` -- a bind-policy refusal and an OS
/// `EACCES` on a privileged port are both `PermissionDenied`
/// as kinds, but the policy refusal is invalid config
/// (exit 2, docs/cli.md) and the OS failure is generic
/// (exit 1). Likewise a corrupt persisted server identity
/// (`Core(InvalidConfig)`, exit 2) must not flatten into the
/// same bucket as an unwritable home (`Core(Io)` / `Io`,
/// exit 1).
#[derive(Debug)]
pub enum DaemonStartupError {
    /// Invalid operator configuration (e.g. a non-UTF-8
    /// password environment variable): exit 2.
    Config(String),
    /// Fail-closed bind policy refusal (non-loopback without
    /// auth, or without anything a remote client could
    /// authenticate with): exit 2.
    Policy(String),
    /// Core failure, carrying its own taxonomy
    /// (`AgentsError::cli_exit_code`): a corrupt `server-id`
    /// is `InvalidConfig` (2), an unwritable home is `Io` (1).
    Core(agents_core::AgentsError),
    /// OS / I/O failure (bind `EACCES`, address in use,
    /// credential write, accept/serve I/O): exit 1.
    Io(std::io::Error),
}

impl DaemonStartupError {
    /// Process exit for this failure (docs/cli.md matrix).
    pub fn exit_code(&self) -> i32 {
        match self {
            DaemonStartupError::Config(_) | DaemonStartupError::Policy(_) => 2,
            DaemonStartupError::Core(error) => error.cli_exit_code(),
            DaemonStartupError::Io(_) => 1,
        }
    }
}

impl std::fmt::Display for DaemonStartupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DaemonStartupError::Config(message) | DaemonStartupError::Policy(message) => {
                write!(f, "{message}")
            }
            DaemonStartupError::Core(error) => write!(f, "{error}"),
            DaemonStartupError::Io(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for DaemonStartupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            DaemonStartupError::Core(error) => Some(error),
            DaemonStartupError::Io(error) => Some(error),
            DaemonStartupError::Config(_) | DaemonStartupError::Policy(_) => None,
        }
    }
}

impl From<std::io::Error> for DaemonStartupError {
    fn from(error: std::io::Error) -> Self {
        DaemonStartupError::Io(error)
    }
}

impl From<agents_core::AgentsError> for DaemonStartupError {
    fn from(error: agents_core::AgentsError) -> Self {
        DaemonStartupError::Core(error)
    }
}

/// Daemon configuration (CLI flags / env).
#[derive(Clone)]
pub struct DaemonConfig {
    pub host: String,
    pub port: u16,
    pub server_id: String,
    /// Require admission auth. Default true; disabling is the explicit
    /// unsafe opt-in (`--unsafe-disable-auth`) and loopback-only.
    pub auth_required: bool,
    /// Password supplied via `--password-env` (managed-by-env semantics).
    /// `None` falls back to `AGENTS_CORE_PASSWORD`, then
    /// legacy `PASEO_PASSWORD`, then `AGENTS_DAEMON_PASSWORD`,
    /// then the persisted hash.
    pub password: Option<String>,
    /// Skills source dir override (embedders/tests). Default:
    /// `$AGENTS_SKILLS_SOURCE` or `<core-home>/skills-source`.
    pub skills_source: Option<std::path::PathBuf>,
    /// User home for skill install roots. Default: `$HOME`.
    pub skills_user_home: Option<std::path::PathBuf>,
    /// Host-header allowlist override (`true | string[]` JSON, Vite
    /// semantics). Merged with `daemon.hostnames` from config.json
    /// and `PASEO_HOSTNAMES` at serve time; `true` anywhere wins.
    pub hostnames: Option<Value>,
    /// Browser-origin allowlist override. Merged with
    /// `daemon.cors.allowedOrigins` and `PASEO_CORS_ORIGINS`.
    pub allowed_origins: Option<Vec<String>>,
    /// Plugin initialize timeout override (embedders/tests).
    /// Default: the plugin manager's 10s.
    pub plugin_initialize_timeout: Option<Duration>,
}

impl std::fmt::Debug for DaemonConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("server_id", &self.server_id)
            .field("auth_required", &self.auth_required)
            .field("password", &self.password.as_ref().map(|_| "[redacted]"))
            .field("skills_source", &self.skills_source)
            .field("skills_user_home", &self.skills_user_home)
            .field("hostnames", &self.hostnames)
            .field("allowed_origins", &self.allowed_origins)
            .field("plugin_initialize_timeout", &self.plugin_initialize_timeout)
            .finish()
    }
}

impl Default for DaemonConfig {
    fn default() -> Self {
        DaemonConfig {
            host: "127.0.0.1".to_string(),
            port: 6767,
            server_id: String::new(),
            auth_required: true,
            password: None,
            skills_source: None,
            skills_user_home: None,
            hostnames: None,
            allowed_origins: None,
            plugin_initialize_timeout: None,
        }
    }
}

/// Plugin-startup gate for connection dispatch. The accept loop
/// (and the WebSocket handshake) run while configured plugins
/// start, so a slow git resolve (300s per git command) blocks
/// neither accepting nor shutdown; but a connection's RPC
/// dispatch waits for `Open`, so `plugin.list` and every other
/// plugin-dependent surface never transiently omit a configured
/// plugin that is still starting — the same readiness the old
/// start-before-accept order gave, without holding the listener
/// hostage. `Closed` is shutdown (or the sender dropping with
/// the serve future): gated connections return without
/// registering a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartupGate {
    Starting,
    Open,
    Closed,
}

/// RAII cleanup for one `serve` run. Normal shutdown performs
/// the full ordered teardown and disarms the guard; if the
/// serve future is aborted or dropped instead (embedder
/// cancellation, task abort, panic), dropping the guard still
/// aborts the spawned fan-out/revalidation/plugin-startup
/// tasks, evicts every registered session (ending its
/// authority and aborting its long RPCs; connection tasks
/// themselves abort with the serve future's `JoinSet`, and
/// their writer tasks end once the drained registry and
/// evicted channels drop the last outbound senders), removes
/// the local credential and discovery record, and spawns the
/// plugin/host-link shutdown that cannot run synchronously in
/// `Drop`. The core is deliberately not stopped: it outlives
/// one serve run and an embedder may serve again.
struct ServeGuard {
    auth: Arc<AuthManager>,
    home: std::path::PathBuf,
    registry: SessionRegistry,
    plugins: Arc<agents_plugins::PluginManager>,
    host_links: Arc<crate::host_link::HostLinkManager>,
    tasks: Vec<tokio::task::AbortHandle>,
    runtime: Option<tokio::runtime::Handle>,
    armed: bool,
}

impl ServeGuard {
    fn new(
        auth: Arc<AuthManager>,
        home: std::path::PathBuf,
        registry: SessionRegistry,
        plugins: Arc<agents_plugins::PluginManager>,
        host_links: Arc<crate::host_link::HostLinkManager>,
    ) -> Self {
        ServeGuard {
            auth,
            home,
            registry,
            plugins,
            host_links,
            tasks: Vec::new(),
            runtime: tokio::runtime::Handle::try_current().ok(),
            armed: true,
        }
    }

    fn track(&mut self, task: tokio::task::AbortHandle) {
        self.tasks.push(task);
    }

    /// Normal shutdown already did the ordered teardown.
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ServeGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        for task in self.tasks.drain(..) {
            task.abort();
        }
        // Evict what can be locked synchronously; anything
        // contended (or a contended registry) is evicted by
        // the spawned cleanup below.
        let mut pending: Vec<Arc<Mutex<SessionState>>> = Vec::new();
        if let Ok(mut conns) = self.registry.try_lock() {
            for (_, handle) in conns.drain() {
                crate::rpc::try_evict_session_state(&handle.session, &mut pending);
            }
        }
        self.auth.remove_local_credential();
        crate::discovery::remove_discovery_if_own(&self.home);
        let Some(runtime) = self
            .runtime
            .take()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            // No runtime to spawn the async remainder on:
            // the synchronous cleanup above is all that can
            // run. Plugins/host links keep their per-process
            // kill-on-drop/EOF behavior.
            return;
        };
        let plugins = self.plugins.clone();
        let host_links = self.host_links.clone();
        let registry = self.registry.clone();
        runtime.spawn(async move {
            // Drain again: a connection that registered
            // between the synchronous drain above and the
            // serve future finishing its drop (its task abort
            // is only delivered once this runtime polls it,
            // after which it cannot register) would otherwise
            // leak its registry entry and writer task.
            let sessions: Vec<_> = {
                let mut conns = registry.lock().await;
                conns.drain().map(|(_, handle)| handle.session).collect()
            };
            pending.extend(sessions);
            for session in &pending {
                let _ = crate::rpc::evict_session_state(session).await;
            }
            // Same per-phase deadlines as normal shutdown.
            let _ = tokio::time::timeout(Duration::from_secs(15), plugins.shutdown_all()).await;
            let _ =
                tokio::time::timeout(Duration::from_secs(15), host_links.disconnect_all()).await;
        });
    }
}

/// The daemon: a `TcpListener` plus an `AgentsCore`, serving WebSocket
/// clients until shutdown.
pub struct Daemon {
    core: AgentsCore,
    config: DaemonConfig,
    auth: Arc<AuthManager>,
    server_id: String,
}

impl Daemon {
    /// Fallible construction: a corrupt/unreadable persisted
    /// server identity is an error, never a silently rotated
    /// fresh UUID (peers pin this identity; rotating it per run
    /// breaks pinning and looks like a different host).
    pub fn try_new(core: AgentsCore, config: DaemonConfig) -> Result<Self, DaemonStartupError> {
        let home = core.home().clone();
        let auth = Arc::new(match &config.password {
            Some(password) => AuthManager::new(home.clone(), Some(password.clone())),
            // Non-UTF-8 password env fails construction (and so
            // daemon start) instead of serving with no password.
            None => AuthManager::from_env(home.clone()).map_err(DaemonStartupError::Config)?,
        });
        // Empty server_id means persistent identity from the core home.
        let server_id = if config.server_id.is_empty() {
            // Typed: corrupt identity is InvalidConfig
            // (exit 2), unwritable home is Io (exit 1).
            agents_core::load_or_create_server_id(&home)?
        } else {
            config.server_id.clone()
        };
        Ok(Daemon {
            core,
            config,
            auth,
            server_id,
        })
    }

    /// Infallible wrapper for embedders/tests with a known-good
    /// home; panics on a corrupt persisted identity rather than
    /// rotating it. Prefer [`Daemon::try_new`].
    pub fn new(core: AgentsCore, config: DaemonConfig) -> Self {
        Self::try_new(core, config).expect("daemon identity must load; use Daemon::try_new")
    }

    pub fn server_id(&self) -> &str {
        &self.server_id
    }

    pub fn core(&self) -> &AgentsCore {
        &self.core
    }

    pub fn auth(&self) -> &Arc<AuthManager> {
        &self.auth
    }

    /// This run's local credential (after `bind`), for embedders/tests.
    /// Never log it.
    pub fn local_credential(&self) -> Option<String> {
        self.auth.local_credential()
    }

    /// Undo `bind`'s on-disk effects when startup fails after a
    /// successful bind but before `serve`: remove the local
    /// credential and this run's discovery record so nothing
    /// points at a port that will never serve.
    pub fn abort_bound_start(&self) {
        self.auth.remove_local_credential();
        crate::discovery::remove_discovery_if_own(self.core.home());
    }

    /// Bind the listener, enforcing the bind policy and writing the
    /// local-credential file. The caller picks the port (`0` = ephemeral,
    /// used by tests); `listener.local_addr()` reports the bound port.
    pub async fn bind(&self) -> Result<TcpListener, DaemonStartupError> {
        // Pre-bind check on the configured host string: a plainly
        // non-loopback host fails before any socket exists.
        let mut warned_non_loopback = false;
        if !is_loopback_host(&self.config.host) {
            self.enforce_non_loopback_policy(&self.config.host)?;
            warned_non_loopback = true;
        }
        let listener = TcpListener::bind((self.config.host.as_str(), self.config.port)).await?;
        // Authoritative check on the address actually bound. A hostname
        // that merely *looks* loopback (`*.localhost`) can resolve to a
        // non-loopback address via /etc/hosts or DNS; the string check
        // above must not be the only gate for `--unsafe-disable-auth`
        // or the fail-closed non-loopback policy. Dropping the listener
        // on error closes the socket before anything is served.
        let bound = listener.local_addr()?;
        if !is_loopback_ip(bound.ip()) && !warned_non_loopback {
            self.enforce_non_loopback_policy(&format!(
                "{} (resolved to {bound})",
                self.config.host
            ))?;
        }
        // Fresh local credential every run, mode 0600 (see auth.rs).
        self.auth
            .write_local_credential()
            .map_err(|e| DaemonStartupError::Io(std::io::Error::other(e.to_string())))?;
        // Record the actually-bound address so routed CLI
        // commands find this daemon even on --port 0 / overrides
        // that appear nowhere in config.
        if let Err(e) = crate::discovery::write_discovery(self.core.home(), bound, &self.server_id)
        {
            eprintln!("daemon: warning: could not write discovery file: {e}");
        }
        Ok(listener)
    }

    /// Enforce the bind policy against an actually-bound address
    /// (post-bind in `bind`, or an embedder-supplied listener in
    /// `serve`). IPv4-mapped IPv6 loopback counts as loopback.
    fn enforce_bound_addr(&self, addr: SocketAddr, label: &str) -> Result<(), DaemonStartupError> {
        if is_loopback_ip(addr.ip()) {
            return Ok(());
        }
        self.enforce_non_loopback_policy(label)
    }

    /// Fail-closed policy for a non-loopback bind, however it was
    /// detected (host string or bound address): auth must be enabled
    /// and a remote client must have something to authenticate with.
    fn enforce_non_loopback_policy(&self, label: &str) -> Result<(), DaemonStartupError> {
        if !self.config.auth_required {
            return Err(DaemonStartupError::Policy(format!(
                "refusing non-loopback bind {label} with auth disabled: \
                 --unsafe-disable-auth is loopback-only"
            )));
        }
        if !self.auth.password_configured() && !self.auth.has_live_credential() {
            return Err(DaemonStartupError::Policy(format!(
                "refusing non-loopback bind {label}: no password configured and no \
                 live credential principal exists, so no remote client could \
                 authenticate. Set AGENTS_CORE_PASSWORD or pair a device first \
                 (`agents daemon pair`)."
            )));
        }
        eprintln!(
            "agents-daemon: WARNING binding non-loopback {label} over plaintext ws:// — \
             credentials and agent traffic are not encrypted on this socket. \
             Put it behind TLS/a tunnel or use the relay for remote access."
        );
        Ok(())
    }

    /// Snapshot the Host/Origin handshake policy from config.json,
    /// env, and embedder overrides. Taken once at serve time;
    /// changing it requires a restart (docs/data-model.md: env and
    /// startup fields are launch snapshots).
    async fn handshake_policy(&self) -> HandshakePolicy {
        let file = match self.core.load_daemon_config_async().await {
            Ok(file) => file,
            Err(e) => {
                // Explicit degraded mode, never silent: config
                // hostnames/origins are ignored this serve.
                eprintln!(
                    "error: daemon config could not be loaded: {e}; \
                     handshake host/origin policy uses env/defaults only"
                );
                Default::default()
            }
        };
        let file_hostnames = file
            .daemon
            .hostnames
            .as_ref()
            .map(HostnamesConfig::from_json)
            .unwrap_or(HostnamesConfig::Undefined);
        let env_hostnames =
            parse_hostnames_env(agents_config::env_alias::var("HOSTNAMES").as_deref());
        let override_hostnames = self
            .config
            .hostnames
            .as_ref()
            .map(HostnamesConfig::from_json)
            .unwrap_or(HostnamesConfig::Undefined);
        let hostnames = merge_hostnames(&[file_hostnames, env_hostnames, override_hostnames]);
        let mut allowed_origins: Vec<String> = Vec::new();
        let mut seen_origins: std::collections::HashSet<String> = Default::default();
        let mut push_origins = |entries: &[String]| {
            for entry in entries {
                if allowed_origins.len() >= 256 {
                    break;
                }
                if let Some(normalized) = normalize_allowed_origin(entry) {
                    if seen_origins.insert(normalized.clone()) {
                        allowed_origins.push(normalized);
                    }
                }
            }
        };
        if let Some(cors) = &file.daemon.cors {
            push_origins(&cors.allowed_origins);
        }
        if let Some(raw) = agents_config::env_alias::var("CORS_ORIGINS") {
            let entries: Vec<String> = raw.split(',').map(str::to_string).collect();
            push_origins(&entries);
        }
        if let Some(entries) = &self.config.allowed_origins {
            push_origins(entries);
        }
        HandshakePolicy {
            hostnames,
            allowed_origins,
            auth_required: self.config.auth_required,
        }
    }

    /// Serve `listener` until `shutdown` fires, then close sockets,
    /// remove the local credential, and stop the core.
    pub async fn serve(
        &self,
        listener: TcpListener,
        mut shutdown: oneshot::Receiver<()>,
    ) -> Result<(), DaemonStartupError> {
        // An embedder-supplied listener bypasses `bind`, so enforce
        // the same policy on its actual address before serving.
        let bound = listener.local_addr()?;
        self.enforce_bound_addr(bound, &bound.to_string())?;
        if self.auth.local_credential().is_none() {
            // Embedder supplied its own listener without bind():
            // same contract as bind — a credential write failure
            // is fatal, never serve with no local credential
            // file for routed CLI commands to find.
            self.auth
                .write_local_credential()
                .map_err(|e| DaemonStartupError::Io(std::io::Error::other(e.to_string())))?;
        }
        if let Err(e) = crate::discovery::write_discovery(self.core.home(), bound, &self.server_id)
        {
            eprintln!("daemon: warning: could not write discovery file: {e}");
        }
        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
        let mut plugin_manager = agents_plugins::PluginManager::new(
            Some(Arc::new(DaemonPluginHost {
                core: self.core.clone(),
                server_id: self.server_id.clone(),
                registry: registry.clone(),
                notifications: Mutex::new(NotificationState::default()),
                agent_list_byte_budget: MAX_HOST_AGENT_LIST_BYTES,
                #[cfg(test)]
                notification_entered: std::sync::atomic::AtomicUsize::new(0),
            })),
            Some(self.core.home().clone()),
        );
        if let Some(timeout) = self.config.plugin_initialize_timeout {
            plugin_manager.initialize_timeout = timeout;
        }
        let plugins = Arc::new(plugin_manager);
        let hosts = Arc::new(agents_core::HostRegistry::new(self.core.home()));
        let host_links = Arc::new(crate::host_link::HostLinkManager::new(
            hosts.clone(),
            self.server_id.clone(),
        ));
        // Armed from here: aborting/dropping the serve future
        // at any later await (plugin startup, handshake-policy
        // load, accept loop, shutdown teardown) still cleans
        // up tasks, sessions, credential, and discovery.
        let mut guard = ServeGuard::new(
            self.auth.clone(),
            self.core.home().clone(),
            registry.clone(),
            plugins.clone(),
            host_links.clone(),
        );
        // Configured plugins start concurrently (bounded, see
        // `start_configured_plugins`) in a tracked task, not
        // inline: a git-source resolve can take 300s per git
        // command per plugin, and that must block neither the
        // accept loop nor shutdown. Connection dispatch waits
        // on the gate (see `StartupGate`); the accept loop
        // opens it when the startup task settles.
        let (gate_tx, gate_rx) = watch::channel(StartupGate::Starting);
        let startup_core = self.core.clone();
        let startup_plugins = plugins.clone();
        let mut startup = tokio::spawn(async move {
            start_configured_plugins(startup_core, startup_plugins).await;
        });
        guard.track(startup.abort_handle());
        let skills = Arc::new(skills_controller(&self.core, &self.config));
        {
            let skills = skills.clone();
            tokio::task::spawn_blocking(move || match skills.auto_update() {
                Ok(snap) => eprintln!(
                    "daemon: skills auto-update: {} ({} installed)",
                    snap.state,
                    snap.installed.len()
                ),
                Err(e) => eprintln!("daemon: skills auto-update failed: {e}"),
            });
        }
        let ctx = RpcContext {
            core: self.core.clone(),
            server_id: self.server_id.clone(),
            hostname: hostname(),
            auth: self.auth.clone(),
            auth_required: self.config.auth_required,
            registry: registry.clone(),
            plugins: plugins.clone(),
            skills,
            hosts: hosts.clone(),
            host_links: host_links.clone(),
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(tokio::sync::Mutex::new(())),
            eviction_lock: Arc::new(tokio::sync::Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: crate::rpc::GlobalOutbound::new(
                crate::rpc::MAX_GLOBAL_OUTBOUND_QUEUED_BYTES,
            ),
            // The process-wide parse account, shared with
            // host-link and plugin readers so JSON expansion
            // is bounded in total, not per surface.
            global_inbound: agents_core::parse_budget::shared_parse_budget(),
            #[cfg(test)]
            commit_counters: Default::default(),
        };

        // One fan-out task: core events -> admitted, subscribed sockets.
        let fanout_core = self.core.clone();
        let fanout_registry = registry.clone();
        let fanout_plugins = plugins.clone();
        let fanout = tokio::spawn(async move {
            fanout_loop(fanout_core, fanout_registry, fanout_plugins).await;
        });
        guard.track(fanout.abort_handle());
        // External revocation (CLI) writes the auth store directly;
        // poll once a second and evict live sessions it revoked.
        let revalidate_ctx = ctx.clone();
        let revalidate = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                evict_revoked_sessions(&revalidate_ctx).await;
            }
        });
        guard.track(revalidate.abort_handle());

        let handshake = Arc::new(self.handshake_policy().await);
        let connection_slots = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
        // Per-IP pre-auth cap: one source may hold at most
        // MAX_PREAUTH_PER_IP unauthenticated sockets; the slot
        // releases when the session authenticates.
        let pre_auth = crate::rpc::PreAuthLimiter::new(crate::rpc::MAX_PREAUTH_PER_IP);
        // Cap refusals are unauthenticated-peer-driven; log
        // them coalesced, not one line per refused connect.
        let mut cap_log = CoalescedLog::new(Duration::from_secs(60));
        let mut conns = tokio::task::JoinSet::new();
        let mut startup_settled = false;
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                // Plugin startup settled (or panicked: serve
                // without the plugins that did not start,
                // never wedge dispatch behind a dead task):
                // open the dispatch gate for gated and future
                // connections.
                done = &mut startup, if !startup_settled => {
                    startup_settled = true;
                    if let Err(e) = done {
                        eprintln!("daemon: plugin startup task failed: {e}");
                    }
                    let _ = gate_tx.send(StartupGate::Open);
                }
                Some(done) = conns.join_next(), if !conns.is_empty() => {
                    if let Err(e) = done {
                        eprintln!("daemon: connection task failed: {e}");
                    }
                }
                accepted = listener.accept() => {
                    let (stream, addr) = match accepted {
                        Ok(pair) => pair,
                        Err(e) => {
                            eprintln!("daemon: accept error: {e}");
                            // Back off so EMFILE-style failures do
                            // not spin the accept loop.
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    };
                    let pre_auth_guard = match pre_auth.try_acquire(addr.ip()) {
                        Some(guard) => guard,
                        None => {
                            if let Some(suppressed) =
                                cap_log.check(std::time::Instant::now())
                            {
                                eprintln!(
                                    "daemon: pre-auth cap {} per IP reached; refusing {addr} ({suppressed} similar refusals suppressed)",
                                    crate::rpc::MAX_PREAUTH_PER_IP
                                );
                            }
                            drop(stream);
                            continue;
                        }
                    };
                    let permit = match connection_slots.clone().try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => {
                            if let Some(suppressed) =
                                cap_log.check(std::time::Instant::now())
                            {
                                if suppressed > 0 {
                                    eprintln!(
                                        "daemon: connection cap {MAX_CONNECTIONS} reached; refusing {addr} ({suppressed} similar refusals suppressed)"
                                    );
                                } else {
                                    eprintln!(
                                        "daemon: connection cap {MAX_CONNECTIONS} reached; refusing {addr}"
                                    );
                                }
                            }
                            drop(stream);
                            continue;
                        }
                    };
                    let ctx = ctx.clone();
                    let registry = registry.clone();
                    let handshake = handshake.clone();
                    let gate = gate_rx.clone();
                    conns.spawn(async move {
                        let _permit = permit;
                        if let Err(e) = serve_connection(
                            stream,
                            addr,
                            ctx,
                            registry,
                            handshake,
                            gate,
                            pre_auth_guard,
                        )
                        .await
                        {
                            eprintln!("daemon: connection {addr} ended with error: {e}");
                        }
                    });
                }
            }
        }

        // Shutdown: stop accepting, close every live socket, remove the
        // local credential, then stop the core. Connection tasks end when
        // their senders drop. Closing the gate first means a
        // connection still gated on plugin startup returns
        // without registering, instead of racing the eviction
        // below when startup settles mid-teardown.
        let _ = gate_tx.send(StartupGate::Closed);
        {
            // Evict every session (channels are registry
            // entries too) so detached long RPCs abort instead
            // of mutating during/after core stop.
            let sessions: Vec<_> = {
                let mut conns = registry.lock().await;
                conns.drain().map(|(_, handle)| handle.session).collect()
            };
            for session in &sessions {
                let _ = crate::rpc::evict_session_state(session).await;
            }
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
        // A connection that registered after the eviction
        // snapshot above (handshake/gate completing during
        // teardown) was aborted with the rest, but its
        // registry entry would leak its outbound sender and
        // writer task; drain and evict whatever is left.
        let late: Vec<_> = {
            let mut conns = registry.lock().await;
            conns.drain().map(|(_, handle)| handle.session).collect()
        };
        for session in &late {
            let _ = crate::rpc::evict_session_state(session).await;
        }
        fanout.abort();
        let _ = fanout.await;
        revalidate.abort();
        let _ = revalidate.await;
        // Plugin startup may still be running (shutdown during
        // a slow git resolve / initialize): abort it and wait
        // for the abort to land before `shutdown_all`, so no
        // start can race the plugin teardown. Aborting cancels
        // the async start; a `spawn_blocking` git resolve
        // already running cannot be killed and finishes
        // detached (bounded by the 300s git timeout), but its
        // plugin is never started afterwards.
        if !startup_settled {
            startup.abort();
            if tokio::time::timeout(Duration::from_secs(15), &mut startup)
                .await
                .is_err()
            {
                eprintln!("daemon: plugin startup abort timed out during shutdown; abandoning");
            }
        }
        self.auth.remove_local_credential();
        crate::discovery::remove_discovery_if_own(self.core.home());
        // Per-phase shutdown deadlines: one wedged plugin/host
        // link/core stop must not hang daemon shutdown forever.
        if tokio::time::timeout(Duration::from_secs(15), plugins.shutdown_all())
            .await
            .is_err()
        {
            eprintln!("daemon: plugin shutdown timed out during shutdown; abandoning");
        }
        if tokio::time::timeout(Duration::from_secs(15), host_links.disconnect_all())
            .await
            .is_err()
        {
            eprintln!("daemon: host-link disconnect timed out during shutdown; abandoning");
        }
        // A timed-out stop drops the stop future mid-teardown:
        // the core stays `Stopping` (not stopped), and a later
        // `stop`/`start` would resume the teardown. Shutdown
        // abandons it here only because the process is exiting.
        if tokio::time::timeout(Duration::from_secs(30), self.core.stop())
            .await
            .is_err()
        {
            eprintln!("daemon: core stop timed out during shutdown; abandoning");
        }
        // Ordered teardown complete; the guard's drop cleanup
        // is only for abort/drop/panic paths.
        guard.disarm();
        Ok(())
    }
}

fn hostname() -> String {
    std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string())
}

/// Max core events drained into one fan-out batch (see
/// `fanout_loop`); the rest of a burst is handled next iteration.
const MAX_FANOUT_BATCH: usize = 128;

/// Cap on the fan-out background cache (see
/// [`FanoutBackgroundCache`]); at the cap the whole cache
/// clears rather than evicting entry by entry.
const MAX_FANOUT_BACKGROUND_CACHE: usize = 1024;

/// `agent_id -> background` cache for fan-out gating. An
/// agent's background flag is fixed at creation, so a cached
/// value stays true for the agent's whole life; the only
/// invalidation is `AgentRemoved` (evict, so a recreated id
/// re-snapshots instead of inheriting the old flag), a lagged
/// receiver (removals may have been dropped), and the cap
/// (clear-all, no per-entry bookkeeping). Without it every
/// stream/queue/subagent event paid a full `snapshot_async`
/// — registry lock plus a cloned record — just to answer
/// "is this agent background?" for `may_receive_events`.
struct FanoutBackgroundCache {
    entries: HashMap<String, bool>,
    cap: usize,
}

impl FanoutBackgroundCache {
    fn new() -> Self {
        Self::with_cap(MAX_FANOUT_BACKGROUND_CACHE)
    }

    fn with_cap(cap: usize) -> Self {
        FanoutBackgroundCache {
            entries: HashMap::new(),
            cap: cap.max(1),
        }
    }

    /// Record a background flag learned from a snapshot the
    /// fan-out already took (plugin hook / `agent.update`).
    fn observe(&mut self, agent_id: &str, background: bool) {
        if !self.entries.contains_key(agent_id) && self.entries.len() >= self.cap {
            self.entries.clear();
        }
        self.entries.insert(agent_id.to_string(), background);
    }

    /// Evict on `AgentRemoved`, returning the cached flag so
    /// the removal frame itself is gated by the removed
    /// agent's own visibility (a background agent's removal
    /// stays hidden from clients without the capability).
    fn evict(&mut self, agent_id: &str) -> Option<bool> {
        self.entries.remove(agent_id)
    }

    /// Cached flag without evicting, if one was learned.
    fn peek(&self, agent_id: &str) -> Option<bool> {
        self.entries.get(agent_id).copied()
    }

    fn clear(&mut self) {
        self.entries.clear();
    }

    /// Cached flag, or snapshot on a miss — and only on a
    /// miss. A snapshot that finds no agent answers `false`
    /// (the pre-cache behavior for a gone agent) but is not
    /// cached: the id may be recreated as a background agent,
    /// and a cached `false` would leak it to clients without
    /// the `background_agents` capability.
    async fn resolve<F, Fut>(&mut self, agent_id: &str, snapshot: F) -> bool
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Option<bool>>,
    {
        if let Some(background) = self.entries.get(agent_id) {
            return *background;
        }
        match snapshot().await {
            Some(background) => {
                self.observe(agent_id, background);
                background
            }
            None => false,
        }
    }
}

/// Invalidation frame for an `AgentState` event whose snapshot
/// raced a removal (or any other disappearance): the update is
/// not dropped silently — clients refetch authoritative state
/// (`agent.get` / list) instead of keeping a stale replica
/// row. Additive frame type; clients that do not know it
/// ignore it and keep the pre-existing behavior, and the
/// `agent.removed` that follows a real removal still lands.
fn agent_invalidated_message(agent_id: &str) -> Value {
    json!({
        "type": "agent.invalidated",
        "payload": { "agentId": agent_id, "invalidated": true },
    })
}

/// Queue fan-out payload when reading the queue failed: an
/// invalidation, never a synthesized empty snapshot. An
/// error (agent gone mid-event, store failure) is not proof
/// the queue cleared, and clients treating the synthesized
/// `messages: []` as real dropped held rows from their
/// replica. With a descriptor the real held/cursor ride
/// along; without one the cursor is null and `invalidated`
/// still tells clients to refetch rather than clear.
fn queue_error_payload(
    agent_id: &str,
    descriptor: Option<&agents_core::QueueSnapshotDescriptor>,
) -> Value {
    match descriptor {
        Some(descriptor) => queue_invalidated_json(descriptor),
        None => json!({
            "agentId": agent_id,
            "held": false,
            "messages": [],
            "cursor": null,
            "unchanged": false,
            "invalidated": true,
        }),
    }
}

/// Whether fan-out must snapshot the agent for this event.
/// A snapshot (registry lock + cloned record) is only paid
/// when someone can consume it: a plugin hook recipient
/// (enriched hook payload), or a potential client recipient
/// — for `AgentState` the `agent.update` payload *is* the
/// snapshot, and for `Attention` the snapshot only answers
/// the background-visibility flag, so a cached flag makes it
/// unnecessary. With neither, the event drops (or dispatches
/// a minimal hook payload) without touching the registry.
fn fanout_snapshot_needed(
    event: &CoreEvent,
    hook_recipient: bool,
    has_potential_recipient: bool,
    background_known: bool,
) -> bool {
    match event {
        CoreEvent::AgentState { .. } => hook_recipient || has_potential_recipient,
        CoreEvent::Attention { .. } => {
            hook_recipient || (has_potential_recipient && !background_known)
        }
        _ => false,
    }
}

/// Forward core events to admitted, subscribed connections. Every event
/// type is gated the same way (authenticated + `workspace.read` or
/// `hub.execute` + subscription match); unauthenticated sockets receive
/// nothing. A lagged receiver means events were dropped before
/// fan-out: every admitted socket is closed (1013) so clients
/// reconnect and resync, instead of silently missing rows and
/// believing their replica is current. The receiver then resumes
/// at the oldest retained event for newly admitted sockets.
async fn fanout_loop(
    core: AgentsCore,
    registry: SessionRegistry,
    plugins: Arc<agents_plugins::PluginManager>,
) {
    let mut rx = core.subscribe();
    let mut background_cache = FanoutBackgroundCache::new();
    loop {
        let first = match rx.recv().await {
            Ok(ev) => ev,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                // Dropped events may include an `AgentRemoved`
                // whose eviction the cache never saw.
                background_cache.clear();
                close_lagged_sockets(&registry, skipped).await;
                continue;
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
        };
        // Coalesce QueueChanged bursts: drain what is already
        // queued (no timer, no added latency) and keep only the
        // last QueueChanged per agent in the batch. Each carries
        // a whole snapshot built at fan-out time, so an earlier
        // one in the same batch is strictly stale — building and
        // sending it only burns the outbound budget. Other events
        // keep their order; the surviving QueueChanged keeps its
        // own position.
        let mut batch = vec![first];
        let mut lagged = None;
        // Cap one drained batch: a full 1024-event ring processed
        // as a single batch head-of-line blocks the next recv (and
        // lag handling) behind per-event snapshot/serialization
        // work for every socket. The remainder stays in the ring
        // for the next iteration, order unchanged.
        while batch.len() < MAX_FANOUT_BATCH {
            match rx.try_recv() {
                Ok(ev) => batch.push(ev),
                Err(tokio::sync::broadcast::error::TryRecvError::Lagged(skipped)) => {
                    // Events after this batch were dropped. The
                    // batch itself was received intact, so it is
                    // still delivered below; admitted sockets
                    // close right after it, forcing resync.
                    lagged = Some(skipped);
                    break;
                }
                Err(_) => break,
            }
        }
        for event in coalesce_queue_changed(batch) {
            let agent_id = event.agent_id().map(str::to_string);
            // `AgentRemoved` eviction happens even with no
            // recipients and no hook recipient: a recreated id
            // must not inherit the removed agent's cached
            // background flag.
            let evicted_background = match &event {
                CoreEvent::AgentRemoved { agent_id } => background_cache.evict(agent_id),
                _ => None,
            };
            // Potential recipients before any snapshot work:
            // sessions that could receive this event if the
            // agent is foreground (`may_receive_events` with
            // `background = false` is the superset — the flag
            // only ever restricts). Building a snapshot for an
            // event no admitted, subscribed session may receive
            // (and no plugin hook declares) is pure waste, so
            // with no potential recipient and no hook recipient
            // the snapshot is skipped entirely. The send loop
            // rechecks under each session lock, so an eviction
            // landing while the payload builds still cannot
            // deliver a frame under the old admission; a session
            // admitted after this snapshot of the registry
            // misses the event, as before.
            let handles: Vec<ConnHandle> = {
                let conns = registry.lock().await;
                conns.values().cloned().collect()
            };
            let mut potential: Vec<ConnHandle> = Vec::new();
            for handle in handles {
                let session = handle.session.lock().await;
                let allowed = match &agent_id {
                    Some(agent_id) => session.may_receive_events(agent_id, false),
                    None => session.may_receive_workspace_events(),
                };
                drop(session);
                if allowed {
                    potential.push(handle);
                }
            }
            let background_known = agent_id
                .as_deref()
                .is_some_and(|id| background_cache.peek(id).is_some());
            // Only ask the plugin manager when the answer can
            // change the decision (a snapshot already owed to a
            // client recipient needs no hook justification).
            let hook_recipient =
                if fanout_snapshot_needed(&event, false, !potential.is_empty(), background_known) {
                    false
                } else {
                    match &event {
                        CoreEvent::AgentState { .. } => {
                            plugins.has_hook_recipient("agent.state").await
                        }
                        CoreEvent::Attention { .. } => {
                            plugins.has_hook_recipient("agent.attention").await
                        }
                        _ => false,
                    }
                };
            let snapshot_needed = fanout_snapshot_needed(
                &event,
                hook_recipient,
                !potential.is_empty(),
                background_known,
            );
            // Lifecycle hooks for plugins that declared them and hold
            // the workspace.read grant. Queued on the plugin manager's
            // bounded hook worker (try_send, drop + log when full):
            // fan-out to clients never awaits a plugin hook.
            // Async snapshot: a wedged registry save must not
            // pin the fan-out worker (see `snapshot_async`).
            let mut hook_snapshot = if snapshot_needed {
                match &event {
                    CoreEvent::AgentState { agent_id } | CoreEvent::Attention { agent_id, .. } => {
                        core.snapshot_async(agent_id).await
                    }
                    _ => None,
                }
            } else {
                None
            };
            // Background flag already known without another
            // snapshot: from the hook snapshot just taken, the
            // cache, or the entry an `AgentRemoved` evicted.
            // `None` means resolve through the cache (snapshot
            // only on a miss) at gating time below — and only
            // when a potential recipient exists.
            let known_background: Option<bool> = match &event {
                CoreEvent::AgentState { agent_id } | CoreEvent::Attention { agent_id, .. } => {
                    match &hook_snapshot {
                        Some(snapshot) => {
                            let background = snapshot.record.background == Some(true);
                            background_cache.observe(agent_id, background);
                            Some(background)
                        }
                        // Snapshot taken and came back empty: the
                        // agent is gone (removal race). Gate by
                        // the cached flag when one was learned;
                        // unknown gates as background
                        // (conservative: only capability holders
                        // see the invalidation/attention for an
                        // agent whose visibility was never
                        // learned — a real removal still reaches
                        // everyone via `agent.removed`). Not
                        // cached, so a recreated id re-snapshots.
                        None if snapshot_needed => {
                            Some(background_cache.peek(agent_id).unwrap_or(true))
                        }
                        // No snapshot taken (no recipient/hook, or
                        // `Attention` with the flag cached): the
                        // cached flag, if any, is the answer.
                        None => background_cache.peek(agent_id),
                    }
                }
                CoreEvent::AgentRemoved { .. } => evicted_background,
                _ => None,
            };
            let hook = match &event {
                CoreEvent::AgentState { agent_id } => Some((
                    "agent.state",
                    plugin_hook_payload(agent_id, hook_snapshot.as_ref(), None),
                )),
                CoreEvent::AgentRemoved { agent_id } => {
                    Some(("agent.removed", plugin_hook_payload(agent_id, None, None)))
                }
                CoreEvent::Attention { agent_id, reason } => Some((
                    "agent.attention",
                    plugin_hook_payload(agent_id, hook_snapshot.as_ref(), Some(reason)),
                )),
                _ => None,
            };
            if let Some((name, payload)) = hook {
                plugins.dispatch_hook(name, payload);
            }
            if potential.is_empty() {
                continue;
            }
            let agent_background = match (agent_id.as_deref(), known_background) {
                (Some(_), Some(background)) => background,
                (Some(id), None) => {
                    background_cache
                        .resolve(id, || async {
                            core.snapshot_async(id)
                                .await
                                .map(|s| s.record.background == Some(true))
                        })
                        .await
                }
                (None, _) => false,
            };
            // Foreground (or workspace) events: the potential
            // set already is the recipient set — the send loop
            // rechecks each session under its lock. Only a
            // background agent needs the second filter pass.
            let recipients: Vec<ConnHandle> = if agent_background {
                let mut recipients = Vec::new();
                for handle in potential {
                    let session = handle.session.lock().await;
                    let allowed = match &agent_id {
                        Some(agent_id) => session.may_receive_events(agent_id, true),
                        None => session.may_receive_workspace_events(),
                    };
                    drop(session);
                    if allowed {
                        recipients.push(handle);
                    }
                }
                recipients
            } else {
                potential
            };
            if recipients.is_empty() {
                continue;
            }
            // Queue-track fan-out carries the whole snapshot plus
            // its cursor (docs/agent-lifecycle.md). Descriptor
            // first: an oversize (grandfathered) queue answers
            // an invalidation from cursor/held/cached bytes
            // alone, never cloning rows for a frame that would
            // overflow a connection's outbound budget and close
            // it. A read error answers an invalidation (see
            // `queue_error_payload`), never a synthesized
            // empty snapshot.
            let (queue_payload, queue_descriptor) = match &event {
                CoreEvent::QueueChanged { agent_id } => {
                    match core.queue_snapshot_descriptor(agent_id).await {
                        Ok(descriptor) if queue_snapshot_oversize(&descriptor) => {
                            (Some(queue_invalidated_json(&descriptor)), Some(descriptor))
                        }
                        Ok(descriptor) => match core.queue_snapshot(agent_id).await {
                            Ok(snapshot) => (
                                Some(queue_snapshot_json_bounded(&snapshot)),
                                Some(descriptor),
                            ),
                            Err(_) => (
                                Some(queue_error_payload(agent_id, Some(&descriptor))),
                                Some(descriptor),
                            ),
                        },
                        Err(_) => (Some(queue_error_payload(agent_id, None)), None),
                    }
                }
                _ => (None, None),
            };
            let message: Value = match &event {
                CoreEvent::AgentStream { agent_id, event } => json!({
                    "type": "agent.stream.update",
                    "payload": { "agentId": agent_id, "event": event },
                }),
                CoreEvent::AgentState { agent_id } => {
                    // Reuse the hook snapshot: `agent.update`
                    // previously paid a second `snapshot_async`
                    // for the same record in the same iteration.
                    match hook_snapshot.take() {
                        Some(snapshot) => json!({
                            "type": "agent.update",
                            "payload": { "agentId": agent_id, "agent": agent_json(&snapshot) },
                        }),
                        // Snapshot raced a removal: send an
                        // invalidation instead of dropping the
                        // update silently (see
                        // `agent_invalidated_message`).
                        None => agent_invalidated_message(agent_id),
                    }
                }
                CoreEvent::AgentRemoved { agent_id } => {
                    json!({ "type": "agent.removed", "payload": { "agentId": agent_id } })
                }
                CoreEvent::TimelineRetirement {
                    agent_id,
                    retire_from_seq,
                    seq,
                } => {
                    json!({
                        "type": "agent.timeline.rewind",
                        "payload": {
                            "agentId": agent_id,
                            "retireFromSeq": retire_from_seq,
                            "seq": seq,
                        },
                    })
                }
                CoreEvent::Attention { agent_id, reason } => {
                    json!({ "type": "agent.attention", "payload": { "agentId": agent_id, "reason": reason } })
                }
                CoreEvent::ProviderSubagent { agent_id, event } => {
                    json!({ "type": "agent.provider_subagent", "payload": { "agentId": agent_id, "event": event } })
                }
                CoreEvent::BackgroundWork { agent_id, items } => {
                    json!({ "type": "agent.background_work", "payload": { "agentId": agent_id, "items": items } })
                }
                CoreEvent::QueueChanged { .. } => json!({
                    "type": "agent.queue.changed",
                    "payload": queue_payload.unwrap_or(Value::Null),
                }),
                CoreEvent::WorkspaceGitStatus {
                    workspace_id,
                    status,
                } => {
                    json!({ "type": "workspace.git.status.update", "payload": { "workspaceId": workspace_id, "status": status } })
                }
            };
            // Serialize once into shared bytes: every recipient
            // clones the `Utf8Bytes` handle, not the frame.
            // COMPAT(timelineRewindOperations): added in v0.1 (Rust
            // daemon), remove after 2027-06-01. Clients without the
            // feature learn of a retirement through the range-less
            // `agent.timeline.retired`
            // and refetch, so it is sent beside the ranged
            // `agent.timeline.rewind` until those clients are gone.
            let mut texts: Vec<Utf8Bytes> =
                vec![serde_json::to_string(&message).unwrap_or_default().into()];
            if let CoreEvent::TimelineRetirement { agent_id, .. } = &event {
                texts.push(
                    serde_json::to_string(&json!({
                        "type": "agent.timeline.retired",
                        "payload": { "agentId": agent_id },
                    }))
                    .unwrap_or_default()
                    .into(),
                );
            }
            // Per-connection guard: a snapshot that fits the global
            // cap can still overflow one slow connection's remaining
            // outbound budget; that connection gets the small
            // invalidation (real held/cursor from the descriptor)
            // instead of an overflow close.
            let queue_fallback: Option<Utf8Bytes> = match &event {
                CoreEvent::QueueChanged { agent_id } => {
                    let payload = match &queue_descriptor {
                        Some(descriptor) => queue_invalidated_json(descriptor),
                        None => queue_error_payload(agent_id, None),
                    };
                    Some(
                        serde_json::to_string(&json!({
                            "type": "agent.queue.changed",
                            "payload": payload,
                        }))
                        .unwrap_or_default()
                        .into(),
                    )
                }
                _ => None,
            };
            for handle in recipients {
                // Recheck under the session lock (see the
                // recipient-first note above): the frame is
                // enqueued only while this admission still
                // holds, exactly as when check and send shared
                // one lock acquisition.
                let session = handle.session.lock().await;
                let mut allowed = match &agent_id {
                    Some(agent_id) => session.may_receive_events(agent_id, agent_background),
                    None => session.may_receive_workspace_events(),
                };
                // Child transcript gate (docs/timeline-sync.md,
                // loop 59 unit 7): sidechain timeline events go
                // only to sessions advertising
                // `projected_subagent_timeline`; descriptors
                // (child names/status) stay ungated.
                if allowed
                    && matches!(
                        &event,
                        CoreEvent::ProviderSubagent { event, .. }
                            if event.get("kind").and_then(Value::as_str) == Some("timeline")
                    )
                    && !session.has_capability("projected_subagent_timeline")
                {
                    allowed = false;
                }
                if allowed {
                    for text in &texts {
                        let text = match &queue_fallback {
                            Some(fallback)
                                if text.len().max(MIN_OUTBOUND_FRAME_BYTES)
                                    > handle
                                        .tx
                                        .budget_bytes()
                                        .saturating_sub(handle.tx.queued_bytes()) =>
                            {
                                fallback
                            }
                            _ => text,
                        };
                        let _ = handle.tx.send(Outbound::Text(text.clone()));
                    }
                }
            }
        }
        if let Some(skipped) = lagged {
            background_cache.clear();
            close_lagged_sockets(&registry, skipped).await;
        }
    }
}

/// Fan-out lagged: `skipped` core events never reached any
/// socket. Close every admitted session (1013, try again) so
/// clients reconnect and resync from authoritative reads
/// instead of running on a silently incomplete event stream.
async fn close_lagged_sockets(registry: &SessionRegistry, skipped: u64) {
    let closed = close_admitted_sessions(
        registry,
        close_code::THROTTLED,
        "event stream lagged; reconnect and resync",
    )
    .await;
    eprintln!(
        "daemon: event fan-out lagged by {skipped} events; closed {closed} admitted sessions for resync"
    );
}

/// Keep only the last `QueueChanged` per agent in a drained
/// batch (see `fanout_loop`); every other event passes through
/// in order.
fn coalesce_queue_changed(batch: Vec<CoreEvent>) -> Vec<CoreEvent> {
    let mut last_queue: HashMap<String, usize> = HashMap::new();
    for (index, event) in batch.iter().enumerate() {
        if let CoreEvent::QueueChanged { agent_id } = event {
            last_queue.insert(agent_id.clone(), index);
        }
    }
    batch
        .into_iter()
        .enumerate()
        .filter(|(index, event)| match event {
            CoreEvent::QueueChanged { agent_id } => {
                last_queue.get(agent_id.as_str()) == Some(index)
            }
            _ => true,
        })
        .map(|(_, event)| event)
        .collect()
}

/// Host/Origin gate for the WebSocket upgrade (SECURITY.md, DNS
/// rebinding). Snapshot at serve time; see `Daemon::handshake_policy`.
struct HandshakePolicy {
    hostnames: HostnamesConfig,
    /// Normalized exact origins allowed in addition to loopback
    /// origins. Empty means "not configured".
    allowed_origins: Vec<String>,
    auth_required: bool,
}

impl HandshakePolicy {
    /// `Ok(())` admits the upgrade; `Err(body)` rejects with 403.
    ///
    /// Host is always checked against the Vite-style allowlist
    /// (default: localhost, *.localhost, any IP literal), so a
    /// rebound name never reaches admission. Origin is checked
    /// whenever a browser sends one and either auth is disabled —
    /// where a foreign page would otherwise get an owner session
    /// from a direct-IP WebSocket, which the Host check cannot stop
    /// because IP literals are allowed — or an origin allowlist is
    /// configured. Loopback origins and configured origins pass;
    /// `null`/malformed origins never do. No Origin header (CLI,
    /// native clients) is inside the trust boundary of both modes.
    /// `hostnames: true` disables only the Host check, never Origin.
    fn check(&self, host: Option<&str>, origin: Option<&str>) -> Result<(), &'static str> {
        if !is_hostname_allowed(host, &self.hostnames) {
            return Err("Host not allowed");
        }
        if let Some(raw) = origin {
            let enforce = !self.auth_required || !self.allowed_origins.is_empty();
            if enforce {
                let parsed = Origin::parse(raw).ok_or("Origin not allowed")?;
                if !parsed.is_loopback() && !self.allowed_origins.contains(&parsed.serialize()) {
                    return Err("Origin not allowed");
                }
            }
        }
        Ok(())
    }
}

/// Writer task's outbound queue, released on drop however
/// the task ends — close flushed, write error/stall, or the
/// reader aborting it after its flush bound. Without this,
/// frames queued behind a close frame or a stalled write
/// (and the in-flight frame an abort interrupts) leaked
/// their daemon-wide outbound-budget reservations. Holds
/// the budget state without a queue sender (see
/// `Out::writer_state`): when the connection task is
/// aborted and the registry drained, every real sender
/// drops, the receiver closes, and the writer ends and
/// closes the socket instead of leaking detached.
struct WriterQueueGuard {
    out: crate::rpc::OutState,
    rx: mpsc::UnboundedReceiver<Outbound>,
    /// Budget bytes of the frame currently being written,
    /// released by the writer after the attempt; nonzero on
    /// drop means an abort interrupted the write.
    in_flight: usize,
}

impl Drop for WriterQueueGuard {
    fn drop(&mut self) {
        if self.in_flight > 0 {
            self.out.release(self.in_flight);
            self.in_flight = 0;
        }
        self.out.close_writer_queue(&mut self.rx);
    }
}

async fn serve_connection(
    stream: TcpStream,
    addr: SocketAddr,
    ctx: RpcContext,
    registry: SessionRegistry,
    handshake: Arc<HandshakePolicy>,
    mut gate: watch::Receiver<StartupGate>,
    pre_auth_guard: crate::rpc::PreAuthGuard,
) -> std::io::Result<()> {
    if !ctx.auth_required {
        // Defense in depth for the unsafe no-auth mode: owner
        // admission is loopback-only at the peer level too, whatever
        // address the listener ended up on.
        if !is_loopback_ip(addr.ip()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("refusing non-loopback peer {addr} with auth disabled"),
            ));
        }
    }
    // COMPAT(bearerAuth): added in v0.1 (Rust daemon), remove after
    // bearer-header clients migrate to hello.auth. Older direct clients
    // present `Authorization: Bearer <token>` or a
    // `paseo.bearer.<token>` WebSocket subprotocol at upgrade; the value
    // is tried at hello as local credential, then credential token, then
    // password (see rpc.rs). It is never logged.
    let mut bearer: Option<String> = None;
    let ws = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        accept_ws_with_config(
            stream,
        |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
         mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
            let headers = request.headers();
            // Host/Origin gate first: a rejected upgrade never gets
            // to present credentials. Duplicate or non-UTF8 Host /
            // Origin headers are rejected outright.
            let single_header = |name: &str| -> Result<Option<&str>, ()> {
                let mut values = headers.get_all(name).iter();
                match (values.next(), values.next()) {
                    (None, _) => Ok(None),
                    (Some(value), None) => value.to_str().map(Some).map_err(|_| ()),
                    (Some(_), Some(_)) => Err(()),
                }
            };
            let gate = match (single_header("host"), single_header("origin")) {
                (Ok(host), Ok(origin)) => handshake.check(host, origin),
                _ => Err("Host not allowed"),
            };
            if let Err(body) = gate {
                let mut rejected =
                    tokio_tungstenite::tungstenite::http::Response::new(Some(body.to_string()));
                *rejected.status_mut() =
                    tokio_tungstenite::tungstenite::http::StatusCode::FORBIDDEN;
                return Err(rejected);
            }
            if let Some(value) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
                if let Some(token) = value
                    .strip_prefix("Bearer ")
                    .or_else(|| value.strip_prefix("bearer "))
                {
                    bearer = bounded_bearer_token(token.trim());
                }
            }
            if let Some(protocols) = headers
                .get("sec-websocket-protocol")
                .and_then(|v| v.to_str().ok())
            {
                for offered in protocols.split(',').map(str::trim) {
                    if let Some(token) = offered.strip_prefix("agents-core.bearer.").or_else(|| offered.strip_prefix("paseo.bearer.")) {
                        if bearer.is_none() {
                            bearer = bounded_bearer_token(token);
                        }
                        if let Ok(value) =
                            tokio_tungstenite::tungstenite::http::HeaderValue::from_str(offered)
                        {
                            response
                                .headers_mut()
                                .insert("sec-websocket-protocol", value);
                        }
                        break;
                    }
                }
            }
            Ok(response)
            },
            // Auth-required sockets start at the pre-auth cap;
            // admission raises it (reader loop). The unsafe
            // no-auth mode starts admitted, so it starts raised.
            if ctx.auth_required {
                pre_auth_websocket_config()
            } else {
                websocket_config()
            },
        ),
    )
    .await
    .map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::TimedOut, "websocket handshake timeout")
    })?
    .map_err(|e| std::io::Error::other(e.to_string()))?;
    // Dispatch gate: accepting and the handshake above run
    // during plugin startup, but no session registers and no
    // frame dispatches until startup settles (see
    // `StartupGate`). The hello deadline below starts after
    // the gate, so a client that connected during a long git
    // resolve is not hello-timed-out for the daemon's own
    // startup. Shutdown (`Closed`, or the gate sender
    // dropping with an aborted serve future) returns without
    // registering; dropping `ws` closes the socket.
    match gate.wait_for(|state| *state != StartupGate::Starting).await {
        Ok(state) if *state == StartupGate::Open => {}
        _ => return Ok(()),
    }
    let mut sink = ws.clone();
    let mut source = ws.clone();
    let limits = ws;
    let mut limits_raised = !ctx.auth_required;
    let channel =
        Out::channel_with_global(MAX_OUTBOUND_QUEUED_BYTES, Some(ctx.global_outbound.clone()));
    let tx = channel.out;
    let rx = channel.rx;
    let writer_out = tx.writer_state();
    let mut overflow_rx = channel.overflow_rx;
    let mut writer_overflow = overflow_rx.clone();
    let conn_id = Uuid::new_v4();
    let mut initial = SessionState {
        conn_id: Some(conn_id),
        peer_ip: Some(addr.ip()),
        pending_bearer: bearer,
        // Held until hello admission releases it (see
        // `SessionState::admit`); the no-auth path below
        // starts authenticated and drops it instead.
        pre_auth_guard: Some(pre_auth_guard),
        ..Default::default()
    };
    if !ctx.auth_required {
        // Unsafe opt-in (loopback-only, enforced at bind): the session
        // starts admitted as owner, matching the legacy no-auth daemon.
        initial.authenticated = true;
        initial.pre_auth_guard = None;
        initial.permissions = owner_permissions().into_iter().collect();
    }
    let session = Arc::new(Mutex::new(initial));
    {
        let mut conns = registry.lock().await;
        conns.insert(
            conn_id,
            ConnHandle {
                tx: tx.clone(),
                session: session.clone(),
            },
        );
    }

    // Writer task: outbound queue -> socket. A Close unit sends the
    // close frame (after any queued text, FIFO) and ends the task.
    // Every write is stall-bounded by progress (see
    // WRITE_STALL_TIMEOUT): a slow consumer cannot pin the
    // queue — close frame included — behind one blocked write
    // forever. The guard releases queued/in-flight budget
    // reservations however the task ends.
    let write_progress = sink.bytes_written.clone();
    let writer = tokio::spawn(async move {
        let mut queue = WriterQueueGuard {
            out: writer_out,
            rx,
            in_flight: 0,
        };
        // A stalled/errored write leaves the sink unusable:
        // dropping it closes the socket, a close handshake
        // attempt would only stall another window.
        let mut sink_broken = false;
        loop {
            let outbound = tokio::select! {
                outbound = queue.rx.recv() => match outbound {
                    Some(outbound) => outbound,
                    None => break,
                },
                _ = writer_overflow.changed() => {
                    if *writer_overflow.borrow() {
                        // Slow consumer: queued bytes passed the
                        // 64 MiB budget. Best-effort close frame
                        // with a short deadline, then drop the sink
                        // instead of buffering without bound.
                        let frame = CloseFrame {
                            code: close_code::THROTTLED.into(),
                            reason: "outbound buffer limit".into(),
                        };
                        let _ = tokio::time::timeout(
                            Duration::from_secs(1),
                            sink.send(Message::Close(Some(frame))),
                        )
                        .await;
                        sink_broken = true;
                        break;
                    }
                    continue;
                }
            };
            let byte_len = outbound.byte_len();
            queue.in_flight = byte_len;
            let message = match outbound {
                Outbound::Text(text) => Message::Text(text),
                Outbound::Pong(payload) => Message::Pong(payload.into()),
                Outbound::Ping(payload) => Message::Ping(payload.into()),
                Outbound::Close(code, reason) => Message::Close(Some(CloseFrame {
                    code: code.into(),
                    reason: reason.into(),
                })),
            };
            let is_close = matches!(message, Message::Close(_));
            let failed = match await_write_progress(
                sink.send(message),
                &write_progress,
                WRITE_STALL_TIMEOUT,
            )
            .await
            {
                Some(Ok(())) => is_close,
                // Write error, or a whole stall window with no
                // bytes written: drop the socket.
                Some(Err(_)) | None => {
                    sink_broken = true;
                    true
                }
            };
            queue.out.release(byte_len);
            queue.in_flight = 0;
            if failed {
                break;
            }
        }
        // Release queued reservations and wake the reader
        // before the close handshake, which may itself stall.
        drop(queue);
        if !sink_broken {
            let _ = await_write_progress(sink.close(), &write_progress, WRITE_STALL_TIMEOUT).await;
        }
    });

    // Reader loop: inbound frames -> RPC dispatch, with a hello deadline
    // until admission completes. The same instant goes on the
    // session: this loop's timer only fires while waiting for
    // the next frame, so a hello/pairing frame already being
    // handled bounds its attempt-limiter wait by the
    // remaining deadline instead (expiry throttles 1013).
    let hello_deadline = tokio::time::Instant::now() + HELLO_TIMEOUT;
    session.lock().await.hello_deadline = Some(hello_deadline);
    let mut last_inbound = tokio::time::Instant::now();
    let mut ping_timer = tokio::time::interval_at(
        tokio::time::Instant::now() + IDLE_PING_INTERVAL,
        IDLE_PING_INTERVAL,
    );
    // Binary frames have no consumer; a few per window are
    // tolerated for compat, a flood closes the socket (see
    // `BinaryFrameWindow`).
    let mut binary_window = BinaryFrameWindow::default();
    loop {
        let admitted = session.lock().await.authenticated;
        if admitted != limits_raised {
            // Admission boundary: raise before the next frame is
            // read (pipelined bytes are judged by the new config),
            // lower again if admission was revoked.
            limits.set_limits(admitted);
            limits_raised = admitted;
        }
        let msg = tokio::select! {
            _ = overflow_rx.changed() => {
                if *overflow_rx.borrow() {
                    break;
                }
                continue;
            }
            msg = source.next() => msg,
            _ = tokio::time::sleep_until(hello_deadline), if !admitted => {
                let _ = tx.send(Outbound::Close(
                    close_code::HELLO_TIMEOUT,
                    "hello timeout".to_string(),
                ));
                break;
            }
            _ = tokio::time::sleep_until(last_inbound + IDLE_TIMEOUT), if admitted => {
                if idle_expired(admitted, last_inbound, tokio::time::Instant::now()) {
                    let _ = tx.send(Outbound::Close(1001, "idle timeout".to_string()));
                    break;
                }
                continue;
            }
            _ = ping_timer.tick(), if admitted => {
                let _ = tx.send(Outbound::Ping(Vec::new()));
                continue;
            }
        };
        let msg = match msg {
            Some(Ok(m)) => {
                // Any inbound frame is liveness, binary
                // included: its rate is window-bounded below
                // (a flood closes the socket), so refreshing
                // idle here cannot be abused to pin a
                // connection outside a budget.
                last_inbound = tokio::time::Instant::now();
                m
            }
            Some(Err(_)) => break,
            None => break,
        };
        match msg {
            Message::Text(text) => {
                // Closed is terminal: an external eviction
                // while this reader was idle queued its close
                // frame behind the writer, so a pipelined frame
                // (a valid hello included) must not dispatch
                // and re-admit the dying socket. Checked before
                // dispatch, not only after the previous frame.
                if session.lock().await.closed {
                    break;
                }
                handle_inbound(&ctx, &session, &tx, &text).await;
                if session.lock().await.closed {
                    break;
                }
            }
            // Binary frames (terminal stream / file transfer in the TS
            // daemon) have no Rust consumer yet; ignore a few so a
            // client sending one stays connected, close on flood.
            Message::Binary(payload) => {
                if !binary_window.charge(payload.len(), std::time::Instant::now()) {
                    let _ = tx.send(Outbound::Close(
                        1003,
                        "binary frames are not supported".to_string(),
                    ));
                    break;
                }
            }
            // Answer pings through the writer task: tungstenite's
            // auto-pong only flushes on the next outbound write, so
            // an idle connection would look dead to host-link
            // keepalive. Pongs need no reply; Close ends the stream.
            Message::Ping(payload) => {
                let _ = tx.send(Outbound::Pong(payload.to_vec()));
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    finish_connection(writer, &registry, conn_id, &session, tx).await;
    let _ = addr;
    Ok(())
}

/// Tear down one physical connection after its reader loop
/// ends (disconnect, close frame, overflow, timeout): end the
/// session's authority and unregister it — and every virtual
/// channel admitted on it — BEFORE waiting for the writer to
/// flush. The flush wait is bounded at 2s, and eviction behind
/// it left a disconnected session authenticated with its long
/// RPCs running (and fan-out targeting its scopes) for that
/// whole window. Queued text and the close frame still flush
/// afterwards: eviction aborts long RPCs and clears grants, it
/// does not touch the outbound queue. Eviction takes the
/// channel map with it (a close path may already have evicted
/// and unregistered them), so the ids to unregister come
/// from the eviction itself.
async fn finish_connection(
    mut writer: tokio::task::JoinHandle<()>,
    registry: &SessionRegistry,
    conn_id: Uuid,
    session: &Arc<Mutex<SessionState>>,
    tx: Out,
) {
    let channel_ids = crate::rpc::evict_session_state(session).await;
    {
        let mut conns = registry.lock().await;
        conns.remove(&conn_id);
        for channel_id in channel_ids {
            conns.remove(&channel_id);
        }
    }
    drop(tx);
    // Let the writer flush queued text + the close frame before aborting.
    if tokio::time::timeout(Duration::from_secs(2), &mut writer)
        .await
        .is_err()
    {
        writer.abort();
        let _ = writer.await;
    }
}

/// Plugin notification dispatcher state: per-plugin dedupe keys and
/// send timestamps for rate limiting. The headless core has no OS
/// notification surface; dispatch means fanning a
/// `plugin.notification` frame out to admitted sessions holding
/// `daemon.read`, which UI consumers render.
#[derive(Default)]
struct NotificationState {
    dedupe: HashMap<(String, String), std::time::Instant>,
    sends: HashMap<String, std::collections::VecDeque<std::time::Instant>>,
}

const NOTIFICATION_DEDUPE_WINDOW: Duration = Duration::from_secs(60);
const NOTIFICATION_RATE_LIMIT: usize = 30;
const NOTIFICATION_RATE_WINDOW: Duration = Duration::from_secs(60);
/// Field caps for `host.notification.send`: title/body are fanned
/// out to every admitted `daemon.read` session and the dedupe key
/// is retained per plugin, so none of them may be frame-sized.
const MAX_NOTIFICATION_TITLE_BYTES: usize = 256;
const MAX_NOTIFICATION_BODY_BYTES: usize = 4096;
const MAX_NOTIFICATION_DEDUPE_KEY_BYTES: usize = 256;
/// Cap on a bearer token captured at upgrade, matching the hello
/// `auth` secret cap: an oversized value is not retained on the
/// session and never reaches credential/password verification.
const MAX_BEARER_TOKEN_BYTES: usize = 4096;

fn bounded_bearer_token(token: &str) -> Option<String> {
    (token.len() <= MAX_BEARER_TOKEN_BYTES).then(|| token.to_string())
}

/// Validated `host.notification.send` params.
#[derive(Debug)]
struct NotificationParams {
    title: String,
    body: String,
    level: &'static str,
    dedupe_key: Option<String>,
}

fn parse_notification_params(
    plugin_id: &str,
    params: &Value,
) -> agents_plugins::Result<NotificationParams> {
    let invalid = |message: &str| agents_plugins::PluginError::Rpc {
        plugin: plugin_id.to_string(),
        code: -32602,
        message: message.to_string(),
    };
    let title = params
        .get("title")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| invalid("host.notification.send requires a non-empty 'title'"))?;
    if title.len() > MAX_NOTIFICATION_TITLE_BYTES {
        return Err(invalid("'title' must be at most 256 bytes"));
    }
    // Optional fields default only when absent or null: a
    // present wrong-typed value is `-32602`, never a silent
    // default (a numeric `body` used to fan out empty, a
    // numeric `level` as info, a numeric `dedupeKey` with no
    // dedupe at all).
    let body = match params.get("body") {
        None | Some(Value::Null) => "",
        Some(value) => value
            .as_str()
            .ok_or_else(|| invalid("'body' must be a string"))?,
    };
    if body.len() > MAX_NOTIFICATION_BODY_BYTES {
        return Err(invalid("'body' must be at most 4096 bytes"));
    }
    let level = match params.get("level") {
        None | Some(Value::Null) => "info",
        Some(value) => match value.as_str() {
            Some("info") => "info",
            Some("warning") => "warning",
            Some("error") => "error",
            _ => return Err(invalid("'level' must be info, warning, or error")),
        },
    };
    let dedupe_key = match params.get("dedupeKey") {
        None | Some(Value::Null) => None,
        Some(value) => Some(
            value
                .as_str()
                .ok_or_else(|| invalid("'dedupeKey' must be a string"))?,
        ),
    };
    if dedupe_key.is_some_and(|key| key.len() > MAX_NOTIFICATION_DEDUPE_KEY_BYTES) {
        return Err(invalid("'dedupeKey' must be at most 256 bytes"));
    }
    Ok(NotificationParams {
        title: title.to_string(),
        body: body.to_string(),
        level,
        dedupe_key: dedupe_key.map(str::to_string),
    })
}

/// Host services exposed to plugins. Permission checks happen in
/// `agents-plugins` before this is called.
/// Serialized byte budget for one `host.agent.list`
/// response (docs/plugins.md): rows are charged as the
/// visit builds them and the visit stops at the budget,
/// answering `resource_limit` instead of materializing a
/// listing no plugin frame should carry. 64 MiB matches
/// the daemon outbound frame budget.
const MAX_HOST_AGENT_LIST_BYTES: usize = 64 * 1024 * 1024;

struct DaemonPluginHost {
    core: AgentsCore,
    server_id: String,
    registry: SessionRegistry,
    notifications: Mutex<NotificationState>,
    /// `host.agent.list` byte budget; tests inject a small
    /// one to prove the early stop without a 64 MiB listing.
    agent_list_byte_budget: usize,
    /// Test-only count of notification dispatches entered,
    /// so stale-generation tests condition-wait on the
    /// dispatch queueing behind the session lock instead of
    /// sleeping a fixed window.
    #[cfg(test)]
    notification_entered: std::sync::atomic::AtomicUsize,
}

impl DaemonPluginHost {
    async fn dispatch_notification(
        &self,
        plugin_id: &str,
        params: &Value,
        validity: &agents_plugins::PluginGenerationValidity,
    ) -> agents_plugins::Result<Value> {
        let NotificationParams {
            title,
            body,
            level,
            dedupe_key,
        } = parse_notification_params(plugin_id, params)?;
        #[cfg(test)]
        self.notification_entered.fetch_add(1, Ordering::SeqCst);
        // Collect recipients first: the registry and session
        // locks are the awaits a stop/restart/crash can land
        // behind, and nothing may commit (dedupe, rate, or
        // fan-out) for a generation that ended while this
        // queued. Recipients are a snapshot — a session
        // evicted after collection may still be sent the
        // frame; its writer is already closing.
        let handles: Vec<ConnHandle> = {
            let conns = self.registry.lock().await;
            conns.values().cloned().collect()
        };
        let mut recipients = Vec::new();
        for handle in handles {
            let session = handle.session.lock().await;
            if session.authenticated && session.has_permission("daemon.read") {
                recipients.push(handle.tx.clone());
            }
        }
        // Build the frame before the commit point so nothing
        // but the synchronous sends follows it.
        let notification_id = format!("ntf_{}", Uuid::new_v4().simple());
        let message = json!({
            "type": "plugin.notification",
            "payload": {
                "notificationId": notification_id,
                "pluginId": plugin_id,
                "title": title,
                "body": body,
                "level": level,
            }
        });
        let text: Utf8Bytes = serde_json::to_string(&message).unwrap_or_default().into();
        // Commit point: validity, dedupe, and rate settle
        // under one notifications-lock hold, validity first —
        // a stale generation consumes no dedupe key and no
        // rate slot, so the successor generation's identical
        // send is not deduplicated or rate-limited by its
        // predecessor. No await separates this check from
        // the fan-out below.
        let now = std::time::Instant::now();
        {
            let mut state = self.notifications.lock().await;
            if !validity.is_current() {
                return Err(agents_plugins::PluginError::NotRunning {
                    plugin: plugin_id.to_string(),
                    message: "plugin generation superseded".to_string(),
                });
            }
            state
                .dedupe
                .retain(|_, at| now.duration_since(*at) < NOTIFICATION_DEDUPE_WINDOW);
            if let Some(key) = &dedupe_key {
                if state
                    .dedupe
                    .contains_key(&(plugin_id.to_string(), key.clone()))
                {
                    return Ok(json!({ "status": "deduplicated" }));
                }
            }
            let sends = state.sends.entry(plugin_id.to_string()).or_default();
            while sends
                .front()
                .is_some_and(|at| now.duration_since(*at) >= NOTIFICATION_RATE_WINDOW)
            {
                sends.pop_front();
            }
            if sends.len() >= NOTIFICATION_RATE_LIMIT {
                return Ok(json!({ "status": "rate_limited" }));
            }
            sends.push_back(now);
            if let Some(key) = dedupe_key {
                state.dedupe.insert((plugin_id.to_string(), key), now);
            }
        }
        // Fan out synchronously: `Out::send` never awaits, so
        // the commit above and every send are one
        // uninterrupted step for this task.
        let mut delivered = 0usize;
        for tx in recipients {
            if tx.send(Outbound::Text(text.clone())).is_ok() {
                delivered += 1;
            }
        }
        Ok(json!({
            "status": "sent",
            "notificationId": notification_id,
            "delivered": delivered,
        }))
    }
}

/// `host.agent.list` params: `includeArchived` is optional
/// (default `false`); a present non-boolean is `-32602`, never a
/// silent `false`. Background agents are never included.
fn parse_include_archived(plugin_id: &str, params: &Value) -> agents_plugins::Result<bool> {
    match params.get("includeArchived") {
        None => Ok(false),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| agents_plugins::PluginError::Rpc {
                plugin: plugin_id.to_string(),
                code: -32602,
                message: "host.agent.list 'includeArchived' must be a boolean".to_string(),
            }),
    }
}

#[async_trait::async_trait]
impl agents_plugins::PluginHost for DaemonPluginHost {
    async fn handle(
        &self,
        _plugin_id: &str,
        method: &str,
        params: Value,
        validity: agents_plugins::PluginGenerationValidity,
    ) -> agents_plugins::Result<Value> {
        match method {
            "host.daemon.info" => Ok(json!({
                "serverId": self.server_id,
                "version": crate::protocol::DAEMON_VERSION,
                "protocolVersion": crate::protocol::PROTOCOL_VERSION,
            })),
            "host.agent.list" => {
                let include_archived = parse_include_archived(_plugin_id, &params)?;
                // Rows are charged against the byte budget as
                // the visit builds them (envelope included)
                // and the visit stops at the bound: cloning
                // every snapshot plus the full response first
                // materialized far past any frame a plugin
                // should receive.
                let budget = self.agent_list_byte_budget;
                let mut used = agents_core::serialized_len_capped(
                    &json!({ "agents": Vec::<Value>::new() }),
                    budget,
                );
                let mut agents: Vec<Value> = Vec::new();
                let mut over_budget = used > budget;
                if !over_budget {
                    self.core
                        .visit_agent_wire_rows(include_archived, false, |row| {
                            let separator = usize::from(!agents.is_empty());
                            let remaining = budget.saturating_sub(used + separator);
                            let serialized = agents_core::serialized_len_capped(&row, remaining);
                            if serialized > remaining {
                                over_budget = true;
                                return false;
                            }
                            used += separator + serialized;
                            agents.push(row);
                            true
                        })
                        .await;
                }
                if over_budget {
                    return Err(agents_plugins::PluginError::Rpc {
                        plugin: _plugin_id.to_string(),
                        code: -32000,
                        message: format!(
                            "resource_limit: host.agent.list response exceeds \
                             {budget} byte budget"
                        ),
                    });
                }
                Ok(json!({ "agents": agents }))
            }
            "host.notification.send" => {
                self.dispatch_notification(_plugin_id, &params, &validity)
                    .await
            }
            other => Err(agents_plugins::PluginError::Rpc {
                plugin: _plugin_id.to_string(),
                code: -32601,
                message: format!("unknown host method '{}'", echo_id_capped(other)),
            }),
        }
    }
}

/// Concurrent configured-plugin starts at daemon startup.
/// Each start can spend 300s per git command resolving a git
/// source plus the initialize timeout, so sequential startup
/// multiplied that by the plugin count; unbounded startup
/// would let a large config spawn that many git clones and
/// plugin processes at once. Four keeps total startup near
/// the slowest plugin while bounding subprocess fan-out.
const MAX_CONCURRENT_PLUGIN_STARTS: usize = 4;

/// Start configured plugins when `pluginsEnabled` is true,
/// at most [`MAX_CONCURRENT_PLUGIN_STARTS`] at a time. A
/// plugin that fails to start is logged and recorded as a
/// visible `failed` entry (`plugin.list`/`logs`/`restart`
/// answer for it); it never blocks the daemon. Runs in the
/// tracked startup task (see `serve`): aborting it aborts
/// the per-plugin tasks with the `JoinSet`, though a
/// `spawn_blocking` git resolve already running finishes
/// detached and its plugin is then never started.
async fn start_configured_plugins(core: AgentsCore, plugins: Arc<agents_plugins::PluginManager>) {
    let config = match core.load_daemon_config_async().await {
        Ok(config) => config,
        Err(e) => {
            eprintln!("daemon: could not load config.json for plugins: {e}");
            return;
        }
    };
    if !config.plugins_enabled {
        // Empty list, named-plugin `plugins_disabled` — the
        // same shape the local CLI gives without a daemon.
        plugins.set_plugins_disabled(true);
        return;
    }
    let mut pending: std::collections::VecDeque<_> = config
        .plugins
        .into_iter()
        .filter(|(_, entry)| entry.enabled)
        .collect();
    let mut starts = tokio::task::JoinSet::new();
    loop {
        while starts.len() < MAX_CONCURRENT_PLUGIN_STARTS {
            let Some((id, entry)) = pending.pop_front() else {
                break;
            };
            let core = core.clone();
            let plugins = plugins.clone();
            starts.spawn(async move {
                start_one_configured_plugin(&core, &plugins, &id, entry).await;
            });
        }
        match starts.join_next().await {
            Some(Ok(())) => {}
            Some(Err(e)) => eprintln!("daemon: plugin startup task failed: {e}"),
            None => break,
        }
    }
}

/// Resolve and start one configured plugin, recording a
/// visible `failed` entry on any failure.
async fn start_one_configured_plugin(
    core: &AgentsCore,
    plugins: &Arc<agents_plugins::PluginManager>,
    id: &str,
    mut entry: agents_core::PluginSourceConfig,
) {
    let typos = entry.typo_keys();
    if !typos.is_empty() {
        // Fail closed: a typo'd `permission`/`enable` would
        // otherwise grant everything / stay enabled.
        let detail = typos
            .iter()
            .map(|(written, suggested)| format!("'{written}' (did you mean '{suggested}'?)"))
            .collect::<Vec<_>>()
            .join(", ");
        let error = format!("plugin config has unknown near-miss key(s): {detail}");
        eprintln!(
            "daemon: plugin '{}' refused: {}",
            agents_text::log_sanitize::sanitize_log_field(id),
            agents_text::log_sanitize::sanitize_log_field(&error)
        );
        plugins
            .record_failed(
                id,
                &agents_plugins::plugin_source_directory(core.home(), id, &entry),
                &error,
            )
            .await;
        return;
    }
    // Git clone/fetch is blocking subprocess + filesystem work;
    // never run it on the daemon executor.
    let resolve_home = core.home().clone();
    let resolve_id = id.to_string();
    let resolve_entry = entry.source_only_clone();
    let resolved = tokio::task::spawn_blocking(move || {
        agents_plugins::resolve_plugin_source(&resolve_home, &resolve_id, &resolve_entry)
    })
    .await
    .unwrap_or_else(|e| {
        Err(agents_plugins::PluginError::Io {
            plugin: id.to_string(),
            message: format!("plugin source resolve task: {e}"),
        })
    });
    let directory = match resolved {
        Ok(directory) => directory,
        Err(e) => {
            eprintln!(
                "daemon: plugin '{}' failed to resolve source: {}",
                agents_text::log_sanitize::sanitize_log_field(id),
                agents_text::log_sanitize::sanitize_log_field(&e.to_string())
            );
            plugins
                .record_failed(
                    id,
                    &agents_plugins::plugin_source_directory(core.home(), id, &entry),
                    &e.to_string(),
                )
                .await;
            return;
        }
    };
    match plugins
        .start_plugin_expected(
            &directory,
            Some(id),
            entry.permissions.as_deref(),
            entry.settings.take(),
        )
        .await
    {
        Ok(info) => eprintln!(
            "daemon: plugin '{}' started ({} tools, {} hooks)",
            info.id,
            info.tools.len(),
            info.hooks.len()
        ),
        Err(e) => {
            eprintln!(
                "daemon: plugin '{}' failed to start: {}",
                agents_text::log_sanitize::sanitize_log_field(id),
                agents_text::log_sanitize::sanitize_log_field(&e.to_string())
            );
            // Manifest errors were never registered; spawn/
            // initialize/settings failures already kept their
            // entry, and record_failed never downgrades it.
            plugins.record_failed(id, &directory, &e.to_string()).await;
        }
    }
}

/// Skills controller for this daemon. Source dir: `$AGENTS_SKILLS_SOURCE`
/// or `$HOME/skills-source` under the core home; install roots live
/// under the user's real home (`$HOME`), falling back to the core home.
fn skills_controller(core: &AgentsCore, config: &DaemonConfig) -> agents_core::SkillsController {
    let source = config
        .skills_source
        .clone()
        .or_else(|| std::env::var_os("AGENTS_SKILLS_SOURCE").map(std::path::PathBuf::from))
        .unwrap_or_else(|| core.home().join("skills-source"));
    let user_home = config
        .skills_user_home
        .clone()
        .or_else(|| std::env::var_os("HOME").map(std::path::PathBuf::from))
        .unwrap_or_else(|| core.home().clone());
    agents_core::SkillsController::new(core.home().clone(), &user_home, &source)
}

#[cfg(test)]
mod bind_policy_tests {
    use super::*;
    use agents_core::CoreConfig;

    fn make_daemon(configure: impl FnOnce(&mut DaemonConfig)) -> (Daemon, tempfile::TempDir) {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let mut config = DaemonConfig {
            host: "foo.localhost".to_string(),
            port: 0,
            ..Default::default()
        };
        configure(&mut config);
        (Daemon::new(core, config), home)
    }

    #[test]
    fn resolved_non_loopback_label_is_refused_without_auth() {
        // The post-bind check feeds the resolved address through the same
        // policy: a `*.localhost` name resolving off-loopback must not
        // admit the auth-disabled mode.
        let (daemon, _home) = make_daemon(|c| c.auth_required = false);
        let err = daemon
            .enforce_non_loopback_policy("foo.localhost (resolved to 192.168.1.5:6767)")
            .unwrap_err();
        assert!(matches!(err, DaemonStartupError::Policy(_)), "{err:?}");
        assert_eq!(err.exit_code(), 2);
        assert!(err.to_string().contains("resolved to 192.168.1.5"));
    }

    #[test]
    fn startup_exit_codes_are_typed() {
        // Corrupt persisted identity: InvalidConfig, exit 2.
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join("server-id"), "has space\n").unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let config = DaemonConfig {
            password: Some("test-password".into()),
            ..Default::default()
        };
        let err = Daemon::try_new(core, config)
            .err()
            .expect("try_new must fail");
        assert!(
            matches!(
                err,
                DaemonStartupError::Core(agents_core::AgentsError::InvalidConfig(_))
            ),
            "{err:?}"
        );
        assert_eq!(err.exit_code(), 2);
        assert!(err.to_string().contains("corrupt"), "{err}");

        // Unwritable home (a file where the home dir must
        // be): I/O failure, exit 1 -- not the blanket 2 the
        // flattened io::Error used to get in main.
        let file_home = tempfile::NamedTempFile::new().unwrap();
        let core = AgentsCore::new(CoreConfig::new(file_home.path().to_path_buf()));
        let config = DaemonConfig {
            password: Some("test-password".into()),
            ..Default::default()
        };
        let err = Daemon::try_new(core, config)
            .err()
            .expect("try_new must fail");
        assert_eq!(err.exit_code(), 1, "{err:?}");

        // Policy refusal is exit 2; an OS EACCES bind failure
        // is exit 1 even though both are PermissionDenied as
        // io kinds -- the variant decides, not the kind.
        let policy = DaemonStartupError::Policy("refusing".into());
        assert_eq!(policy.exit_code(), 2);
        let eacces = DaemonStartupError::from(std::io::Error::from_raw_os_error(13));
        assert!(matches!(eacces, DaemonStartupError::Io(_)));
        assert_eq!(eacces.exit_code(), 1);
        assert_eq!(DaemonStartupError::Config("bad env".into()).exit_code(), 2);
    }

    #[tokio::test]
    async fn bind_policy_refusal_is_typed_policy_exit_2() {
        let (daemon, _home) = make_daemon(|c| {
            c.host = "0.0.0.0".to_string();
            c.auth_required = false;
        });
        let err = daemon.bind().await.unwrap_err();
        assert!(matches!(err, DaemonStartupError::Policy(_)), "{err:?}");
        assert_eq!(err.exit_code(), 2);
    }

    #[test]
    fn bound_addr_policy_matrix() {
        let (daemon, _home) = make_daemon(|c| c.auth_required = false);
        for addr in [
            "127.0.0.1:6767",
            "127.0.1.5:6767",
            "[::1]:6767",
            "[::ffff:127.0.0.1]:6767",
        ] {
            assert!(
                daemon
                    .enforce_bound_addr(addr.parse().unwrap(), addr)
                    .is_ok(),
                "{addr}"
            );
        }
        for addr in [
            "0.0.0.0:6767",
            "[::]:6767",
            "192.168.1.5:6767",
            "[::ffff:192.168.1.5]:6767",
        ] {
            assert!(
                daemon
                    .enforce_bound_addr(addr.parse().unwrap(), addr)
                    .is_err(),
                "{addr}"
            );
        }
    }

    #[test]
    fn resolved_non_loopback_label_is_refused_without_credential() {
        let (daemon, _home) = make_daemon(|_c: &mut DaemonConfig| {});
        assert!(daemon
            .enforce_non_loopback_policy("foo.localhost (resolved to 192.168.1.5:6767)")
            .is_err());
        let (daemon, _home) = make_daemon(|c| c.password = Some("test-password".into()));
        assert!(daemon
            .enforce_non_loopback_policy("foo.localhost (resolved to 192.168.1.5:6767)")
            .is_ok());
    }

    #[test]
    fn host_agent_list_include_archived_must_be_bool() {
        assert!(!parse_include_archived("p", &json!({})).unwrap());
        assert!(parse_include_archived("p", &json!({"includeArchived": true})).unwrap());
        for bad in [
            json!({"includeArchived": "yes"}),
            json!({"includeArchived": null}),
            json!({"includeArchived": 1}),
        ] {
            let err = parse_include_archived("p", &bad).unwrap_err();
            assert!(err.to_string().contains("-32602"), "{err}");
        }
    }

    #[tokio::test]
    async fn host_agent_list_byte_budget_parity_and_resource_limit() {
        use agents_plugins::PluginHost as _;
        // Parity: visit rows equal the snapshot listing rows.
        // Budget: a small injected budget stops the visit
        // with a resource_limit error, never a partial list.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(std::sync::Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let cwd = home.path().to_string_lossy().into_owned();
        core.create_agent(agents_core::provider::AgentSessionConfig {
            provider: "mock".into(),
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
        let validity = agents_plugins::PluginGenerationValidity::from_predicate(|| true);
        let host = DaemonPluginHost {
            core: core.clone(),
            server_id: "test-server".to_string(),
            registry: Arc::new(Mutex::new(HashMap::new())),
            notifications: Mutex::new(NotificationState::default()),
            agent_list_byte_budget: MAX_HOST_AGENT_LIST_BYTES,
            #[cfg(test)]
            notification_entered: std::sync::atomic::AtomicUsize::new(0),
        };
        let listed = host
            .handle("p", "host.agent.list", json!({}), validity.clone())
            .await
            .unwrap();
        let expected: Vec<Value> = core
            .list_snapshots_async(false, false)
            .await
            .iter()
            .map(agent_json)
            .collect();
        assert_eq!(listed["agents"], json!(expected));
        let small = DaemonPluginHost {
            agent_list_byte_budget: 64,
            ..host
        };
        let err = small
            .handle("p", "host.agent.list", json!({}), validity)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                agents_plugins::PluginError::Rpc { code: -32000, ref message, .. }
                    if message.starts_with("resource_limit: ")
            ),
            "{err}"
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn unknown_host_method_echo_is_capped() {
        use agents_plugins::PluginHost as _;
        let home = tempfile::tempdir().unwrap();
        let host = DaemonPluginHost {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "test-server".to_string(),
            registry: Arc::new(Mutex::new(HashMap::new())),
            notifications: Mutex::new(NotificationState::default()),
            agent_list_byte_budget: MAX_HOST_AGENT_LIST_BYTES,
            #[cfg(test)]
            notification_entered: std::sync::atomic::AtomicUsize::new(0),
        };
        let validity = agents_plugins::PluginGenerationValidity::from_predicate(|| true);
        let hostile = "h".repeat(100_000);
        let err = host
            .handle("p", &hostile, json!({}), validity)
            .await
            .unwrap_err();
        let message = err.to_string();
        assert!(message.len() < 400, "echo unbounded: {}", message.len());
        assert!(message.contains(&"h".repeat(256)));
        assert!(!message.contains(&"h".repeat(257)));
    }

    #[test]
    fn notification_field_caps_reject_oversized_with_invalid_params() {
        // At each cap: accepted.
        let at_caps = json!({
            "title": "t".repeat(MAX_NOTIFICATION_TITLE_BYTES),
            "body": "b".repeat(MAX_NOTIFICATION_BODY_BYTES),
            "dedupeKey": "k".repeat(MAX_NOTIFICATION_DEDUPE_KEY_BYTES),
        });
        let parsed = parse_notification_params("p", &at_caps).unwrap();
        assert_eq!(parsed.title.len(), MAX_NOTIFICATION_TITLE_BYTES);
        assert_eq!(parsed.body.len(), MAX_NOTIFICATION_BODY_BYTES);
        assert_eq!(
            parsed.dedupe_key.unwrap().len(),
            MAX_NOTIFICATION_DEDUPE_KEY_BYTES
        );
        // One byte past any cap: -32602, naming the field.
        for (params, field) in [
            (
                json!({ "title": "t".repeat(MAX_NOTIFICATION_TITLE_BYTES + 1) }),
                "title",
            ),
            (
                json!({
                    "title": "ok",
                    "body": "b".repeat(MAX_NOTIFICATION_BODY_BYTES + 1),
                }),
                "body",
            ),
            (
                json!({
                    "title": "ok",
                    "dedupeKey": "k".repeat(MAX_NOTIFICATION_DEDUPE_KEY_BYTES + 1),
                }),
                "dedupeKey",
            ),
        ] {
            let err = parse_notification_params("p", &params).unwrap_err();
            assert!(
                matches!(
                    err,
                    agents_plugins::PluginError::Rpc { code: -32602, ref message, .. }
                        if message.contains(field)
                ),
                "{field}: {err}"
            );
        }
    }

    #[test]
    fn notification_optional_fields_default_only_when_absent_or_null() {
        // Absent and explicit null both default.
        for params in [
            json!({ "title": "ok" }),
            json!({ "title": "ok", "body": null, "level": null, "dedupeKey": null }),
        ] {
            let parsed = parse_notification_params("p", &params).unwrap();
            assert_eq!(parsed.body, "");
            assert_eq!(parsed.level, "info");
            assert_eq!(parsed.dedupe_key, None);
        }
        let parsed = parse_notification_params(
            "p",
            &json!({ "title": "ok", "body": "b", "level": "warning", "dedupeKey": "k" }),
        )
        .unwrap();
        assert_eq!(parsed.body, "b");
        assert_eq!(parsed.level, "warning");
        assert_eq!(parsed.dedupe_key.as_deref(), Some("k"));
        // Present but wrong-typed is -32602 naming the field,
        // never a silent default.
        for (params, field) in [
            (json!({ "title": "ok", "body": 42 }), "body"),
            (json!({ "title": "ok", "body": true }), "body"),
            (json!({ "title": "ok", "body": ["b"] }), "body"),
            (json!({ "title": "ok", "level": 42 }), "level"),
            (json!({ "title": "ok", "level": true }), "level"),
            (json!({ "title": "ok", "level": "warn" }), "level"),
            (json!({ "title": "ok", "dedupeKey": 42 }), "dedupeKey"),
            (json!({ "title": "ok", "dedupeKey": false }), "dedupeKey"),
            (
                json!({ "title": "ok", "dedupeKey": { "k": 1 } }),
                "dedupeKey",
            ),
        ] {
            let err = parse_notification_params("p", &params).unwrap_err();
            assert!(
                matches!(
                    err,
                    agents_plugins::PluginError::Rpc { code: -32602, ref message, .. }
                        if message.contains(field)
                ),
                "{field}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn notification_stale_generation_commits_nothing() {
        // The generation ends while dispatch queues behind a
        // session lock collecting recipients: the commit
        // check must refuse before dedupe/rate, fan nothing
        // out, and leave the dedupe key + rate slot for the
        // successor generation's identical send.
        use std::sync::atomic::AtomicBool;
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
        let mut session_state = SessionState {
            authenticated: true,
            ..Default::default()
        };
        session_state.permissions.insert("daemon.read".to_string());
        let session = Arc::new(Mutex::new(session_state));
        let channel = Out::channel(64 * 1024);
        let mut rx = channel.rx;
        registry.lock().await.insert(
            Uuid::new_v4(),
            ConnHandle {
                tx: channel.out,
                session: session.clone(),
            },
        );
        let host = Arc::new(DaemonPluginHost {
            core,
            server_id: "test-server".to_string(),
            registry,
            notifications: Mutex::new(NotificationState::default()),
            agent_list_byte_budget: MAX_HOST_AGENT_LIST_BYTES,
            #[cfg(test)]
            notification_entered: std::sync::atomic::AtomicUsize::new(0),
        });
        let params = json!({ "title": "Build done", "dedupeKey": "build-1" });
        let current = Arc::new(AtomicBool::new(true));
        let validity = agents_plugins::PluginGenerationValidity::from_predicate({
            let current = current.clone();
            move || current.load(Ordering::SeqCst)
        });
        // Hold the session lock so recipient collection
        // queues, then end the generation behind it.
        let session_lock = session.lock().await;
        let dispatch = {
            let host = host.clone();
            let params = params.clone();
            tokio::spawn(async move {
                host.dispatch_notification("notify-plugin", &params, &validity)
                    .await
            })
        };
        // Dispatch entered and queues behind the held
        // session lock; then the generation ends.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while host.notification_entered.load(Ordering::SeqCst) == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "dispatch never entered"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        current.store(false, Ordering::SeqCst);
        drop(session_lock);
        let err = dispatch.await.unwrap().unwrap_err();
        assert!(
            matches!(err, agents_plugins::PluginError::NotRunning { .. }),
            "{err}"
        );
        assert!(rx.try_recv().is_err(), "stale generation fanned out");
        {
            let state = host.notifications.lock().await;
            assert!(state.dedupe.is_empty(), "stale generation consumed dedupe");
            assert!(
                state
                    .sends
                    .get("notify-plugin")
                    .is_none_or(|sends| sends.is_empty()),
                "stale generation consumed a rate slot"
            );
        }
        // The successor's identical send is neither
        // deduplicated nor rate-limited by the stale attempt.
        let validity = agents_plugins::PluginGenerationValidity::from_predicate(|| true);
        let sent = host
            .dispatch_notification("notify-plugin", &params, &validity)
            .await
            .unwrap();
        assert_eq!(sent["status"], "sent");
        assert_eq!(sent["delivered"], 1);
        match rx.try_recv() {
            Ok(Outbound::Text(text)) => {
                assert!(text.contains("plugin.notification"), "{text}");
                assert!(text.contains("Build done"), "{text}");
            }
            other => panic!("expected notification frame, got {other:?}"),
        }
        // And its dedupe key really committed: a repeat
        // deduplicates and fans nothing out.
        let again = host
            .dispatch_notification("notify-plugin", &params, &validity)
            .await
            .unwrap();
        assert_eq!(again["status"], "deduplicated");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn bearer_token_cap_drops_oversized_values() {
        assert_eq!(bounded_bearer_token("abc").as_deref(), Some("abc"));
        assert!(bounded_bearer_token(&"x".repeat(MAX_BEARER_TOKEN_BYTES)).is_some());
        assert!(bounded_bearer_token(&"x".repeat(MAX_BEARER_TOKEN_BYTES + 1)).is_none());
    }

    #[test]
    fn pre_auth_websocket_config_is_small() {
        let config = pre_auth_websocket_config();
        assert_eq!(config.max_message_size, Some(64 * 1024));
        assert_eq!(config.max_frame_size, Some(64 * 1024));
    }

    #[test]
    fn websocket_config_matches_settled_message_limit() {
        let config = websocket_config();
        assert_eq!(config.max_message_size, Some(MAX_WEBSOCKET_MESSAGE_BYTES));
        assert_eq!(config.max_frame_size, Some(MAX_WEBSOCKET_MESSAGE_BYTES));
    }

    #[test]
    fn idle_deadline_only_for_admitted_sessions() {
        let start = tokio::time::Instant::now();
        assert!(!idle_expired(true, start, start + Duration::from_secs(89)));
        assert!(idle_expired(true, start, start + IDLE_TIMEOUT));
        // Pre-admission is the hello deadline's job, not idle.
        assert!(!idle_expired(
            false,
            start,
            start + Duration::from_secs(600)
        ));
        assert_eq!(MAX_CONNECTIONS, 256);
        assert_eq!(MAX_FANOUT_BATCH, 128);
    }

    // Paused clock: everything under test is tokio time
    // (ticker sleeps, write sleep, stall windows), so
    // virtual time runs the exact 15/60/160ms schedule
    // instead of depending on a loaded 1.5-CPU VM never
    // starving the ticker for one 60ms window.
    #[tokio::test(start_paused = true)]
    async fn write_stall_bound_kills_silence_not_progress() {
        // No bytes written for a whole stall window: the
        // write is abandoned (slow/dead consumer) instead of
        // pinning the outbound queue behind it forever.
        let progress = Arc::new(AtomicU64::new(0));
        assert!(
            await_write_progress(
                std::future::pending::<()>(),
                &progress,
                Duration::from_millis(30),
            )
            .await
            .is_none(),
            "stalled write must time out"
        );
        // A large frame on a slow link keeps making progress
        // and outlives several stall windows: never cut.
        let ticker = {
            let progress = progress.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    progress.fetch_add(4096, Ordering::SeqCst);
                }
            })
        };
        let done = await_write_progress(
            tokio::time::sleep(Duration::from_millis(160)),
            &progress,
            Duration::from_millis(60),
        )
        .await;
        ticker.abort();
        assert!(done.is_some(), "progressing write must complete");
        assert_eq!(WRITE_STALL_TIMEOUT, Duration::from_secs(30));
    }

    #[tokio::test]
    async fn serve_guard_drop_aborts_tasks_evicts_sessions_and_removes_files() {
        // Aborting/dropping the serve future must not leak
        // the spawned fan-out/revalidation/startup tasks,
        // leave sessions admitted with long RPCs running, or
        // leave the local credential/discovery pointing at a
        // dead listener. The guard is that cleanup; a
        // disarmed guard (normal shutdown) does none of it.
        use std::sync::atomic::AtomicBool;
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        async fn wait_flag(flag: &AtomicBool, what: &str) {
            for _ in 0..200 {
                if flag.load(Ordering::SeqCst) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("timed out waiting for {what}");
        }

        let home = tempfile::tempdir().unwrap();
        let auth = Arc::new(AuthManager::new(home.path().to_path_buf(), None));
        auth.write_local_credential().unwrap();
        crate::discovery::write_discovery(
            home.path(),
            "127.0.0.1:6767".parse().unwrap(),
            "test-server",
        )
        .unwrap();
        assert!(home.path().join("local-credential").exists());
        assert!(home.path().join("daemon-listen.json").exists());

        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
        let long_rpc_dropped = Arc::new(AtomicBool::new(false));
        let long_rpc = {
            let flag = DropFlag(long_rpc_dropped.clone());
            tokio::spawn(async move {
                let _flag = flag;
                std::future::pending::<()>().await;
            })
        };
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            long_rpc_tasks: vec![long_rpc.abort_handle()],
            ..Default::default()
        }));
        session
            .lock()
            .await
            .permissions
            .insert("daemon.read".to_string());
        // A second session whose lock is held across the
        // guard drop: synchronous eviction cannot take it,
        // so the spawned cleanup must evict it afterwards.
        let contended = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        {
            let mut conns = registry.lock().await;
            for session in [&session, &contended] {
                conns.insert(
                    Uuid::new_v4(),
                    ConnHandle {
                        tx: Out::channel(1024).out,
                        session: session.clone(),
                    },
                );
            }
        }
        let contended_lock = contended.lock().await;

        let tracked_dropped = Arc::new(AtomicBool::new(false));
        let tracked = {
            let flag = DropFlag(tracked_dropped.clone());
            tokio::spawn(async move {
                let _flag = flag;
                std::future::pending::<()>().await;
            })
        };
        let mut guard = ServeGuard::new(
            auth.clone(),
            home.path().to_path_buf(),
            registry.clone(),
            Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            Arc::new(crate::host_link::HostLinkManager::new(
                Arc::new(agents_core::HostRegistry::new(home.path())),
                "test-server".to_string(),
            )),
        );
        guard.track(tracked.abort_handle());
        drop(guard);

        // Synchronous cleanup: files removed, registry
        // drained, uncontended session evicted.
        assert!(!home.path().join("local-credential").exists());
        assert!(!home.path().join("daemon-listen.json").exists());
        assert!(registry.lock().await.is_empty());
        {
            let state = session.lock().await;
            assert!(state.closed && !state.authenticated && state.permissions.is_empty());
        }
        wait_flag(&tracked_dropped, "tracked task abort").await;
        wait_flag(&long_rpc_dropped, "long RPC abort via eviction").await;
        // Contended session evicts once its lock frees.
        drop(contended_lock);
        for _ in 0..200 {
            if contended.lock().await.closed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(contended.lock().await.closed);

        // Disarmed (normal shutdown already tore down): the
        // drop must not remove a later run's credential or
        // abort tasks it tracked.
        auth.write_local_credential().unwrap();
        let survivor_dropped = Arc::new(AtomicBool::new(false));
        let survivor = {
            let flag = DropFlag(survivor_dropped.clone());
            tokio::spawn(async move {
                let _flag = flag;
                std::future::pending::<()>().await;
            })
        };
        let mut guard = ServeGuard::new(
            auth.clone(),
            home.path().to_path_buf(),
            registry.clone(),
            Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            Arc::new(crate::host_link::HostLinkManager::new(
                Arc::new(agents_core::HostRegistry::new(home.path())),
                "test-server".to_string(),
            )),
        );
        guard.track(survivor.abort_handle());
        guard.disarm();
        drop(guard);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(home.path().join("local-credential").exists());
        assert!(!survivor_dropped.load(Ordering::SeqCst));
        survivor.abort();
    }

    #[test]
    fn outbound_budget_overflow_signals_and_refuses() {
        // One minimum-charged frame fills the whole budget.
        let channel = Out::channel(MIN_OUTBOUND_FRAME_BYTES);
        let out = channel.out;
        assert!(out.send(Outbound::Text("12345678".into())).is_ok());
        assert!(out.send(Outbound::Text("x".into())).is_err());
        assert!(*channel.overflow_rx.borrow());
        // Close frames still pass after overflow, charged
        // like any frame so the writer release pairs with it.
        assert!(out.send(Outbound::Close(1013, "slow".into())).is_ok());
        assert_eq!(
            channel.queued.load(std::sync::atomic::Ordering::SeqCst),
            2 * MIN_OUTBOUND_FRAME_BYTES
        );
    }

    #[tokio::test]
    async fn disconnect_evicts_before_writer_flush() {
        // The writer flush wait is bounded at 2s; eviction
        // behind it left a disconnected session authenticated
        // with long RPCs running for that window. With the
        // writer blocked, eviction + unregister (physical and
        // virtual channel) must complete first, and the queued
        // close frame must still flush once the writer runs.
        use std::sync::atomic::AtomicBool;
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
        let conn_id = Uuid::new_v4();
        let channel_id = Uuid::new_v4();
        let long_rpc_dropped = Arc::new(AtomicBool::new(false));
        let long_rpc = {
            let flag = DropFlag(long_rpc_dropped.clone());
            tokio::spawn(async move {
                let _flag = flag;
                std::future::pending::<()>().await;
            })
        };
        let channel_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            virtual_channel: true,
            ..Default::default()
        }));
        let channel = Out::channel(4096);
        let mut session_state = SessionState {
            authenticated: true,
            long_rpc_tasks: vec![long_rpc.abort_handle()],
            ..Default::default()
        };
        session_state.permissions.insert("daemon.read".to_string());
        session_state.channels.insert(
            "chan".to_string(),
            crate::rpc::VirtualChannel {
                session: channel_session.clone(),
                registry_id: channel_id,
                out: channel.out.clone(),
            },
        );
        let session = Arc::new(Mutex::new(session_state));
        {
            let mut conns = registry.lock().await;
            conns.insert(
                conn_id,
                ConnHandle {
                    tx: channel.out.clone(),
                    session: session.clone(),
                },
            );
            conns.insert(
                channel_id,
                ConnHandle {
                    tx: channel.out.clone(),
                    session: channel_session.clone(),
                },
            );
        }
        // Close frame queued behind the blocked writer.
        assert!(channel
            .out
            .send(Outbound::Close(close_code::AUTH_FAILED, "evicted".into()))
            .is_ok());
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let flushed = Arc::new(AtomicBool::new(false));
        let writer = {
            let flushed = flushed.clone();
            let mut rx = channel.rx;
            tokio::spawn(async move {
                let _ = release_rx.await;
                if matches!(rx.recv().await, Some(Outbound::Close(..))) {
                    flushed.store(true, Ordering::SeqCst);
                }
            })
        };
        let finish = tokio::spawn({
            let registry = registry.clone();
            let session = session.clone();
            async move {
                finish_connection(writer, &registry, conn_id, &session, channel.out).await;
            }
        });
        // Eviction lands while the writer is still blocked.
        for _ in 0..200 {
            if session.lock().await.closed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        {
            let state = session.lock().await;
            assert!(state.closed && !state.authenticated && state.permissions.is_empty());
        }
        assert!(channel_session.lock().await.closed);
        assert!(registry.lock().await.is_empty());
        for _ in 0..200 {
            if long_rpc_dropped.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            long_rpc_dropped.load(Ordering::SeqCst),
            "long RPC must abort before the flush, not after it"
        );
        assert!(!finish.is_finished(), "writer flush still blocked");
        assert!(!flushed.load(Ordering::SeqCst));
        // Release the writer: the queued close still flushes.
        let _ = release_tx.send(());
        tokio::time::timeout(Duration::from_secs(5), finish)
            .await
            .unwrap()
            .unwrap();
        assert!(flushed.load(Ordering::SeqCst));
    }
}

#[cfg(test)]
mod coalesce_tests {
    use super::*;

    fn queue(agent: &str) -> CoreEvent {
        CoreEvent::QueueChanged {
            agent_id: agent.into(),
        }
    }

    #[test]
    fn coalesce_keeps_last_queue_changed_per_agent() {
        let batch = vec![
            queue("a"),
            CoreEvent::AgentState {
                agent_id: "a".into(),
            },
            queue("b"),
            queue("a"),
            queue("a"),
            CoreEvent::AgentRemoved {
                agent_id: "b".into(),
            },
            queue("b"),
        ];
        let out = coalesce_queue_changed(batch);
        let kinds: Vec<String> = out
            .iter()
            .map(|e| match e {
                CoreEvent::QueueChanged { agent_id } => format!("queue:{agent_id}"),
                CoreEvent::AgentState { agent_id } => format!("state:{agent_id}"),
                CoreEvent::AgentRemoved { agent_id } => format!("removed:{agent_id}"),
                _ => "other".into(),
            })
            .collect();
        assert_eq!(
            kinds,
            ["state:a", "queue:a", "removed:b", "queue:b"],
            "only the last QueueChanged per agent survives, order kept"
        );
        assert!(coalesce_queue_changed(vec![]).is_empty());
        assert_eq!(coalesce_queue_changed(vec![queue("a")]).len(), 1);
    }
}

#[cfg(test)]
mod fanout_background_cache_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Resolve through the cache with a counting snapshot, so
    /// tests can prove a hit never snapshots.
    async fn resolve_counted(
        cache: &mut FanoutBackgroundCache,
        agent_id: &str,
        snapshot: Option<bool>,
        snapshots: &Arc<AtomicUsize>,
    ) -> bool {
        let snapshots = snapshots.clone();
        cache
            .resolve(agent_id, move || async move {
                snapshots.fetch_add(1, Ordering::SeqCst);
                snapshot
            })
            .await
    }

    fn all_agents_session(capabilities: &[&str]) -> SessionState {
        SessionState {
            authenticated: true,
            permissions: ["workspace.read".to_string()].into_iter().collect(),
            subscriptions: [None].into_iter().collect(),
            capabilities: capabilities.iter().map(|c| c.to_string()).collect(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn miss_snapshots_once_then_hits_never_snapshot() {
        let snapshots = Arc::new(AtomicUsize::new(0));
        let mut cache = FanoutBackgroundCache::new();
        // First event for the agent: one snapshot.
        assert!(resolve_counted(&mut cache, "bg", Some(true), &snapshots).await);
        assert_eq!(snapshots.load(Ordering::SeqCst), 1);
        // Every later event hits, whatever a fresh snapshot
        // would say.
        for _ in 0..5 {
            assert!(resolve_counted(&mut cache, "bg", Some(false), &snapshots).await);
        }
        assert_eq!(snapshots.load(Ordering::SeqCst), 1, "hits snapshot");
        // A different agent is its own miss.
        assert!(!resolve_counted(&mut cache, "fg", Some(false), &snapshots).await);
        assert_eq!(snapshots.load(Ordering::SeqCst), 2);
        // The hook/`agent.update` snapshot seeds the cache via
        // `observe`: gating that same event (and later ones)
        // snapshots zero more times.
        cache.observe("state", true);
        assert!(resolve_counted(&mut cache, "state", Some(false), &snapshots).await);
        assert_eq!(snapshots.load(Ordering::SeqCst), 2, "observe not reused");
    }

    #[tokio::test]
    async fn missing_agent_answers_false_without_caching() {
        let snapshots = Arc::new(AtomicUsize::new(0));
        let mut cache = FanoutBackgroundCache::new();
        assert!(!resolve_counted(&mut cache, "gone", None, &snapshots).await);
        // Not cached: a recreated background agent under the
        // same id re-snapshots and reads background.
        assert!(resolve_counted(&mut cache, "gone", Some(true), &snapshots).await);
        assert_eq!(snapshots.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn background_agent_stays_hidden_through_cache_and_removal() {
        let snapshots = Arc::new(AtomicUsize::new(0));
        let mut cache = FanoutBackgroundCache::new();
        let plain = all_agents_session(&[]);
        let capable = all_agents_session(&["background_agents"]);
        let background = resolve_counted(&mut cache, "bg", Some(true), &snapshots).await;
        assert!(
            !plain.may_receive_events("bg", background),
            "background agent leaked to a client without the capability"
        );
        assert!(capable.may_receive_events("bg", background));
        // The removal frame gates on the evicted flag: still
        // hidden from the plain client, no snapshot needed.
        let evicted = cache.evict("bg").expect("cached flag");
        assert!(!plain.may_receive_events("bg", evicted));
        assert!(capable.may_receive_events("bg", evicted));
        assert_eq!(snapshots.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn removed_then_recreated_id_re_snapshots() {
        let snapshots = Arc::new(AtomicUsize::new(0));
        let mut cache = FanoutBackgroundCache::new();
        assert!(resolve_counted(&mut cache, "a", Some(true), &snapshots).await);
        assert_eq!(cache.evict("a"), Some(true));
        // Recreated as a foreground agent: the old background
        // flag must not stick.
        assert!(!resolve_counted(&mut cache, "a", Some(false), &snapshots).await);
        assert_eq!(
            snapshots.load(Ordering::SeqCst),
            2,
            "recreate did not snapshot"
        );
        assert!(!resolve_counted(&mut cache, "a", Some(true), &snapshots).await);
        assert_eq!(snapshots.load(Ordering::SeqCst), 2);
        // Evicting an unknown id is a no-op miss.
        assert_eq!(cache.evict("never-seen"), None);
    }

    #[test]
    fn fanout_snapshots_only_for_recipient_or_hook() {
        let state = CoreEvent::AgentState {
            agent_id: "a".into(),
        };
        let attention = CoreEvent::Attention {
            agent_id: "a".into(),
            reason: "done".into(),
        };
        // No potential recipient and no hook recipient: no
        // snapshot for either snapshot-bearing event, whatever
        // the background cache holds.
        for known in [false, true] {
            assert!(!fanout_snapshot_needed(&state, false, false, known));
            assert!(!fanout_snapshot_needed(&attention, false, false, known));
        }
        // A hook recipient alone justifies the enriched
        // payload snapshot.
        assert!(fanout_snapshot_needed(&state, true, false, false));
        assert!(fanout_snapshot_needed(&attention, true, false, true));
        // A potential recipient: `agent.update` is the
        // snapshot, so AgentState always snapshots;
        // Attention only needs the background flag, so a
        // cached flag skips the snapshot.
        assert!(fanout_snapshot_needed(&state, false, true, true));
        assert!(fanout_snapshot_needed(&attention, false, true, false));
        assert!(!fanout_snapshot_needed(&attention, false, true, true));
        // Other events never take the hook snapshot (queue
        // snapshots are gated on actual recipients later).
        for event in [
            CoreEvent::AgentRemoved {
                agent_id: "a".into(),
            },
            CoreEvent::QueueChanged {
                agent_id: "a".into(),
            },
        ] {
            assert!(!fanout_snapshot_needed(&event, true, true, false));
        }
    }

    #[test]
    fn potential_recipient_check_is_the_foreground_superset() {
        // The pre-snapshot filter admits exactly the sessions
        // that could receive a foreground event; the
        // background flag only narrows it afterwards.
        let plain = all_agents_session(&[]);
        assert!(plain.may_receive_events("bg", false), "not potential");
        assert!(!plain.may_receive_events("bg", true));
        let capable = all_agents_session(&["background_agents"]);
        assert!(capable.may_receive_events("bg", false));
        assert!(capable.may_receive_events("bg", true));
        // Unauthenticated or unsubscribed sessions are not
        // potential recipients for any agent, so fan-out
        // snapshots nothing on their account.
        let unauthenticated = SessionState {
            subscriptions: [None].into_iter().collect(),
            ..Default::default()
        };
        assert!(!unauthenticated.may_receive_events("a", false));
        let unsubscribed = SessionState {
            authenticated: true,
            permissions: ["workspace.read".to_string()].into_iter().collect(),
            ..Default::default()
        };
        assert!(!unsubscribed.may_receive_events("a", false));
    }

    #[tokio::test]
    async fn cap_clears_whole_cache() {
        let snapshots = Arc::new(AtomicUsize::new(0));
        let mut cache = FanoutBackgroundCache::with_cap(2);
        cache.observe("a", true);
        cache.observe("b", false);
        // Updating an existing entry at the cap clears nothing.
        cache.observe("a", false);
        assert!(!resolve_counted(&mut cache, "a", Some(true), &snapshots).await);
        assert!(!resolve_counted(&mut cache, "b", Some(true), &snapshots).await);
        assert_eq!(snapshots.load(Ordering::SeqCst), 0);
        // A new id at the cap clears every entry, then lands.
        cache.observe("c", true);
        assert!(resolve_counted(&mut cache, "c", Some(false), &snapshots).await);
        assert_eq!(
            snapshots.load(Ordering::SeqCst),
            0,
            "new entry lost in clear"
        );
        assert!(resolve_counted(&mut cache, "a", Some(true), &snapshots).await);
        assert!(!resolve_counted(&mut cache, "b", Some(false), &snapshots).await);
        assert_eq!(
            snapshots.load(Ordering::SeqCst),
            2,
            "cap did not clear the old entries"
        );
    }
}

#[cfg(test)]
mod bounds_tests {
    use super::*;

    #[test]
    fn binary_frame_budget_is_a_window_not_a_lifetime_cap() {
        let start = std::time::Instant::now();
        let mut window = BinaryFrameWindow::default();
        // At the frame cap inside one window: accepted.
        for _ in 0..MAX_BINARY_FRAMES_PER_WINDOW {
            assert!(window.charge(1, start));
        }
        // One more inside the window: flood, close.
        assert!(!window.charge(1, start));
        // After the window the budget resets: a long-lived
        // connection is not killed for lifetime totals.
        let later = start + BINARY_FRAME_WINDOW;
        for _ in 0..MAX_BINARY_FRAMES_PER_WINDOW {
            assert!(window.charge(1, later));
        }
        assert!(!window.charge(1, later));
        // Byte budget binds inside a window too, and also
        // resets with it.
        let mut bytes = BinaryFrameWindow::default();
        assert!(bytes.charge(MAX_BINARY_BYTES_PER_WINDOW, start));
        assert!(!bytes.charge(1, start));
        assert!(bytes.charge(MAX_BINARY_BYTES_PER_WINDOW, later));
    }

    #[test]
    fn coalesced_log_suppresses_repeats_and_reports_count() {
        let start = std::time::Instant::now();
        let mut log = CoalescedLog::new(Duration::from_secs(60));
        assert_eq!(log.check(start), Some(0), "first occurrence logs");
        for i in 1..=5 {
            assert_eq!(
                log.check(start + Duration::from_secs(i)),
                None,
                "repeat inside the window is suppressed"
            );
        }
        assert_eq!(
            log.check(start + Duration::from_secs(60)),
            Some(5),
            "first occurrence after the window logs with the suppressed count"
        );
        assert_eq!(
            log.check(start + Duration::from_secs(61)),
            None,
            "the new window suppresses again"
        );
        assert_eq!(log.check(start + Duration::from_secs(120)), Some(1));
    }

    #[test]
    fn fanout_errors_invalidate_instead_of_synthesizing_empty() {
        // Agent snapshot race: invalidation frame, not a
        // dropped update and not a fabricated agent row.
        let message = agent_invalidated_message("a1");
        assert_eq!(message["type"], "agent.invalidated");
        assert_eq!(message["payload"]["agentId"], "a1");
        assert_eq!(message["payload"]["invalidated"], true);
        assert!(message["payload"].get("agent").is_none());

        // Queue read error with a descriptor: invalidation
        // carrying the real held/cursor, so clients refetch
        // instead of clearing held rows.
        let descriptor = agents_core::QueueSnapshotDescriptor {
            agent_id: "a1".to_string(),
            held: true,
            cursor: "cursor-1".to_string(),
            cached_bytes: 10,
        };
        let payload = queue_error_payload("a1", Some(&descriptor));
        assert_eq!(payload["invalidated"], true);
        assert_eq!(payload["held"], true);
        assert_eq!(payload["cursor"], "cursor-1");
        assert_eq!(payload["messages"], json!([]));

        // Without a descriptor the invalidation still marks
        // itself; it never reads as a real empty snapshot.
        let payload = queue_error_payload("a1", None);
        assert_eq!(payload["invalidated"], true);
        assert_eq!(payload["agentId"], "a1");
        assert!(payload["cursor"].is_null());
    }

    #[test]
    fn background_cache_peek_does_not_evict() {
        let mut cache = FanoutBackgroundCache::new();
        assert_eq!(cache.peek("a"), None);
        cache.observe("a", true);
        assert_eq!(cache.peek("a"), Some(true));
        assert_eq!(cache.peek("a"), Some(true), "peek evicted the flag");
        assert_eq!(cache.evict("a"), Some(true));
        assert_eq!(cache.peek("a"), None);
    }
}
