//! Session-layer RPC dispatch: dotted-namespace requests over `AgentsCore`.
//!
//! This module owns no business logic — every operation delegates to
//! `AgentsCore`. It only translates wire JSON into core calls and core
//! results back into wire JSON, per `docs/rpc-namespacing.md`.
//!
//! Admission (issue #8, `docs/permissions.md`): a connection starts
//! unauthenticated. Before admission the only accepted messages are
//! `hello` (with `auth` of kind `password` / `localCredential` /
//! `credential`) and `daemon.auth.pairing.redeem.request`; anything else
//! closes the socket with code 4002, and the daemon sends no session
//! data before admission. Auth failure closes 4401 (preceded by
//! `hello.rejected` when the client can parse it), throttling closes
//! 1013, and the server closes 4001 when hello does not arrive in time.
//! Post-admission every RPC checks the session's effective permissions
//! (principal grants attenuated by `hello.sessionPermissions`); denial
//! is `rpc_error` code `permission_denied`.
//!
//! Permission mapping: `agent.list/logs/subscribe`,
//! `agent.queue.list`, and `agent.timeline.set_subscription` need
//! `workspace.read|hub.execute`;
//! `agent.create/run/prompt/provider.switch/queue.withdraw/queue.promote/timeline.rewind/stop/archive`
//! need `workspace.write|hub.execute`; `agent.delete` needs
//! `workspace.write`;
//! `agent.unsubscribe` needs none; `schedule.list` needs
//! `workspace.read|automation.manage|hub.execute` and schedule
//! mutations (`schedule.create/update/pause/resume/delete`) need
//! `automation.manage|hub.execute` — `workspace.write` alone does
//! not manage automation (docs/permissions.md);
//! `workspace.script.run` needs `workspace.write` only (no
//! `hub.execute` alternative: arbitrary `package.json`
//! script execution, like `agent.delete`);
//! `workspace.pin.set` and label mutations
//! (`workspace.labels.create/update/delete/set`) need
//! `workspace.manage`, `workspace.labels.list` needs
//! `workspace.read|hub.execute`; `ping`, `server.info`, and
//! `daemon.config.get` need `daemon.read` (config reads are
//! redacted); `daemon.config.update` needs `daemon.manage`;
//! `daemon.auth.pairing.create`, `credential.revoke`,
//! `principal.list`, `principal.revoke` need `access.manage` (self-revoke
//! of one's own credential excepted); `daemon.auth.password.set` needs
//! both `daemon.manage` and `access.manage`.
//!
//! A request may also arrive wrapped as `{type:"session", message:{…}}`,
//! the TS daemon's envelope; both shapes are accepted.

use crate::auth::{
    expand_preset, owner_permissions, validate_permissions, AuthManager, Authenticated, CommitGate,
    IssuerBinding, PrincipalKind, DEFAULT_INVITATION_TTL_SECS, MAX_INVITATION_TTL_SECS,
    PERM_ACCESS_MANAGE, PERM_AUTOMATION_MANAGE, PERM_DAEMON_MANAGE, PERM_DAEMON_READ,
    PERM_HUB_EXECUTE, PERM_TUNNEL_MANAGE, PERM_WORKSPACE_MANAGE, PERM_WORKSPACE_READ,
    PERM_WORKSPACE_WRITE,
};
use crate::protocol::{
    agent_json, queue_invalidated_json, queue_snapshot_json_bounded, queue_snapshot_oversize,
    queue_unchanged_json, queued_message_json, rpc_error, rpc_response,
    server_info_payload_with_auth, session_wrap, valid_msg_type, valid_request_id, HelloMessage,
    InboundMessage, ServerInfoAuth,
};
use agents_core::provider::AgentSessionConfig;
use agents_core::timeline::{DEFAULT_FETCH_PAGE, MAX_FETCH_PAGE};
use agents_core::AgentsCore;
use serde::Deserialize as _;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex};
use tokio_tungstenite::tungstenite::Utf8Bytes;
use uuid::Uuid;

/// WebSocket close codes used by the auth layer.
pub mod close_code {
    /// Hello did not arrive / admission did not complete in time.
    pub const HELLO_TIMEOUT: u16 = 4001;
    /// Invalid hello, or a non-hello message before admission.
    pub const INVALID_HELLO: u16 = 4002;
    /// Authentication failed / session evicted.
    pub const AUTH_FAILED: u16 = 4401;
    /// Verify queue full (try again later).
    pub const THROTTLED: u16 = 1013;
}

/// One outbound unit for a connection's writer task.
#[derive(Debug, Clone)]
pub enum Outbound {
    /// Serialized frame text, shared (`Utf8Bytes` is
    /// `Bytes`-backed): fan-out serializes a frame once and
    /// clones the handle per recipient instead of copying a
    /// whole queue snapshot per connection, and the writer
    /// hands it to tungstenite without another copy. Budget
    /// accounting still charges every recipient the full
    /// frame length (see `Outbound::byte_len`).
    Text(Utf8Bytes),
    /// WebSocket pong answering a peer ping. Explicit because with a
    /// split sink/stream tungstenite's auto-pong only flushes on the
    /// next outbound write, which an idle connection may not have;
    /// host-link keepalive depends on a prompt pong.
    Pong(Vec<u8>),
    /// Server keepalive ping; the peer's pong resets the idle
    /// deadline in the reader loop.
    Ping(Vec<u8>),
    Close(u16, String),
}

/// Byte budget for one connection's queued outbound frames
/// (docs/timeline-sync.md: the daemon closes a socket whose outbound
/// buffer passes 64 MiB; kernel contract constant).
pub const MAX_OUTBOUND_QUEUED_BYTES: usize =
    agents_config::physical_socket::MAX_PHYSICAL_SOCKET_BUFFERED_BYTES as usize;

/// Serialized ceiling for one non-`wholeTurns` `agent.logs`
/// response: the 64 MiB outbound frame budget. A plain page
/// (limit up to 1000 rows, `items` duplicating `rows`) could
/// serialize past what one frame can queue, and `send`'s
/// capped writer then overflow-closed the connection instead
/// of answering. Past this ceiling the handler refuses
/// retryable `resource_limit` (retry with a smaller `limit`)
/// and the connection stays alive. `wholeTurns` pages are
/// unchanged: the store already sheds whole turns at its own
/// 64 MiB safety ceiling (`MAX_WHOLE_TURN_PAGE_BYTES`), and a
/// single turn larger than that still returns alone.
pub const MAX_AGENT_LOGS_PAGE_BYTES: usize = MAX_OUTBOUND_QUEUED_BYTES;

/// Whether a built `agent.logs` response passes
/// [`MAX_AGENT_LOGS_PAGE_BYTES`] (ceiling injectable for
/// tests). `whole_turns` never trips it (see the constant).
/// Serialized length is measured with the capped counting
/// writer, so an over-ceiling page costs a bounded prefix
/// walk, not a second full serialization.
fn agent_logs_page_over_ceiling(response: &Value, whole_turns: bool, ceiling: usize) -> bool {
    !whole_turns && agents_core::serialized_len_capped(response, ceiling) > ceiling
}

/// Minimum bytes charged per outbound frame against the queued
/// budget, whatever the payload: a queued frame costs queue
/// slots, allocation, and writer work even when empty, so a
/// flood of empty pongs (peer ping spam) or tiny texts must
/// trip the budget instead of queueing without bound at
/// zero charged bytes each.
pub const MIN_OUTBOUND_FRAME_BYTES: usize = 128;

/// Daemon-wide queued outbound cap across every physical
/// socket: 4x the per-socket budget. Per-socket caps alone
/// scale with connection count (256 sockets x 64 MiB), so a
/// flood of slow consumers could pin unbounded memory; this
/// bounds the total while leaving one socket its full
/// per-socket headroom whenever the daemon is otherwise idle.
/// A frame that would pass it overflows only its own sender
/// (that connection/channel closes), like a per-socket trip.
pub const MAX_GLOBAL_OUTBOUND_QUEUED_BYTES: usize = 4 * MAX_OUTBOUND_QUEUED_BYTES;

/// Daemon-wide inbound parse/dispatch byte budget: admitted
/// frames are charged their estimated parse expansion (raw
/// text + `Value` tree, pre-scanned by
/// `agents_core::parse_budget::estimate_json_parse_charge`)
/// while being parsed and dispatched, and spawned-RPC body
/// clones (long RPCs and mutating inline RPCs alike) are
/// charged again for the spawned task's lifetime.
/// Charging raw length alone let a number-dense 100 MiB frame
/// expand past 1 GiB inside a 256 MiB budget, in parallel
/// across sockets; the expansion charge tracks retained
/// memory instead. The account is the process-wide parse
/// budget shared with host-link and plugin readers
/// (`agents_core::parse_budget::shared_parse_budget`), sized
/// so one maximum string-heavy frame plus its spawned-RPC
/// clone still fits alone. Try-acquire only: past the cap
/// the frame is refused (close 1013 before parse,
/// `resource_limit` for a spawned-RPC clone) instead of
/// queueing. Pre-admission frames
/// (hello/pairing, already capped at 64 KiB) are exempt so
/// admission always works.
pub const MAX_GLOBAL_INBOUND_BYTES: usize = agents_core::parse_budget::MAX_SHARED_PARSE_BYTES;

/// Shared inbound account (see [`MAX_GLOBAL_INBOUND_BYTES`]).
pub type GlobalInbound = agents_core::parse_budget::ParseBudget;

/// RAII charge against [`GlobalInbound`].
pub type InboundGuard = agents_core::parse_budget::ParseGuard;

/// Retained-size charge for a parsed body about to be cloned
/// into a spawned RPC task, priced by the core's shared
/// retained estimator (`agents_core::retained_len_capped`):
/// 128 B per container plus 64 B per scalar/string/key node
/// and string content, mirroring the parse-budget charge the
/// original frame already paid. The daemon-local walk this
/// replaces charged 64 B per container and no node charge
/// for map keys, undercounting container/map-dense bodies
/// (`[[],[],…]`, `{"k0":null,…}`) by ~2x against the memory
/// the clone actually retains. Capped at the daemon-wide
/// budget: a body past it returns the `cap + 1` sentinel and
/// the global try-acquire refuses without a full walk.
fn estimate_value_bytes(value: &Value) -> usize {
    agents_core::retained_len_capped(value, MAX_GLOBAL_INBOUND_BYTES)
}

/// Shared daemon-wide outbound account (see
/// [`MAX_GLOBAL_OUTBOUND_QUEUED_BYTES`]). Lock order is
/// always per-socket budget lock, then this lock.
#[derive(Debug)]
pub struct GlobalOutbound {
    queued: AtomicUsize,
    budget: usize,
    /// Guaranteed per-physical-connection floor (see
    /// [`OUTBOUND_FLOOR_BYTES`]).
    floor: usize,
    /// Physical budgets currently registered against this
    /// account; borrowing reserves one floor for each other
    /// registered socket.
    physicals: AtomicUsize,
    lock: std::sync::Mutex<()>,
}

impl GlobalOutbound {
    pub fn new(budget: usize) -> Arc<Self> {
        Self::with_floor(budget, OUTBOUND_FLOOR_BYTES)
    }

    pub fn with_floor(budget: usize, floor: usize) -> Arc<Self> {
        Arc::new(GlobalOutbound {
            queued: AtomicUsize::new(0),
            budget,
            floor,
            physicals: AtomicUsize::new(0),
            lock: std::sync::Mutex::new(()),
        })
    }

    pub fn queued_bytes(&self) -> usize {
        self.queued.load(Ordering::SeqCst)
    }
}

/// Shared queued-byte budget for one physical socket. The
/// physical session and every virtual channel admitted on it
/// reserve against the same counter, so 64 channels cannot each
/// buffer a full 64 MiB behind one slow consumer — the total
/// queued on the socket is what the budget bounds. The lock
/// serializes reserve/enqueue against overflow marking and
/// drain-release, so a frame can never be counted after its
/// channel's forwarder has drained and released the queue.
struct OutBudget {
    queued: Arc<AtomicUsize>,
    budget: usize,
    lock: std::sync::Mutex<()>,
    /// Daemon-wide account this socket also reserves against
    /// (`None` in unit tests / standalone channels).
    global: Option<Arc<GlobalOutbound>>,
    /// The physical writer task has exited (close flushed,
    /// write error/stall, abort): every later send refuses,
    /// Close included, so no reservation is charged into a
    /// queue nobody drains. Set under `lock` by
    /// `OutState::close_writer_queue`, which drains and releases
    /// the frames still queued at exit in the same critical
    /// section — queued behind a close frame or a stalled
    /// write, they otherwise leaked their daemon-wide
    /// reservation for the life of the process.
    dead: AtomicBool,
}

impl Drop for OutBudget {
    fn drop(&mut self) {
        // The physical socket is gone: its floor reserve lifts
        // for the remaining borrowers.
        if let Some(global) = &self.global {
            global.physicals.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl OutBudget {
    fn release(&self, bytes: usize) {
        let _guard = self.lock.lock().unwrap();
        let queued = self.queued.load(Ordering::SeqCst);
        self.queued
            .store(queued.saturating_sub(bytes), Ordering::SeqCst);
        if let Some(global) = &self.global {
            let _global_guard = global.lock.lock().unwrap();
            let global_queued = global.queued.load(Ordering::SeqCst);
            global
                .queued
                .store(global_queued.saturating_sub(bytes), Ordering::SeqCst);
        }
    }

    /// Whether `len` more bytes may be admitted on top of
    /// `global_base` (current global queued minus any
    /// reservation being replaced), landing this socket at
    /// `new_socket_queued`. Caller holds both locks.
    ///
    /// Fairness: a frame landing within this socket's
    /// guaranteed floor needs only the hard daemon-wide cap.
    /// A borrowing frame (landing past the floor) must also
    /// leave one floor reserved for every other registered
    /// physical socket, so slow consumers borrowing the
    /// global budget cannot starve a quiet socket below its
    /// floor. With one socket registered the reserve is
    /// zero and borrowing reaches the full global budget.
    fn global_fits(&self, global_base: usize, len: usize, new_socket_queued: usize) -> bool {
        match &self.global {
            None => true,
            Some(global) => {
                let landed = global_base.saturating_add(len);
                if landed > global.budget {
                    return false;
                }
                if new_socket_queued <= global.floor {
                    return true;
                }
                let others = global.physicals.load(Ordering::SeqCst).saturating_sub(1);
                let reserve = global.floor.saturating_mul(others).min(global.budget);
                landed <= global.budget - reserve
            }
        }
    }

    fn global_queued(&self) -> usize {
        self.global
            .as_ref()
            .map_or(0, |global| global.queued.load(Ordering::SeqCst))
    }

    /// Set both counters (caller holds both locks).
    fn set_queued(&self, queued: usize, global_queued: usize) {
        self.queued.store(queued, Ordering::SeqCst);
        if let Some(global) = &self.global {
            global.queued.store(global_queued, Ordering::SeqCst);
        }
    }

    fn lock_global(&self) -> Option<std::sync::MutexGuard<'_, ()>> {
        self.global
            .as_ref()
            .map(|global| global.lock.lock().unwrap())
    }
}

/// Bounded outbound sender: queued bytes are accounted on send and
/// released by the writer (or channel forwarder) after each frame
/// is written/forwarded. A frame that would pass the budget is
/// refused and flips this sender's overflow signal so the
/// connection (or virtual channel) closes instead of buffering
/// without bound for a slow consumer. Overflow is per-sender even
/// when the budget is shared: a virtual channel that trips the
/// shared budget closes alone, siblings and the physical socket
/// keep the headroom its drained queue releases. Close frames
/// always pass (never refused for overflow or budget), but
/// they are still charged like any frame so the writer's /
/// forwarder's release of `byte_len` matches the reservation
/// instead of stealing another frame's headroom.
#[derive(Clone)]
pub struct Out {
    tx: mpsc::UnboundedSender<Outbound>,
    state: OutState,
}

/// Budget + overflow state of one outbound queue, without the
/// queue sender: a channel forwarder and the physical writer
/// task hold this (not an `Out` clone) so their receivers
/// still observe every real sender dropping — holding an
/// `Out` would keep the queue open forever once the
/// connection task is aborted and the registry drained.
#[derive(Clone)]
pub(crate) struct OutState {
    budget_state: Arc<OutBudget>,
    overflowed: Arc<AtomicBool>,
    overflow_tx: watch::Sender<bool>,
}

impl OutState {
    pub(crate) fn release(&self, bytes: usize) {
        self.budget_state.release(bytes);
    }

    /// Mark overflowed without a budget trip: the forwarder is
    /// exiting, so later sends refuse instead of counting bytes
    /// into a queue nobody drains.
    fn mark_overflowed(&self) {
        let _guard = self.budget_state.lock.lock().unwrap();
        self.overflowed.store(true, Ordering::SeqCst);
        let _ = self.overflow_tx.send(true);
    }

    /// The physical writer task is exiting: mark the shared
    /// budget dead and drain-release every frame still queued
    /// on `rx`, atomically against racing sends (same lock
    /// order as `send`). Frames queued behind a close frame
    /// or a stalled write are never written; without this
    /// their per-socket and daemon-wide reservations leaked.
    /// Also flips this sender's overflow signal so the reader
    /// loop stops instead of dispatching into a dead socket.
    /// Virtual-channel queues sharing the budget are not
    /// drained here: their forwarders release each frame via
    /// `send_replacing`'s dead path or their own exit drain.
    pub(crate) fn close_writer_queue(&self, rx: &mut mpsc::UnboundedReceiver<Outbound>) {
        let _guard = self.budget_state.lock.lock().unwrap();
        let _global_guard = self.budget_state.lock_global();
        self.budget_state.dead.store(true, Ordering::SeqCst);
        self.overflowed.store(true, Ordering::SeqCst);
        let _ = self.overflow_tx.send(true);
        let mut drained = 0usize;
        while let Ok(frame) = rx.try_recv() {
            drained = drained.saturating_add(frame.byte_len());
        }
        if drained > 0 {
            let queued = self.budget_state.queued.load(Ordering::SeqCst);
            let global_queued = self.budget_state.global_queued();
            self.budget_state.set_queued(
                queued.saturating_sub(drained),
                global_queued.saturating_sub(drained),
            );
        }
    }
}

impl std::fmt::Debug for Out {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Out")
            .field("queued", &self.queued_bytes())
            .field("budget", &self.budget_bytes())
            .finish_non_exhaustive()
    }
}

pub struct OutChannel {
    pub out: Out,
    pub rx: mpsc::UnboundedReceiver<Outbound>,
    pub queued: Arc<AtomicUsize>,
    pub overflow_rx: watch::Receiver<bool>,
}

impl Out {
    pub fn channel(budget: usize) -> OutChannel {
        Self::channel_with_global(budget, None)
    }

    /// A physical socket's outbound queue, also reserving
    /// against the daemon-wide account.
    pub fn channel_with_global(budget: usize, global: Option<Arc<GlobalOutbound>>) -> OutChannel {
        if let Some(global) = &global {
            global.physicals.fetch_add(1, Ordering::SeqCst);
        }
        Self::channel_with_budget(Arc::new(OutBudget {
            queued: Arc::new(AtomicUsize::new(0)),
            budget,
            lock: std::sync::Mutex::new(()),
            global,
            dead: AtomicBool::new(false),
        }))
    }

    /// A new outbound queue (a virtual channel) reserving
    /// against this sender's budget instead of a fresh one.
    pub fn channel_sharing_budget(&self) -> OutChannel {
        Self::channel_with_budget(self.state.budget_state.clone())
    }

    fn channel_with_budget(budget_state: Arc<OutBudget>) -> OutChannel {
        let (tx, rx) = mpsc::unbounded_channel();
        let (overflow_tx, overflow_rx) = watch::channel(false);
        OutChannel {
            out: Out {
                tx,
                state: OutState {
                    budget_state: budget_state.clone(),
                    overflowed: Arc::new(AtomicBool::new(false)),
                    overflow_tx,
                },
            },
            rx,
            queued: budget_state.queued.clone(),
            overflow_rx,
        }
    }

    #[allow(clippy::result_unit_err)] // Err(()) means refused/overflow; no detail to carry.
    pub fn send(&self, outbound: Outbound) -> Result<(), ()> {
        let len = outbound.byte_len();
        let is_close = matches!(outbound, Outbound::Close(..));
        // Reserve + enqueue atomically against overflow marking:
        // a sender that passed the overflow check has its frame
        // in the queue before any drain-release can run.
        let _guard = self.state.budget_state.lock.lock().unwrap();
        let _global_guard = self.state.budget_state.lock_global();
        if self.state.budget_state.dead.load(Ordering::SeqCst) {
            // Writer gone: even a Close frame is undeliverable
            // and must not charge a reservation nobody releases.
            return Err(());
        }
        if self.state.overflowed.load(Ordering::SeqCst) && !is_close {
            return Err(());
        }
        let queued = self.state.budget_state.queued.load(Ordering::SeqCst);
        let global_queued = self.state.budget_state.global_queued();
        if !is_close
            && (queued.saturating_add(len) > self.state.budget_state.budget
                || !self.state.budget_state.global_fits(
                    global_queued,
                    len,
                    queued.saturating_add(len),
                ))
        {
            self.state.overflowed.store(true, Ordering::SeqCst);
            let _ = self.state.overflow_tx.send(true);
            return Err(());
        }
        // Charged even for Close (bypass is refusal-only): the
        // release after the frame is written/forwarded/drained
        // subtracts the same `byte_len`.
        self.state
            .budget_state
            .set_queued(queued + len, global_queued + len);
        if self.tx.send(outbound).is_err() {
            // Roll back to the pre-reservation counters exactly:
            // subtracting `len` again would steal a sibling
            // frame's reservation (double-subtract).
            self.state.budget_state.set_queued(queued, global_queued);
            return Err(());
        }
        Ok(())
    }

    /// Best-effort send that never trips this sender's
    /// overflow: if the frame does not fit the remaining
    /// budget it is dropped silently. For the channel-closed
    /// notice after a budget overflow — reporting one channel's
    /// overflow must not overflow (and close) the physical
    /// socket it is reported on.
    fn send_if_fits(&self, outbound: Outbound) -> bool {
        let len = outbound.byte_len();
        let _guard = self.state.budget_state.lock.lock().unwrap();
        let _global_guard = self.state.budget_state.lock_global();
        if self.state.overflowed.load(Ordering::SeqCst)
            || self.state.budget_state.dead.load(Ordering::SeqCst)
        {
            return false;
        }
        let queued = self.state.budget_state.queued.load(Ordering::SeqCst);
        let global_queued = self.state.budget_state.global_queued();
        if queued.saturating_add(len) > self.state.budget_state.budget
            || !self
                .state
                .budget_state
                .global_fits(global_queued, len, queued.saturating_add(len))
        {
            return false;
        }
        self.state
            .budget_state
            .set_queued(queued + len, global_queued + len);
        if self.tx.send(outbound).is_err() {
            self.state.budget_state.set_queued(queued, global_queued);
            return false;
        }
        true
    }

    /// Send `outbound` on this (physical) queue in place of a
    /// virtual-channel frame that reserved `replaced_bytes` on
    /// the shared budget: the reservation transfers atomically
    /// to the wrapped frame, so forwarding never double-counts
    /// and envelope overhead alone cannot trip the physical
    /// overflow. If the wrapped frame still does not fit, the
    /// channel sender (`on_overflow`) is marked overflowed —
    /// the channel closes, the physical socket does not.
    fn send_replacing(
        &self,
        outbound: Outbound,
        replaced_bytes: usize,
        on_overflow: &OutState,
    ) -> Result<(), ()> {
        debug_assert!(Arc::ptr_eq(
            &self.state.budget_state,
            &on_overflow.budget_state
        ));
        let len = outbound.byte_len();
        let _guard = self.state.budget_state.lock.lock().unwrap();
        let _global_guard = self.state.budget_state.lock_global();
        let queued = self.state.budget_state.queued.load(Ordering::SeqCst);
        let base = queued.saturating_sub(replaced_bytes);
        let global_base = self
            .state
            .budget_state
            .global_queued()
            .saturating_sub(replaced_bytes);
        if self.state.overflowed.load(Ordering::SeqCst)
            || self.state.budget_state.dead.load(Ordering::SeqCst)
        {
            // Physical queue already overflowed/closing, or its
            // writer is gone: still release the channel frame's
            // reservation so the shared counter never leaks it.
            self.state.budget_state.set_queued(base, global_base);
            return Err(());
        }
        if base.saturating_add(len) > self.state.budget_state.budget
            || !self
                .state
                .budget_state
                .global_fits(global_base, len, base.saturating_add(len))
        {
            // The channel frame's reservation is released with
            // the refusal; its forwarder drains the rest.
            self.state.budget_state.set_queued(base, global_base);
            on_overflow.overflowed.store(true, Ordering::SeqCst);
            let _ = on_overflow.overflow_tx.send(true);
            return Err(());
        }
        self.state
            .budget_state
            .set_queued(base + len, global_base + len);
        if self.tx.send(outbound).is_err() {
            self.state.budget_state.set_queued(base, global_base);
            return Err(());
        }
        Ok(())
    }

    /// Release `bytes` previously reserved by a send on this
    /// budget (writer wrote the frame, forwarder forwarded or
    /// drained it).
    pub fn release(&self, bytes: usize) {
        self.state.release(bytes);
    }

    /// Budget/overflow state without the queue sender, for
    /// the writer task (see [`OutState`]).
    pub(crate) fn writer_state(&self) -> OutState {
        self.state.clone()
    }

    /// Bytes currently queued against the shared budget.
    pub fn queued_bytes(&self) -> usize {
        self.state.budget_state.queued.load(Ordering::SeqCst)
    }

    pub fn budget_bytes(&self) -> usize {
        self.state.budget_state.budget
    }

    /// Bytes a new frame could still reserve right now: the
    /// tighter of the per-socket and daemon-wide remaining
    /// budgets. A snapshot, not a reservation — `send`
    /// re-checks under the locks — used to bound
    /// serialization work before it starts (see `send`).
    fn remaining_capacity(&self) -> usize {
        let budget = &self.state.budget_state;
        let per_socket = budget
            .budget
            .saturating_sub(budget.queued.load(Ordering::SeqCst));
        match &budget.global {
            Some(global) => per_socket.min(
                global
                    .budget
                    .saturating_sub(global.queued.load(Ordering::SeqCst)),
            ),
            None => per_socket,
        }
    }

    fn is_dead_or_overflowed(&self) -> bool {
        self.state.overflowed.load(Ordering::SeqCst)
            || self.state.budget_state.dead.load(Ordering::SeqCst)
    }

    /// Trip overflow exactly as an over-budget `send` does,
    /// for a frame refused before queueing (oversize at
    /// serialization time): the connection/channel closes
    /// instead of silently dropping the reply.
    fn mark_overflowed(&self) {
        self.state.mark_overflowed();
    }
}

impl Outbound {
    /// Bytes charged against the outbound budget for this
    /// frame: payload length with a per-frame minimum (see
    /// `MIN_OUTBOUND_FRAME_BYTES`), Close included. Every
    /// reserve path charges this and every release path
    /// subtracts this, so accounting stays paired.
    pub fn byte_len(&self) -> usize {
        let payload = match self {
            Outbound::Text(text) => text.len(),
            Outbound::Pong(payload) | Outbound::Ping(payload) => payload.len(),
            // Close payload on the wire: 2-byte code + reason.
            Outbound::Close(_, reason) => reason.len() + 2,
        };
        payload.max(MIN_OUTBOUND_FRAME_BYTES)
    }
}

/// A live connection as seen by the registry (fan-out, eviction).
#[derive(Clone)]
pub struct ConnHandle {
    pub tx: Out,
    pub session: Arc<Mutex<SessionState>>,
}

pub type SessionRegistry = Arc<Mutex<HashMap<Uuid, ConnHandle>>>;

/// One admitted virtual session (multiplexed channel) on a physical
/// connection: isolated subscriptions and attenuated grants under the
/// physical link principal (docs/connected-hosts.md). Replies and
/// fan-out events for the channel are wrapped in
/// `{type:"session",channelId,message}` envelopes by the forwarding
/// task behind `out`; the channel is also registered in the session
/// registry under `registry_id` so event fan-out reaches it.
#[derive(Debug, Clone)]
pub struct VirtualChannel {
    pub session: Arc<Mutex<SessionState>>,
    pub registry_id: Uuid,
    pub out: Out,
}

/// Simultaneous virtual channels admitted on one physical link.
pub const MAX_VIRTUAL_CHANNELS: usize = 64;

/// Per-connection session state: hello identity, admission, subscriptions.
/// `Debug` is manual: `pending_bearer` is a credential and must
/// never reach a log line through a derived impl.
#[derive(Default)]
pub struct SessionState {
    pub client_id: Option<String>,
    pub client_type: Option<String>,
    pub protocol_version: Option<u32>,
    /// Hello capabilities, stored at admission (and refreshed on
    /// re-hello). Gates: `agent_active_turn_behaviors`,
    /// `background_agents` (docs/agent-lifecycle.md).
    pub capabilities: HashSet<String>,
    /// Subscribed agent ids; `None` means "all agents".
    pub subscriptions: HashSet<Option<String>>,
    pub conn_id: Option<Uuid>,
    /// Peer IP of the physical socket (attempt-limiter
    /// per-source accounting); `None` for virtual channels.
    pub peer_ip: Option<std::net::IpAddr>,
    /// Admission deadline for this physical socket (set by
    /// the reader loop, same instant its hello timer uses).
    /// Pre-admission limiter waits (hello password, pairing
    /// redeem) pass the remainder so the wait cannot outlive
    /// the deadline the reader timer cannot enforce while a
    /// frame is being handled. `None` on virtual channels
    /// (already admitted) and in tests that do not set it;
    /// authenticated callers ignore it either way.
    pub hello_deadline: Option<tokio::time::Instant>,
    /// Admission completed (hello accepted, or auth disabled).
    pub authenticated: bool,
    pub principal_id: Option<String>,
    /// Qualified routed producer for a virtual session
    /// (docs/connected-hosts.md); `None` direct. Reported as
    /// `server_info.sourceId` and used as the `host.add` producer.
    pub source_id: Option<String>,
    pub credential_id: Option<String>,
    /// `password` | `localCredential` | `credential`
    pub auth_kind: Option<String>,
    /// Digest of the password epoch this session admitted
    /// under (`password` auth only; never the raw epoch,
    /// which embeds the bcrypt hash). The revalidation tick
    /// evicts when it no longer matches the current epoch:
    /// an external password rotation/clear ends live
    /// password sessions the same way an internal
    /// `daemon.auth.password.set` does.
    pub password_epoch_digest: Option<String>,
    /// SHA-256 of the local-credential token this session
    /// proved (`localCredential` auth only; never the token).
    /// An invitation minted by this session binds to it, so a
    /// restart's fresh local credential kills the code.
    pub local_credential_hash: Option<String>,
    /// Typed principal kind (`device`/`service`) for credential
    /// admission; `None` on owner paths. Service sessions may not
    /// manage their own access (docs/hub.md).
    pub principal_kind: Option<PrincipalKind>,
    /// Effective grants: principal permissions ∩ sessionPermissions.
    pub permissions: HashSet<String>,
    /// Bearer token captured at upgrade (COMPAT, see server.rs); consumed
    /// by a hello that carries no `auth` of its own. Never logged.
    pub pending_bearer: Option<String>,
    /// A close frame has been queued; the reader loop stops after the
    /// current frame so a rejected/evicted client cannot keep trying
    /// on the same socket. Terminal for this physical session: never
    /// cleared, so a hello pipelined behind a blocked writer (close
    /// frame still queued) cannot re-admit a session eviction already
    /// removed from the registry — the client must reconnect.
    pub closed: bool,
    /// Admitted virtual channels by channel id (physical sessions
    /// only; a virtual session never admits sub-channels).
    pub channels: HashMap<String, VirtualChannel>,
    /// This session is a virtual channel admitted under a
    /// physical link: no second hello/pairing, however wrapped.
    pub virtual_channel: bool,
    pub long_rpc_slots: Option<Arc<tokio::sync::Semaphore>>,
    /// Per-physical-connection inbound parse account, shared
    /// with every virtual channel on the socket (see
    /// [`MAX_PHYSICAL_INBOUND_BYTES`]).
    pub physical_inbound: Option<Arc<GlobalInbound>>,
    /// Held from accept until authentication; dropped by
    /// `admit` (see [`PreAuthLimiter`]).
    pub pre_auth_guard: Option<PreAuthGuard>,
    /// Per-session forge CLI slots (see MAX_FORGE_PER_SESSION):
    /// one session must not monopolize the daemon-wide forge cap.
    pub forge_slots: Option<Arc<tokio::sync::Semaphore>>,
    /// Per-session plugin-reload resolve slots (see
    /// MAX_PLUGIN_RELOAD_PER_SESSION): one session must not
    /// pin every daemon-wide git-resolve slot.
    pub plugin_reload_slots: Option<Arc<tokio::sync::Semaphore>>,
    /// Bumped on every admission and eviction. A spawned long
    /// RPC captures it at dispatch and rechecks before running:
    /// revocation (or channel close) between dispatch and
    /// execution — or an evict + re-admit of the same session
    /// object — must not let the old admission's work run
    /// under new authority.
    pub admission_generation: u64,
    /// Shared mirror of `admission_generation` for commit-time
    /// checks on blocking threads (auth mutations under the
    /// store flock), where locking the session would risk
    /// deadlock against eviction. Bumped wherever
    /// `admission_generation` is: admission, attenuation,
    /// eviction. A mutation captures (epoch, value) at its
    /// gate; a moved value at commit refuses the write (see
    /// `crate::auth::CommitAuthority`).
    pub authority_epoch: Arc<std::sync::atomic::AtomicU64>,
    /// Abort handles of spawned long RPCs for this session.
    /// Eviction aborts them: a long RPC that already passed
    /// its permission gate and is awaiting (op lock, provider,
    /// plugin resolve) must not complete its mutation after
    /// the session's authority is revoked. Mutating inline
    /// RPCs register here too (awaited on the reader, so
    /// ordering is preserved): eviction landing after their
    /// gate, during an await, must abort them the same way.
    pub long_rpc_tasks: Vec<tokio::task::AbortHandle>,
}

impl std::fmt::Debug for SessionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionState")
            .field("client_id", &self.client_id)
            .field("client_type", &self.client_type)
            .field("protocol_version", &self.protocol_version)
            .field("capabilities", &self.capabilities)
            .field("subscriptions", &self.subscriptions)
            .field("conn_id", &self.conn_id)
            .field("peer_ip", &self.peer_ip)
            .field("hello_deadline", &self.hello_deadline)
            .field("authenticated", &self.authenticated)
            .field("principal_id", &self.principal_id)
            .field("source_id", &self.source_id)
            .field("credential_id", &self.credential_id)
            .field("auth_kind", &self.auth_kind)
            .field(
                "password_epoch_digest",
                &self.password_epoch_digest.as_ref().map(|_| "<digest>"),
            )
            .field(
                "local_credential_hash",
                &self.local_credential_hash.as_ref().map(|_| "<hash>"),
            )
            .field("principal_kind", &self.principal_kind)
            .field("permissions", &self.permissions)
            .field(
                "pending_bearer",
                &self.pending_bearer.as_ref().map(|_| "<redacted>"),
            )
            .field("closed", &self.closed)
            .field("channels", &self.channels)
            .field("virtual_channel", &self.virtual_channel)
            .field("long_rpc_slots", &self.long_rpc_slots)
            .field("forge_slots", &self.forge_slots)
            .field("plugin_reload_slots", &self.plugin_reload_slots)
            .field("admission_generation", &self.admission_generation)
            .field("authority_epoch", &self.authority_epoch)
            .field("long_rpc_tasks", &self.long_rpc_tasks)
            .finish()
    }
}

impl SessionState {
    /// This session's per-physical-connection inbound parse
    /// account, created on first use. Virtual channels inherit
    /// the physical session's account (see
    /// [`Self::inherit_physical_budgets`]), so the account
    /// aggregates every channel on the socket.
    pub fn physical_inbound_budget(&mut self) -> Arc<GlobalInbound> {
        self.physical_inbound
            .get_or_insert_with(|| GlobalInbound::new(MAX_PHYSICAL_INBOUND_BYTES))
            .clone()
    }

    /// Share the physical session's fairness budgets with a
    /// virtual channel session being admitted on it: the
    /// long-RPC slots and the inbound parse account are
    /// per-physical-connection, so channels draw from the
    /// physical session's accounts instead of multiplying
    /// them. Called by channel admission before the channel
    /// session is published.
    pub fn inherit_physical_budgets(&mut self, physical: &mut SessionState) {
        self.long_rpc_slots = Some(
            physical
                .long_rpc_slots
                .get_or_insert_with(|| {
                    Arc::new(tokio::sync::Semaphore::new(MAX_LONG_RPCS_PER_SESSION))
                })
                .clone(),
        );
        self.physical_inbound = Some(physical.physical_inbound_budget());
    }

    pub fn is_subscribed(&self, agent_id: &str) -> bool {
        self.subscriptions.contains(&None)
            || self.subscriptions.contains(&Some(agent_id.to_string()))
    }

    pub fn has_capability(&self, name: &str) -> bool {
        self.capabilities.contains(name)
    }

    pub fn has_permission(&self, permission: &str) -> bool {
        self.permissions.contains(permission)
    }

    pub fn has_any_permission(&self, permissions: &[&str]) -> bool {
        permissions.iter().any(|p| self.has_permission(p))
    }

    /// Fan-out eligibility: admitted, may read the workspace, subscribed.
    /// Unauthenticated sockets receive nothing, for every event type.
    pub fn may_receive_events(&self, agent_id: &str, agent_background: bool) -> bool {
        // Sources without the `background_agents` hello capability
        // get workspace-only visibility: an all-agents subscription
        // never surfaces an agent-level background agent (older
        // apps auto-open a tab per root agent). An explicit
        // per-agent subscription is an exact-ID open and still
        // receives its stream (docs/agent-lifecycle.md).
        let background_visible = !agent_background
            || self.has_capability("background_agents")
            || self.subscriptions.contains(&Some(agent_id.to_string()));
        self.authenticated
            && self.has_any_permission(&[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE])
            && self.is_subscribed(agent_id)
            && background_visible
    }

    /// Workspace-scoped events (observed git status) go only to
    /// authenticated `workspace.read|hub.execute` sessions subscribed
    /// to all agents; a per-agent subscription does not widen into
    /// workspace fan-out.
    pub fn may_receive_workspace_events(&self) -> bool {
        self.authenticated
            && self.has_any_permission(&[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE])
            && self.subscriptions.contains(&None)
    }

    /// Admit a verified identity. Returns `false` without
    /// mutating anything when the session is already closed
    /// and unauthenticated: `closed` is terminal (see the
    /// field), and eviction removed the registry entry a
    /// re-admission would need for later revocation/fan-out
    /// to find this socket again. Checked here, under the
    /// caller's session lock, so an eviction landing during
    /// hello verification cannot race past it.
    fn admit(&mut self, who: Authenticated, session_permissions: Option<Vec<String>>) -> bool {
        if self.closed && !self.authenticated {
            return false;
        }
        let effective: HashSet<String> = match session_permissions {
            // Attenuation: intersection only, widening is impossible.
            Some(requested) => who
                .permissions
                .iter()
                .filter(|p| requested.contains(p))
                .cloned()
                .collect(),
            None => who.permissions.iter().cloned().collect(),
        };
        self.authenticated = true;
        // Authentication releases the pre-auth slot: the cap
        // bounds unauthenticated sockets, not admitted ones.
        self.pre_auth_guard = None;
        self.principal_id = who.principal_id;
        self.credential_id = who.credential_id;
        self.principal_kind = who.principal_kind;
        self.auth_kind = Some(who.kind.to_string());
        self.password_epoch_digest = who.password_epoch_digest;
        self.local_credential_hash = who.local_credential_hash;
        self.permissions = effective;
        self.pending_bearer = None;
        self.admission_generation = self.admission_generation.wrapping_add(1);
        self.authority_epoch
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        true
    }

    /// Re-hello attenuation: intersect the live grants with
    /// the newly requested `sessionPermissions` (never widen),
    /// and abort in-flight long RPCs admitted under the wider
    /// set — they must not complete a mutation the attenuated
    /// session no longer holds.
    ///
    /// Virtual channels admitted under the wider set are closed
    /// the same way: a channel whose grants are not a subset of
    /// the attenuated set is removed and evicted (its long RPCs
    /// abort), so a later bare envelope cannot keep exercising
    /// grants the physical session just gave up — it re-admits
    /// under current authority instead. Channels already within
    /// the attenuated set stay admitted. Returns the closed
    /// channels for the caller to unregister and report with a
    /// `closed`/`grants_changed` frame. Lock order is physical
    /// session -> channel session, as in channel admission.
    async fn attenuate(&mut self, requested: &[String]) -> Vec<(String, VirtualChannel)> {
        self.permissions.retain(|p| requested.contains(p));
        self.admission_generation = self.admission_generation.wrapping_add(1);
        self.authority_epoch
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        for task in self.long_rpc_tasks.drain(..) {
            task.abort();
        }
        let mut closed = Vec::new();
        let channel_ids: Vec<String> = self.channels.keys().cloned().collect();
        for channel_id in channel_ids {
            let Some(channel) = self.channels.get(&channel_id).cloned() else {
                continue;
            };
            let mut channel_session = channel.session.lock().await;
            if channel_session.permissions.is_subset(&self.permissions) {
                continue;
            }
            // Evict under the channel lock before removal is
            // visible elsewhere: authority (and its in-flight
            // long RPCs) ends here, not when the caller gets
            // around to unregistering/reporting the close.
            let _ = channel_session.evict();
            drop(channel_session);
            if let Some(removed) = self.channels.remove(&channel_id) {
                // Only report the incarnation we evicted; a
                // racing re-admission under the same id (the
                // forwarder exit path can remove/replace map
                // entries) is a different channel.
                if removed.registry_id == channel.registry_id {
                    closed.push((channel_id, removed));
                }
            }
        }
        closed
    }

    /// End this session's authority, returning its virtual
    /// channels: the caller must evict each channel session
    /// and unregister its registry id — clearing the map
    /// alone orphaned authenticated channel sessions (and
    /// their in-flight long RPCs) in the registry.
    fn evict(&mut self) -> Vec<VirtualChannel> {
        self.closed = true;
        self.authenticated = false;
        // Identity fields clear with authority: a stale
        // principal/credential/auth-kind on an evicted session
        // must not leak into server_info, producer attribution,
        // or a later re-admission's leftovers.
        self.principal_id = None;
        self.credential_id = None;
        self.principal_kind = None;
        self.auth_kind = None;
        self.password_epoch_digest = None;
        self.local_credential_hash = None;
        self.client_id = None;
        self.client_type = None;
        self.source_id = None;
        self.capabilities.clear();
        self.permissions.clear();
        self.subscriptions.clear();
        let channels: Vec<VirtualChannel> =
            std::mem::take(&mut self.channels).into_values().collect();
        self.pending_bearer = None;
        self.admission_generation = self.admission_generation.wrapping_add(1);
        self.authority_epoch
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // Abort in-flight long RPCs: they passed their gate
        // under the old admission and must not complete a
        // mutation now that authority is gone. Aborting drops
        // the future at its next await point; durable writes
        // already landed stay landed (they were authorized
        // when they ran), nothing further executes.
        for task in self.long_rpc_tasks.drain(..) {
            task.abort();
        }
        channels
    }
}

/// Spawned long RPCs in flight per session (physical or
/// virtual channel) before `resource_limit` refusal.
pub const MAX_LONG_RPCS_PER_SESSION: usize = 16;

/// Per-physical-connection inbound parse cap: frames on one
/// socket (its physical session plus every virtual channel)
/// charge this account in addition to the daemon-wide
/// [`MAX_GLOBAL_INBOUND_BYTES`], so one peer cannot multiply
/// its parse share by opening channels.
pub const MAX_PHYSICAL_INBOUND_BYTES: usize = 128 * 1024 * 1024;

/// Guaranteed outbound floor per physical connection: a socket
/// may always queue this many bytes (subject to the hard
/// daemon-wide cap); queueing beyond the floor borrows global
/// headroom only while the other sockets' floors stay
/// reserved.
pub const OUTBOUND_FLOOR_BYTES: usize = 8 * 1024 * 1024;

/// Concurrent not-yet-authenticated connections allowed from
/// one IP before further connects from that IP are refused.
pub const MAX_PREAUTH_PER_IP: usize = 32;

/// Per-IP cap on connections that have not authenticated yet.
/// A slot is held from accept until the session authenticates
/// (or the connection ends), so a flood of idle pre-auth
/// sockets from one source cannot occupy the whole connection
/// table.
#[derive(Debug)]
pub struct PreAuthLimiter {
    cap: usize,
    counts: std::sync::Mutex<std::collections::HashMap<std::net::IpAddr, usize>>,
}

impl PreAuthLimiter {
    pub fn new(cap: usize) -> Arc<Self> {
        Arc::new(PreAuthLimiter {
            cap,
            counts: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// Take one pre-auth slot for `ip`, or `None` when that IP
    /// already holds `cap` slots. Dropping the guard (on
    /// authentication or connection end) frees the slot.
    pub fn try_acquire(self: &Arc<Self>, ip: std::net::IpAddr) -> Option<PreAuthGuard> {
        let mut counts = self.counts.lock().unwrap();
        let held = counts.entry(ip).or_insert(0);
        if *held >= self.cap {
            return None;
        }
        *held += 1;
        Some(PreAuthGuard {
            limiter: self.clone(),
            ip,
        })
    }
}

/// One held pre-auth slot; releases on drop.
#[derive(Debug)]
pub struct PreAuthGuard {
    limiter: Arc<PreAuthLimiter>,
    ip: std::net::IpAddr,
}

impl Drop for PreAuthGuard {
    fn drop(&mut self) {
        let mut counts = self.limiter.counts.lock().unwrap();
        if let Some(held) = counts.get_mut(&self.ip) {
            *held = held.saturating_sub(1);
            if *held == 0 {
                counts.remove(&self.ip);
            }
        }
    }
}
/// Concurrent forge CLI operations per session / daemon-wide.
/// Forge calls spawn CLIs with 60s bounds; the global cap alone
/// let one session pin all 8 slots for a minute.
pub const MAX_FORGE_PER_SESSION: usize = 2;
pub const MAX_FORGE_GLOBAL: usize = 8;
/// Concurrent `plugin.reload` source resolves per session /
/// daemon-wide. A git resolve runs up to 300s per git
/// command on the blocking pool; the long-RPC caps alone
/// (16/session, 64 global) let reload churn pin that many
/// clones/fetches, and aborting the handler frees the
/// long-RPC permits while the blocking git work is still
/// detached. These dedicated permits move into the blocking
/// resolve closure, so they release only when the git work
/// actually exits (see `plugin_reload_gated`).
pub const MAX_PLUGIN_RELOAD_PER_SESSION: usize = 2;
pub const MAX_PLUGIN_RELOAD_GLOBAL: usize = 8;

/// Spawned long RPCs in flight daemon-wide, across every
/// session and virtual channel, before `resource_limit`
/// refusal. The per-session cap alone scales with connection
/// count (256 sockets x 64 channels x 16), so a flood of
/// sessions could spawn unbounded provider/process/filesystem
/// work; this bounds the total the daemon carries at once.
pub const MAX_GLOBAL_LONG_RPCS: usize = 64;

/// Detached multi-step mutations (config patch + reload,
/// password/credential/principal revoke commit + eviction,
/// host registry + invalidate, agent create + initial turn,
/// workspace create/archive/unarchive/restore, schedule
/// persist/remove + map insert/remove, skills
/// convergence/import, agent archive/delete teardown,
/// agent metadata/detach/acknowledge/mode/model, workspace
/// title/pin/metadata/labels, agent timeline-rewind/fork,
/// plugin reload resolve + registration replace, plugin
/// restart stop + respawn, plugin stop)
/// run behind a [`CommitGate`]:
/// aborting the handler while the unit is still queued
/// cancels it before anything commits, and aborting after
/// the claim leaves the detached task to run its
/// post-commit steps to completion (or roll back at the
/// next commit point's epoch recheck) instead of stranding
/// them half-applied. Auth-store, schedule, skills,
/// host-registry, config, workspace-registry, and
/// agent-record mutations claim the gate inside the flock;
/// agent archive claims after its operation lock before
/// teardown, mode/model before the provider apply, and the
/// workspace multi-commit units claim at their first
/// commit point and recheck the epoch at each later
/// worktree/workspace commit point, and agent
/// timeline-rewind/fork claim at their journal and
/// recheck before the provider cut/fork and before
/// retire/publish, plugin reload claims before stopping
/// the old generation and rechecks before registering,
/// spawning, and after initialize, plugin restart
/// claims after its lifecycle queue before stopping the
/// old generation and rechecks before spawning and after
/// initialize, and plugin stop claims after its lifecycle
/// queue before clearing exposures or stopping terminally
/// (see `agents_core::CommitGuard`).
///
/// Test-only detached-commit counters, scoped per
/// [`RpcContext`] (parallel tests each own a context, so
/// counts never cross tests): `waiters` counts detached
/// units that started, `claims` counts gate claim attempts
/// inside them, `finished` counts detached units that ran
/// to completion. Abort/flock tests condition-wait on these
/// instead of fixed sleeps, which could abort before the
/// unit queued (vacuous pass) or assert before the detached
/// unit had its chance to (not) commit.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct DetachedCommitCounters {
    pub waiters: std::sync::atomic::AtomicUsize,
    pub claims: std::sync::atomic::AtomicUsize,
    pub finished: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
tokio::task_local! {
    static DETACHED_COUNTERS: Arc<DetachedCommitCounters>;
}

/// Handler-side guard: dropping it (handler return, abort, or
/// disconnect) cancels a still-pending detached commit and is
/// a no-op once the commit point was claimed.
struct CancelCommitOnDrop(Arc<CommitGate>);

impl Drop for CancelCommitOnDrop {
    fn drop(&mut self) {
        self.0.cancel_if_pending();
    }
}

/// Run `op` in a detached task gated by a [`CommitGate`]: the
/// caller awaits the result, but aborting the caller after
/// `op` claims the gate leaves `op` running to completion
/// (dropping the join handle detaches it); aborting before
/// the claim makes `op`'s claim fail so it commits nothing.
async fn run_detached_commit<T, F, Fut>(op: F) -> Result<T, tokio::task::JoinError>
where
    F: FnOnce(Arc<CommitGate>) -> Fut,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    #[cfg(test)]
    let counters = DETACHED_COUNTERS.try_with(|c| c.clone()).ok();
    #[cfg(test)]
    let gate = CommitGate::with_claim_hook(counters.as_ref().map(|counters| {
        let counters = counters.clone();
        Arc::new(move || {
            counters
                .claims
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }) as Arc<dyn Fn() + Send + Sync>
    }));
    #[cfg(not(test))]
    let gate = CommitGate::new();
    let _cancel_on_drop = CancelCommitOnDrop(gate.clone());
    let op = op(gate);
    tokio::spawn(async move {
        #[cfg(test)]
        if let Some(counters) = &counters {
            counters
                .waiters
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let result = op.await;
        #[cfg(test)]
        if let Some(counters) = &counters {
            counters
                .finished
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        result
    })
    .await
}

/// [`run_detached_commit`] with the epoch snapshot captured
/// atomically with the grant check bundled into the
/// [`CommitGuard`](agents_core::CommitGuard) the core
/// mutation claims at its commit point.
async fn run_detached_gated<T, F, Fut>(
    epoch: agents_core::AuthorityEpochSnapshot,
    op: F,
) -> Result<T, tokio::task::JoinError>
where
    F: FnOnce(agents_core::CommitGuard) -> Fut,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    run_detached_commit(move |gate| op(agents_core::CommitGuard::new(gate, epoch))).await
}

/// Validated `workspace.create` fields carried into the
/// detached gated commit unit. Validation, preflight, and
/// worktree-manager existence checks stay in the handler
/// (no side effects); everything that commits runs here.
struct WorkspaceCreateCommit {
    cwd: String,
    background: Option<bool>,
    idempotency_key: Option<String>,
    kind: agents_core::WorkspaceKind,
    plugin_id: Option<String>,
    slug: Option<String>,
    ref_name: Option<String>,
    project_id: Option<String>,
    action: Option<String>,
    /// Only the validated, 64 KiB-capped `worktreeRequest`
    /// object rides into the detached commit — never a
    /// clone of the whole RPC body, whose unrelated fields
    /// could pin megabytes for the commit's lifetime.
    worktree_request: Option<Value>,
    caller: HashSet<String>,
}

/// Core error to the `workspace.create` wire code/message:
/// idempotency conflicts keep their typed codes, everything
/// else keeps the per-operation fallback.
fn workspace_create_core_error(error: agents_core::AgentsError) -> (&'static str, String) {
    let code = match &error {
        agents_core::AgentsError::MessageIdConflict { .. }
        | agents_core::AgentsError::RequestOutcomeUnknown { .. } => error.wire_code(),
        _ => core_error_code(&error, "workspace_create_failed"),
    };
    (code, error.to_string())
}

/// The committing half of `workspace.create`, run as one
/// detached gated unit: epoch-checked before the first
/// commit, claimed at the project find-or-create inside
/// the registry flock (or at the receipt journal /
/// worktree / workspace record when a project id was
/// supplied), and rechecked at the plugin/native worktree
/// commit point and at the workspace record inside its
/// flock. Eviction/attenuation (or a handler abort before
/// the first claim) while queued on a flock, cutting a
/// worktree, or waiting on a plugin manager therefore
/// records no workspace and rolls the worktree/receipt
/// back instead of orphaning either; a handler abort
/// after the first claim lets the unit finish recording
/// the workspace.
async fn workspace_create_commit(
    ctx: RpcContext,
    commit: WorkspaceCreateCommit,
    guard: agents_core::CommitGuard,
) -> Result<Value, (&'static str, String)> {
    guard.check().map_err(workspace_create_core_error)?;
    // projectId selects an existing project on this daemon;
    // omission opens (find-or-create) the project rooted at
    // cwd, which is what a routed caller on another host can
    // meaningfully ask for.
    let project_id = match commit.project_id {
        Some(id) => id,
        None => ctx
            .core
            .create_project_gated(&commit.cwd, Some(guard.clone()))
            .await
            .map(|project| project.project_id)
            .map_err(workspace_create_core_error)?,
    };
    // Opt-in plugin worktree manager: naming
    // `worktreeManagerPluginId` routes creation through
    // that plugin first; the workspace record is created
    // at the path the manager settled on. Without the
    // field, creation is the plain record path as before.
    if let Some(plugin_id) = &commit.plugin_id {
        // kind/daemon.manage/worktreeRequest shape and
        // manager existence were validated in the handler,
        // before any side effect.
        let mut request = match commit.worktree_request {
            None => json!({ "cwd": commit.cwd, "action": "create" }),
            Some(v) if v.is_object() => v,
            Some(_) => {
                return Err((
                    "invalid_request",
                    "worktreeRequest must be an object".to_string(),
                ));
            }
        };
        if let Some(obj) = request.as_object_mut() {
            obj.entry("cwd".to_string())
                .or_insert_with(|| json!(commit.cwd));
            obj.entry("action".to_string())
                .or_insert_with(|| json!("create"));
            for (field, value) in [
                ("worktreeSlug", &commit.slug),
                ("refName", &commit.ref_name),
            ] {
                if let Some(value) = value {
                    obj.entry(field.to_string()).or_insert_with(|| json!(value));
                }
            }
        }
        // Worktree commit point: claim immediately before
        // the manager cuts the checkout. Eviction during
        // the manager call is caught at the workspace
        // record below and rolls the checkout back.
        guard.claim().map_err(workspace_create_core_error)?;
        // The claim above does not cover the plugin call's
        // own queueing (respawn, stdin lock): pass the epoch
        // so the write itself is refused after eviction.
        // The rollback `worktree_remove` below stays
        // ungated — cleanup must run after eviction.
        let result = ctx
            .plugins
            .worktree_create_gated(
                plugin_id,
                request,
                &commit.caller,
                guard.authority_snapshot(),
            )
            .await
            .map_err(|e| {
                (
                    plugin_error_code(&e, "workspace_create_failed"),
                    plugin_error_message(&e),
                )
            })?;
        let path = ["worktreeRoot", "cwd", "path"].iter().find_map(|key| {
            result
                .get(key)
                .and_then(|v| v.as_str())
                .filter(|v| !v.trim().is_empty())
                .map(|v| v.to_string())
        });
        let Some(path) = path else {
            return Err((
                "workspace_create_failed",
                "worktree manager result has no worktreeRoot/cwd/path".to_string(),
            ));
        };
        let mut metadata = std::collections::HashMap::new();
        metadata.insert("worktreeManagerPluginId".to_string(), json!(plugin_id));
        return match ctx
            .core
            .create_workspace_detailed_with_background_gated(
                &project_id,
                path.clone(),
                commit.kind,
                Some(path.clone()),
                metadata,
                commit.background,
                None,
                Some(guard),
            )
            .await
        {
            Ok(workspace) => Ok(json!({
                "workspace": agents_core::workspace_wire_json(&workspace),
                "worktree": result,
            })),
            Err(e) => {
                // The manager already cut the worktree; a
                // failed record write (including an epoch
                // refusal after eviction) must not orphan
                // it. Best-effort remove (only managers
                // advertising hasRemove can), and say so
                // when the rollback itself fails.
                let rollback = ctx
                    .plugins
                    .worktree_remove(
                        plugin_id,
                        json!({ "worktreeRoot": path.clone(), "cwd": path }),
                        &commit.caller,
                    )
                    .await;
                let (code, message) = workspace_create_core_error(e);
                let message = match rollback {
                    Ok(_) => message,
                    Err(rollback_error) => {
                        format!("{message}; worktree rollback failed: {rollback_error}")
                    }
                };
                Err((code, message))
            }
        };
    }
    // Native worktree: kind worktree + worktreeSlug and no
    // plugin manager cuts a core-owned git worktree.
    // Without a slug the record-only path below keeps
    // meaning "worktree already on disk".
    if commit.kind == agents_core::WorkspaceKind::Worktree {
        if let Some(slug) = &commit.slug {
            let action = commit
                .action
                .clone()
                .unwrap_or_else(|| "branch-off".to_string());
            let action = if action == "checkout-branch" {
                "checkout".to_string()
            } else {
                action
            };
            // With an idempotency key the native path
            // journals the receipt before `git worktree
            // add` (background included in the payload
            // hash); without one it is the plain create.
            let workspace = match &commit.idempotency_key {
                Some(key) => ctx
                    .core
                    .create_native_worktree_workspace_idempotent_gated(
                        &project_id,
                        &commit.cwd,
                        slug,
                        commit.ref_name.as_deref(),
                        &action,
                        commit.background,
                        None,
                        key,
                        Some(guard),
                    )
                    .await
                    .map(|(workspace, _duplicate)| workspace),
                None => {
                    ctx.core
                        .create_native_worktree_workspace_with_background_gated(
                            &project_id,
                            &commit.cwd,
                            slug,
                            commit.ref_name.as_deref(),
                            &action,
                            commit.background,
                            None,
                            Some(guard),
                        )
                        .await
                }
            }
            .map_err(workspace_create_core_error)?;
            return Ok(json!({
                "workspace": agents_core::workspace_wire_json(&workspace)
            }));
        }
    }
    let workspace = match &commit.idempotency_key {
        // Background is part of the idempotent payload: a
        // retry with a different value conflicts instead of
        // mutating the first workspace.
        Some(key) => ctx
            .core
            .create_workspace_detailed_idempotent_gated(
                &project_id,
                commit.cwd,
                commit.kind,
                None,
                std::collections::HashMap::new(),
                commit.background,
                None,
                key,
                Some(guard),
            )
            .await
            .map(|(workspace, _duplicate)| workspace),
        None => {
            ctx.core
                .create_workspace_detailed_with_background_gated(
                    &project_id,
                    commit.cwd,
                    commit.kind,
                    None,
                    std::collections::HashMap::new(),
                    commit.background,
                    None,
                    Some(guard),
                )
                .await
        }
    }
    .map_err(workspace_create_core_error)?;
    Ok(json!({
        "workspace": agents_core::workspace_wire_json(&workspace)
    }))
}

/// One `daemon.config.update`: sparse patch plus, for a patch
/// touching `agents.providers`, the provider-registry live
/// reload and live-applied mark. Runs detached behind a
/// [`CommitGate`] plus the epoch snapshot captured atomically
/// with the `daemon.manage` grant check (see
/// `agents_core::CommitGuard`): serialized on
/// `config_update_lock`, but the commit claim itself happens
/// inside the `config.json` flock closure, so eviction/
/// attenuation/abort while queued on the serialize lock or
/// the flock (10s, on a blocking thread abort cannot recall)
/// patches nothing (`permission_denied`); after the claim the
/// reload always runs to completion even if the requesting
/// handler is aborted. A reload that still fails after
/// bounded retries leaves the provider paths in
/// `restartRequired` — reported, never silently claimed
/// applied.
async fn apply_daemon_config_update(
    ctx: RpcContext,
    patch: Value,
    gate: Arc<CommitGate>,
    epoch: agents_core::AuthorityEpochSnapshot,
) -> Result<agents_core::ConfigPatchResult, agents_core::AgentsError> {
    // Held across every await below (patch, provider reload,
    // live-applied mark): config updates stay serialized. The
    // claim is deliberately not taken here: it belongs inside
    // the config flock, after both waits.
    let _config_guard = ctx.config_update_lock.lock().await;
    // `agents: null` removes the whole section (providers
    // included) and must reload too.
    let touches_providers = match patch.get("agents") {
        Some(Value::Null) => true,
        Some(agents) => agents.get("providers").is_some(),
        None => false,
    };
    let guard = Some(agents_core::CommitGuard::new(gate, epoch));
    let mut result = ctx
        .core
        .update_daemon_config_gated_async(patch, guard)
        .await?;
    if touches_providers {
        // Provider registry live reload: a patch touching
        // agents.providers rebuilds the registry now instead
        // of requiring a daemon restart (real dogfood: new
        // custom provider invisible until restart). Known
        // provider paths move from restartRequired to applied;
        // stored-no-consumer paths (unknown override keys,
        // `options.clientCapabilities`) never do — the rebuild
        // has no consumer for them. Bounded retries reconcile
        // a transient load/mark failure instead of leaving
        // the registry stale until the next provider patch;
        // the reload reads the stored config, so a retry also
        // picks up any external edit that landed meanwhile.
        let mut reloaded = false;
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(50 * attempt)).await;
            }
            let config = match ctx.core.load_daemon_config_async().await {
                Ok(config) => config,
                Err(e) => {
                    eprintln!(
                        "daemon.config.update: provider reload load failed (attempt {}): {e}",
                        attempt + 1
                    );
                    continue;
                }
            };
            let registry = agents_providers::registry_with_overrides(&config.agents.providers);
            ctx.core.replace_provider_registry(registry).await;
            match ctx.core.mark_provider_config_live_applied_async().await {
                Ok(()) => {
                    reloaded = true;
                    break;
                }
                Err(e) => {
                    eprintln!(
                        "daemon.config.update: provider live-applied mark failed (attempt {}): {e}",
                        attempt + 1
                    );
                }
            }
        }
        if reloaded {
            let stored_no_consumer = result.stored_no_consumer.clone();
            let (provider_paths, rest): (Vec<String>, Vec<String>) =
                result.restart_required.drain(..).partition(|path| {
                    path.starts_with("agents.providers.") && !stored_no_consumer.contains(path)
                });
            result.restart_required = rest;
            result.applied.extend(provider_paths);
            result.applied.sort();
            result.applied.dedup();
        }
    }
    Ok(result)
}

/// Everything an RPC handler needs besides the core.
#[derive(Clone)]
pub struct RpcContext {
    pub core: AgentsCore,
    pub server_id: String,
    pub hostname: String,
    pub auth: Arc<AuthManager>,
    /// Auth required by default (deliberate break from the TS daemon's
    /// unprotected loopback default, per issue #8); disabling is an
    /// explicit unsafe opt-in and loopback-only (see server.rs).
    pub auth_required: bool,
    pub registry: SessionRegistry,
    pub plugins: Arc<agents_plugins::PluginManager>,
    pub skills: Arc<agents_core::SkillsController>,
    pub hosts: Arc<agents_core::HostRegistry>,
    pub host_links: Arc<crate::host_link::HostLinkManager>,
    /// Shared account-wide GitHub GraphQL poll budget
    /// (docs/forge-providers.md); retained across poll waves.
    pub forge_poll_budget: Arc<std::sync::Mutex<agents_core::forge_github::PollBudget>>,
    /// Serializes config patch + provider live reload: two
    /// concurrent updates must not reload the registry from a
    /// stale read or classify against each other's snapshot.
    pub config_update_lock: Arc<tokio::sync::Mutex<()>>,
    /// Serializes auth eviction units against each other:
    /// the 1s revalidation tick (auth-fact snapshot + evict)
    /// and the detached credential/principal-revoke and
    /// password-set units (commit + caller refresh + evict +
    /// broadcast). Without it the tick could land between a
    /// password commit and its eviction, evict the password
    /// sessions itself, and the password response then
    /// reported `disconnectedSessionCount: 0` for sessions it
    /// did disconnect (the remove-count flake); a tick whose
    /// snapshot predated the commit could likewise evict the
    /// caller the commit had just refreshed to the new
    /// epoch. Holders take registry/session locks inside, in
    /// that order; nothing takes this lock while holding a
    /// session or registry lock.
    pub eviction_lock: Arc<tokio::sync::Mutex<()>>,
    /// Daemon-wide long-RPC admission (see
    /// `MAX_GLOBAL_LONG_RPCS`): one semaphore shared by every
    /// session/channel cloned from this context; the permit
    /// is held by the spawned task for its whole run.
    pub global_long_rpc_slots: Arc<tokio::sync::Semaphore>,
    /// Daemon-wide queued outbound account shared by every
    /// physical socket (see `MAX_GLOBAL_OUTBOUND_QUEUED_BYTES`).
    pub global_outbound: Arc<GlobalOutbound>,
    /// Daemon-wide inbound parse/dispatch budget (see
    /// `MAX_GLOBAL_INBOUND_BYTES`).
    pub global_inbound: Arc<GlobalInbound>,
    /// See [`DetachedCommitCounters`].
    #[cfg(test)]
    pub(crate) commit_counters: Arc<DetachedCommitCounters>,
}

/// Writer that refuses past `cap` bytes, so serializing a
/// reply never allocates more than the outbound budget could
/// have queued anyway. `exceeded` distinguishes the cap from
/// a genuine serialization failure.
struct CappedWriter {
    buf: Vec<u8>,
    cap: usize,
    exceeded: bool,
}

impl std::io::Write for CappedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.buf.len().saturating_add(bytes.len()) > self.cap {
            self.exceeded = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "outbound frame exceeds remaining budget",
            ));
        }
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn send(out: &Out, value: Value) {
    // Budget first, serialize second: a reply that cannot fit
    // the remaining queued-byte budget must not be fully
    // serialized (allocating its whole text) only for
    // `Out::send` to refuse it. The capped writer bounds the
    // allocation at the remaining capacity; exceeding it
    // trips overflow exactly like an over-budget queueing
    // refusal, so the slow consumer still closes. Capacity
    // is a snapshot — `Out::send` re-checks atomically, and a
    // race that shrinks it is refused there as before.
    if out.is_dead_or_overflowed() {
        return;
    }
    let capacity = out.remaining_capacity();
    if capacity < MIN_OUTBOUND_FRAME_BYTES {
        // Every frame charges at least the minimum, so
        // nothing can queue: overflow without serializing.
        out.mark_overflowed();
        return;
    }
    let mut writer = CappedWriter {
        buf: Vec::new(),
        cap: capacity,
        exceeded: false,
    };
    match serde_json::to_writer(&mut writer, &value) {
        Ok(()) => {
            let text = String::from_utf8(writer.buf).unwrap_or_else(|_| "{}".into());
            let _ = out.send(Outbound::Text(text.into()));
        }
        Err(_) if writer.exceeded => out.mark_overflowed(),
        Err(_) => {
            let _ = out.send(Outbound::Text("{}".into()));
        }
    }
}

/// Outcome of offering one row to [`BoundedRows`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowPush {
    Accepted,
    /// The row cannot fit the remaining outbound capacity:
    /// the response could never queue, so the caller trips
    /// overflow exactly as `send`'s capped serialization of
    /// the full response would have.
    OverCapacity,
    /// The row's retained charge does not fit the shared
    /// parse/materialization budget right now: the caller
    /// answers retryable `resource_limit` instead of closing
    /// the connection for other sockets' work.
    OverBudget,
}

/// Charge one materialized value's retained-size estimate
/// against the shared budget, walking no further than the
/// budget currently has free. `None` past the budget:
/// nothing is charged.
fn charge_retained(budget: &Arc<GlobalInbound>, value: &Value) -> Option<InboundGuard> {
    let available = budget.budget_bytes().saturating_sub(budget.used_bytes());
    let retained = agents_core::retained_len_capped(value, available);
    if retained > available {
        return None;
    }
    budget.try_acquire(retained.max(1))
}

/// Row-by-row builder for the list-shaped responses
/// (`agent.list`, `workspace.list`, `schedule.list`,
/// `agent.timeline.set_subscription`) whose full
/// materialization used to dwarf the frame that could ever
/// queue: up to 10,000 agent rows or 1,024 schedule rows
/// (each record up to the 4 MiB state-file cap), or 1,024
/// duplicate subscription results each embedding a full
/// agent row — GiB of `Value` tree built before `send`'s
/// capped writer refused it at the 64 MiB outbound budget,
/// in parallel across connections. Rows are now charged as
/// they are built, on two accounts:
///
/// - serialized bytes against the connection's remaining
///   outbound capacity (envelope included), so building
///   stops as soon as the response provably cannot queue;
/// - retained bytes against the shared parse budget
///   (`global_inbound`), held until the response has been
///   serialized by `send`, so parallel list responses
///   across sockets are bounded in aggregate, not per
///   socket.
///
/// Capacity is a snapshot like `send`'s: a race that shrinks
/// it is still refused by `send`/`Out::send`, and one that
/// grows it can overflow a response that would now fit —
/// the same close the capped writer would have produced a
/// moment earlier.
struct BoundedRows {
    rows: Vec<Value>,
    extra: serde_json::Map<String, Value>,
    guards: Vec<InboundGuard>,
    budget: Arc<GlobalInbound>,
    /// Serialized bytes available to the rows and their
    /// separators: remaining outbound capacity minus the
    /// empty-rows response envelope.
    capacity: usize,
    serialized_used: usize,
}

impl BoundedRows {
    fn new(
        out: &Out,
        budget: Arc<GlobalInbound>,
        rpc_name: &str,
        request_id: Option<&str>,
        rows_key: &str,
    ) -> Self {
        Self::new_with_extra(
            out,
            budget,
            rpc_name,
            request_id,
            rows_key,
            serde_json::Map::new(),
        )
    }

    /// [`Self::new`] with sibling payload fields (labels
    /// `colors`, host.list `selfServerId`): the envelope
    /// capacity accounts for them, and `finish` inserts
    /// the rows beside them.
    fn new_with_extra(
        out: &Out,
        budget: Arc<GlobalInbound>,
        rpc_name: &str,
        request_id: Option<&str>,
        rows_key: &str,
        extra: serde_json::Map<String, Value>,
    ) -> Self {
        let remaining = out.remaining_capacity();
        let mut payload = extra.clone();
        payload.insert(rows_key.to_string(), Value::Array(Vec::new()));
        let envelope = agents_core::serialized_len_capped(
            &rpc_response(rpc_name, request_id, Value::Object(payload)),
            remaining,
        );
        BoundedRows {
            rows: Vec::new(),
            extra,
            guards: Vec::new(),
            budget,
            capacity: remaining.saturating_sub(envelope),
            serialized_used: 0,
        }
    }

    /// Serialized row capacity (see `capacity`): a single
    /// embedded row larger than this can never be part of a
    /// queueable response.
    fn capacity(&self) -> usize {
        self.capacity
    }

    /// Remaining serialized row capacity (capacity minus
    /// rows already accepted and their separator).
    fn remaining(&self) -> usize {
        let separator = usize::from(!self.rows.is_empty());
        self.capacity
            .saturating_sub(self.serialized_used.saturating_add(separator))
    }

    /// Borrowed-row form of [`Self::push`]: measure the
    /// borrowed view against the remaining budget first
    /// (capped counting walk, early abort) and only
    /// materialize the `Value` tree for a row that fits —
    /// an over-capacity row refuses without cloning its
    /// declarations into a tree that is then dropped.
    fn push_serialized<T: serde::Serialize>(&mut self, row: &T) -> RowPush {
        let remaining = self.remaining();
        if agents_core::serialized_len_capped(row, remaining) > remaining {
            return RowPush::OverCapacity;
        }
        self.push(serde_json::to_value(row).unwrap_or(Value::Null))
    }

    fn push(&mut self, row: Value) -> RowPush {
        let separator = usize::from(!self.rows.is_empty());
        let remaining = self
            .capacity
            .saturating_sub(self.serialized_used.saturating_add(separator));
        let serialized = agents_core::serialized_len_capped(&row, remaining);
        if serialized > remaining {
            return RowPush::OverCapacity;
        }
        let Some(guard) = charge_retained(&self.budget, &row) else {
            return RowPush::OverBudget;
        };
        self.serialized_used += separator + serialized;
        self.guards.push(guard);
        self.rows.push(row);
        RowPush::Accepted
    }

    /// Serialize and queue the built response, holding the
    /// retained charges until `send` has copied the rows
    /// into the frame text.
    fn finish(self, out: &Out, rpc_name: &str, request_id: Option<&str>, rows_key: &str) {
        let BoundedRows {
            rows,
            extra,
            guards,
            ..
        } = self;
        let mut payload = extra;
        payload.insert(rows_key.to_string(), Value::Array(rows));
        send(
            out,
            rpc_response(rpc_name, request_id, Value::Object(payload)),
        );
        drop(guards);
    }
}

/// Settle a [`BoundedRows`] build: queue it, trip overflow
/// for a response that cannot fit the outbound budget (the
/// pre-existing outcome for an oversize list), or answer
/// retryable `resource_limit` when the shared
/// materialization budget is busy elsewhere.
fn settle_bounded_rows(
    rows: BoundedRows,
    outcome: RowPush,
    out: &Out,
    rpc_name: &str,
    request_id: Option<&str>,
    rows_key: &str,
) {
    match outcome {
        RowPush::Accepted => rows.finish(out, rpc_name, request_id, rows_key),
        RowPush::OverCapacity => out.mark_overflowed(),
        RowPush::OverBudget => err(
            out,
            request_id,
            "resource_limit",
            "daemon inbound budget exceeded; retry",
        ),
    }
}

/// Answer a label mutation (`workspace.labels.create/update/
/// delete`): `{label, labels}` with the whole catalog, built
/// row by row through [`BoundedRows`] + `visit_workspace_labels`
/// like `workspace.labels.list` (loop 69), instead of cloning
/// the whole catalog (`list_workspace_labels`) plus a full
/// `Value` tree before `send`'s capped writer could refuse it.
/// The mutated `label` rides as the envelope extra, so its
/// serialized bytes are charged before any row is built.
async fn send_label_mutation_response(
    ctx: &RpcContext,
    out: &Out,
    rpc_name: &str,
    request_id: Option<&str>,
    label: agents_core::WorkspaceLabel,
) {
    let mut extra = serde_json::Map::new();
    extra.insert(
        "label".to_string(),
        serde_json::to_value(&label).unwrap_or(Value::Null),
    );
    let mut rows = BoundedRows::new_with_extra(
        out,
        ctx.global_inbound.clone(),
        rpc_name,
        request_id,
        "labels",
        extra,
    );
    let mut outcome = RowPush::Accepted;
    ctx.core
        .visit_workspace_labels(|label| {
            outcome = rows.push(serde_json::to_value(label).unwrap_or(Value::Null));
            outcome == RowPush::Accepted
        })
        .await;
    settle_bounded_rows(rows, outcome, out, rpc_name, request_id, "labels");
}

fn close(out: &Out, code: u16, reason: &str) {
    let _ = out.send(Outbound::Close(code, reason.to_string()));
}

/// Queue a close frame and end the session's authority
/// (reader stops; in-flight long RPCs abort via eviction).
async fn close_session(
    registry: &SessionRegistry,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    code: u16,
    reason: &str,
) {
    let channel_ids = evict_session_state(session).await;
    if !channel_ids.is_empty() {
        let mut registry = registry.lock().await;
        for id in channel_ids {
            registry.remove(&id);
        }
    }
    close(out, code, reason);
}

/// End one session's authority (channel close, physical
/// disconnect): clear grants, abort its long RPCs, and do
/// the same for every virtual channel admitted on it.
/// Returns the channel registry ids for the caller to
/// unregister (the physical entry is the caller's own).
pub(crate) async fn evict_session_state(session: &Arc<Mutex<SessionState>>) -> Vec<Uuid> {
    let channels = session.lock().await.evict();
    let mut ids = Vec::new();
    for channel in channels {
        ids.push(channel.registry_id);
        // Channels do not admit sub-channels today; recurse
        // anyway so a future nesting cannot orphan authority.
        let nested = Box::pin(evict_session_state(&channel.session)).await;
        ids.extend(nested);
    }
    ids
}

/// Synchronous best-effort [`evict_session_state`] for `Drop`
/// paths (the serve guard), where awaiting a contended session
/// lock is impossible: sessions that cannot be locked right now
/// are collected into `pending` for the caller to evict from a
/// spawned task. Evicting an already-evicted session is a
/// no-op beyond another generation bump, so a session reached
/// both as a registry entry and as a virtual channel is safe.
pub(crate) fn try_evict_session_state(
    session: &Arc<Mutex<SessionState>>,
    pending: &mut Vec<Arc<Mutex<SessionState>>>,
) {
    match session.try_lock() {
        Ok(mut state) => {
            let channels = state.evict();
            drop(state);
            for channel in channels {
                try_evict_session_state(&channel.session, pending);
            }
        }
        Err(_) => pending.push(session.clone()),
    }
}

fn req_str(body: &Value, field: &str) -> Option<String> {
    body.get(field).and_then(|v| v.as_str()).map(str::to_string)
}

/// Cap for caller-supplied id fields (`agentId`,
/// `workspaceId`, `scheduleId`, `registrationId`,
/// `messageId`, `pluginId`, and kin): minted/declared ids
/// are far smaller, so an oversize value is malformed,
/// never cloned frame-sized first.
const MAX_RPC_ID_BYTES: usize = 256;

/// [`req_str`] with a borrowed length cap: an oversize
/// value reads as missing (the caller's requires-error),
/// never cloned frame-sized first.
fn req_str_capped(body: &Value, field: &str, max_bytes: usize) -> Option<String> {
    body.get(field)
        .and_then(|v| v.as_str())
        .filter(|v| v.len() <= max_bytes)
        .map(str::to_string)
}

/// Checkout `cwd` gate for every forge provider
/// (`forge.<provider>.*.checkout.request`): when present it
/// must be a string, non-empty, at most
/// `MAX_FORGE_CHECKOUT_CWD_BYTES` bytes, with no NUL — the
/// same bound the provider clients enforce on the path. A
/// missing `cwd` is left to the checkout handler's
/// requires-error; a wrong-typed or oversized one refuses
/// here, before any forge CLI slot is taken, and the error
/// never echoes the value. Non-checkout forge RPCs do not
/// consume `cwd`, so it stays an ignored extra field there.
fn forge_checkout_cwd_gate(msg_type: &str, body: &Value) -> Result<(), String> {
    if !msg_type.starts_with("forge.") || !msg_type.ends_with(".checkout.request") {
        return Ok(());
    }
    match body.get("cwd") {
        None => Ok(()),
        Some(value) => {
            let cwd = value
                .as_str()
                .ok_or_else(|| "forge 'cwd' must be a string".to_string())?;
            agents_core::forge::validate_forge_checkout_cwd(cwd)
        }
    }
}

/// Forge trust gate: repo shape, positive number, and explicit
/// host are validated before any forge CLI is spawned. The host
/// is never caller-selected through the repo string. Optional
/// fields (`state`/`host`/`method`/`title`/`body`/`comment`/
/// `deleteBranch`/`squash`) treat `null` as absent, matching
/// the handlers (`req_str`/`opt_bool_or_err`): `title: null`
/// is a missing title, `method: null` the default method,
/// `host: null` unpinned, and so on. Required `repo` stays
/// strict: `repo: null` is not a string.
fn forge_rpc_gate(msg_type: &str, body: &Value) -> Result<(), String> {
    let Some(forge) = msg_type
        .strip_prefix("forge.")
        .and_then(|rest| rest.split('.').next())
    else {
        return Ok(());
    };
    // No forge RPC consumes `state` (there is no list
    // operation on this surface; the CLI list filter is
    // in-process): a supplied value was validated then
    // silently dropped, so refuse it instead. Null is
    // absent, as everywhere else.
    if body.get("state").is_some_and(|v| !v.is_null()) {
        return Err("forge 'state' is not consumed by any forge RPC; omit it".to_string());
    }
    for field in [
        "repo", "host", "method", "state", "title", "body", "comment",
    ] {
        if let Some(value) = body.get(field) {
            if value.is_null() && field != "repo" {
                continue;
            }
            if !value.is_string() {
                return Err(format!("forge '{field}' must be a string"));
            }
        }
    }
    // Caller strings ride into forge CLI argv: cap
    // them at the gate (repo is capped inside
    // `validate_forge_repo`, incl. poll targets).
    // Borrowed throughout: the gate validates frame-sized
    // values, so cloning each one first doubled the peak
    // for exactly the inputs it exists to refuse. Null
    // reads as absent, as `req_str` read it; wrong types
    // already refused above.
    let field_str = |field: &str| body.get(field).and_then(|v| v.as_str());
    if let Some(title) = field_str("title") {
        agents_core::forge::validate_forge_field_cap(
            "title",
            title,
            agents_core::forge::MAX_FORGE_TITLE_BYTES,
        )?;
    }
    for field in ["body", "comment"] {
        if let Some(text) = field_str(field) {
            agents_core::forge::validate_forge_field_cap(
                field,
                text,
                agents_core::forge::MAX_FORGE_BODY_BYTES,
            )?;
        }
    }
    for field in ["deleteBranch", "squash"] {
        if let Some(value) = body.get(field) {
            if !value.is_null() && !value.is_boolean() {
                return Err(format!("forge '{field}' must be a boolean"));
            }
        }
    }
    forge_checkout_cwd_gate(msg_type, body)?;
    if let Some(repo) = field_str("repo") {
        agents_core::forge::validate_forge_repo(forge, repo)?;
    }
    if let Some(number) = body.get("number") {
        if number.as_u64().map(|n| n == 0).unwrap_or(true) {
            return Err("forge 'number' must be a positive integer".to_string());
        }
    }
    if let Some(host) = field_str("host") {
        agents_core::forge::validate_forge_host(forge, host)?;
    }
    for field in ["method", "state"] {
        if let Some(value) = field_str(field) {
            agents_core::forge::validate_forge_enum_field(field, value)?;
        }
    }
    if let Some(targets) = body.get("targets") {
        let Some(targets) = targets.as_array() else {
            return Err("forge 'targets' must be an array".to_string());
        };
        if targets.is_empty() {
            return Err("forge 'targets' requires at least one entry".to_string());
        }
        if targets.len() > agents_core::forge_github::MAX_POLL_TARGETS {
            return Err(format!(
                "forge 'targets' exceeds {} entries",
                agents_core::forge_github::MAX_POLL_TARGETS
            ));
        }
        for raw in targets {
            let repo = raw
                .get("repo")
                .and_then(|v| v.as_str())
                .ok_or("forge poll targets need string 'repo'")?;
            agents_core::forge::validate_forge_repo(forge, repo)?;
            match raw.get("number").and_then(|v| v.as_u64()) {
                Some(n) if n > 0 => {}
                _ => return Err("forge poll target 'number' must be positive".into()),
            }
        }
    }
    Ok(())
}

/// One validated `agent.timeline.set_subscription` entry: the agent
/// to attach and the client's cached cursor, if it has one.
struct FreshnessSubscription {
    agent_id: String,
    cursor: Option<(String, i64, Option<i64>)>, // (epoch, seq, retirementCount)
}

/// Per-distinct-agent facts for one
/// `agent.timeline.set_subscription` answer: the timeline
/// head, the agent wire row when an entry could answer
/// `current`, and the row's retained-materialization charge
/// held until the response is built.
struct FreshnessFact {
    head: Option<agents_core::TimelineHeadInfo>,
    agent_row: Option<Value>,
    _guard: Option<InboundGuard>,
}

/// Entry cap for one `agent.timeline.set_subscription` request,
/// checked before any entry is parsed: the admitted frame cap is
/// sized for attachments, so without this a single request could
/// carry millions of entries to clone, attach-check, and answer.
/// Matches the per-session subscription cap enforced at attach.
const MAX_FRESHNESS_SUBSCRIPTION_ENTRIES: usize = 1024;
/// Entry cap for one `workspace.labels.set` request, checked
/// before any name is cloned or looked up in the catalog.
const MAX_WORKSPACE_LABELS_SET_ENTRIES: usize = 1024;
/// Entry cap for permission arrays (`daemon.auth.pairing.create`
/// `permissions`, hello `sessionPermissions`), checked before any
/// entry is cloned or validated; the permission universe is far
/// smaller than the cap.
const MAX_PERMISSION_ENTRIES: usize = 64;

/// Validate the whole `subscriptions` array before anything is
/// attached, so one malformed entry rejects the request atomically.
/// Bounds mirror `agent.subscribe`: ids/epochs at most 256 bytes;
/// `seq`/`retirementCount` are non-negative integers. The entry
/// count is capped before parsing; the 1024-subscription cap
/// (including existing ones) is checked under the session lock
/// at attach time.
fn parse_freshness_subscriptions(body: &Value) -> Result<Vec<FreshnessSubscription>, &'static str> {
    let Some(entries) = body.get("subscriptions").and_then(Value::as_array) else {
        return Err("agent.timeline.set_subscription requires 'subscriptions' array");
    };
    if entries.len() > MAX_FRESHNESS_SUBSCRIPTION_ENTRIES {
        return Err("subscriptions must contain at most 1024 entries");
    }
    let mut parsed = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(entry) = entry.as_object() else {
            return Err("subscriptions entries must be objects");
        };
        let Some(agent_id) = entry.get("agentId").and_then(Value::as_str) else {
            return Err("subscriptions entries require string 'agentId'");
        };
        if agent_id.is_empty() || agent_id.len() > 256 {
            return Err("agentId must be 1..=256 bytes");
        }
        let cursor = match entry.get("cursor") {
            None | Some(Value::Null) => None,
            Some(cursor) => {
                let Some(cursor) = cursor.as_object() else {
                    return Err("cursor must be an object or null");
                };
                let Some(epoch) = cursor.get("epoch").and_then(Value::as_str) else {
                    return Err("cursor requires string 'epoch'");
                };
                if epoch.is_empty() || epoch.len() > 256 {
                    return Err("epoch must be 1..=256 bytes");
                }
                let Some(seq) = cursor.get("seq").and_then(Value::as_i64) else {
                    return Err("cursor requires integer 'seq'");
                };
                if seq < 0 {
                    return Err("cursor seq must be >= 0");
                }
                let retirement_count = match cursor.get("retirementCount") {
                    None | Some(Value::Null) => None,
                    Some(value) => {
                        let Some(count) = value.as_i64() else {
                            return Err("cursor retirementCount must be an integer");
                        };
                        if count < 0 {
                            return Err("cursor retirementCount must be >= 0");
                        }
                        Some(count)
                    }
                };
                Some((epoch.to_string(), seq, retirement_count))
            }
        };
        parsed.push(FreshnessSubscription {
            agent_id: agent_id.to_string(),
            cursor,
        });
    }
    Ok(parsed)
}

/// Parse a `metadata` replace-whole-object payload: a JSON object
/// whose serialized form fits the 64 KiB record budget (same cap
/// as plugin settings). Anything else is malformed, not a clear.
fn req_metadata(body: &Value) -> Option<std::collections::HashMap<String, Value>> {
    const MAX_METADATA_BYTES: usize = 64 * 1024;
    let obj = body.get("metadata")?.as_object()?;
    // Counted with the capped writer, never serialized to
    // measure: a metadata object on a large inbound frame
    // must not allocate a second full copy just to refuse it.
    if agents_core::serialized_len_capped(obj, MAX_METADATA_BYTES) > MAX_METADATA_BYTES {
        return None;
    }
    Some(obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
}

/// Strict optional-field getters. Absent or `null` means
/// "not provided" (protocol compatibility for optional
/// fields); a present value of the wrong type is
/// `invalid_request`, never a silent default — defaulting
/// widens or changes behavior the client did not ask for
/// (`agent.subscribe` with a numeric `agentId` used to mean
/// subscribe-to-all, `workspace.create` with a numeric
/// `worktreeManagerPluginId` skipped the daemon.manage gate,
/// `host.add` with a numeric `credential` registered
/// credential-less, `senderKind: 123` became a human
/// interrupt). Each returns `None` after sending the error;
/// callers `let Some(x) = … else { return }`.
fn opt_str_or_err(
    body: &Value,
    field: &str,
    out: &Out,
    request_id: Option<&str>,
) -> Option<Option<String>> {
    match body.get(field) {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(value)) => Some(Some(value.clone())),
        Some(_) => {
            err(
                out,
                request_id,
                "invalid_request",
                &format!("'{field}' must be a string"),
            );
            None
        }
    }
}

/// [`opt_str_or_err`] with a borrowed length cap checked
/// before cloning: an oversize value refuses `invalid_request`
/// ("<field> too long") instead of cloning frame-sized input.
fn opt_str_capped_or_err(
    body: &Value,
    field: &str,
    max_bytes: usize,
    out: &Out,
    request_id: Option<&str>,
) -> Option<Option<String>> {
    match body.get(field) {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(value)) if value.len() > max_bytes => {
            err(
                out,
                request_id,
                "invalid_request",
                &format!("{field} too long"),
            );
            None
        }
        Some(Value::String(value)) => Some(Some(value.clone())),
        Some(_) => {
            err(
                out,
                request_id,
                "invalid_request",
                &format!("'{field}' must be a string"),
            );
            None
        }
    }
}

/// The `prompt`/`message` alias pair (`agent.prompt`,
/// `agent.provider.switch`): exactly one non-null, non-blank
/// value, matching the MCP `switch_provider` validator. Both
/// present is ambiguous even when equal (one was silently
/// dropped), and a supplied blank alias never falls back to
/// the other field. `None` return = error already sent.
fn prompt_alias_or_err(
    body: &Value,
    op: &str,
    out: &Out,
    request_id: Option<&str>,
) -> Option<String> {
    let prompt_field = opt_str_or_err(body, "prompt", out, request_id)?;
    let message_field = opt_str_or_err(body, "message", out, request_id)?;
    match (prompt_field, message_field) {
        (Some(_), Some(_)) => {
            err(
                out,
                request_id,
                "invalid_request",
                &format!("{op} 'prompt' and 'message' are mutually exclusive; provide exactly one"),
            );
            None
        }
        (Some(prompt), None) | (None, Some(prompt)) if !prompt.trim().is_empty() => Some(prompt),
        _ => {
            err(
                out,
                request_id,
                "invalid_request",
                &format!("{op} requires a non-empty 'prompt' (or 'message')"),
            );
            None
        }
    }
}

fn opt_bool_or_err(
    body: &Value,
    field: &str,
    default: bool,
    out: &Out,
    request_id: Option<&str>,
) -> Option<bool> {
    match body.get(field) {
        None | Some(Value::Null) => Some(default),
        Some(Value::Bool(value)) => Some(*value),
        Some(_) => {
            err(
                out,
                request_id,
                "invalid_request",
                &format!("'{field}' must be a boolean"),
            );
            None
        }
    }
}

/// [`opt_bool_or_err`] keeping absent/null distinct from an
/// explicit `false` (fields where omission means "leave as-is").
fn opt_bool_option_or_err(
    body: &Value,
    field: &str,
    out: &Out,
    request_id: Option<&str>,
) -> Option<Option<bool>> {
    match body.get(field) {
        None | Some(Value::Null) => Some(None),
        Some(Value::Bool(value)) => Some(Some(*value)),
        Some(_) => {
            err(
                out,
                request_id,
                "invalid_request",
                &format!("'{field}' must be a boolean"),
            );
            None
        }
    }
}

fn opt_u64_or_err(
    body: &Value,
    field: &str,
    default: u64,
    out: &Out,
    request_id: Option<&str>,
) -> Option<u64> {
    match body.get(field) {
        None | Some(Value::Null) => Some(default),
        Some(value) => match value.as_u64() {
            Some(n) => Some(n),
            None => {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    &format!("'{field}' must be a non-negative integer"),
                );
                None
            }
        },
    }
}

/// Schedule core error to wire code: not-found and validation
/// keep their taxonomy instead of a generic `schedule_error`.
fn schedule_error_code(error: &agents_core::AgentsError) -> &'static str {
    core_error_code(error, "schedule_error")
}

/// Map a typed core error to its wire code: the taxonomy is
/// `agents_core::AgentsError::wire_code` (single source,
/// exhaustive); only the generic bucket keeps the
/// per-operation `fallback` (`agent_create_failed`, ...).
/// Routed CLI callers map these codes back to the same exit
/// as the local path (not-found is 3; docs/cli.md matrix), so
/// `agent.archive` of an unknown agent and local
/// `agents archive` agree.
fn core_error_code(error: &agents_core::AgentsError, fallback: &'static str) -> &'static str {
    error.wire_code_or(fallback)
}

/// Plugin manager error to wire code: unknown plugin is
/// `plugin_not_found` (CLI exit 3 routed, matching local),
/// permission refusals keep `permission_denied`, a plugin
/// deadline keeps the typed `timeout` taxonomy (CLI exit
/// 124 routed, matching the local plugin commands — never
/// collapsed into the fallback), invalid params keep
/// `invalid_request`, and anything else is the caller's
/// fallback (`plugin_error` normally,
/// `workspace_create_failed` for the worktree-manager path).
fn plugin_error_code(error: &agents_plugins::PluginError, fallback: &'static str) -> &'static str {
    use agents_plugins::PluginError;
    match error {
        PluginError::NotFound(_) => "plugin_not_found",
        PluginError::Disabled(_) => "plugins_disabled",
        PluginError::PermissionDenied { .. } => "permission_denied",
        PluginError::Timeout { .. } => "timeout",
        // Invalid params keep their taxonomy routed: CLI
        // presents invalid_request as invalid_config exit 2,
        // matching the local plugin commands.
        PluginError::Rpc { code: -32602, .. } => "invalid_request",
        _ => fallback,
    }
}

fn plugin_error_message(error: &agents_plugins::PluginError) -> String {
    match error {
        agents_plugins::PluginError::PermissionDenied { message, .. } => message.clone(),
        agents_plugins::PluginError::Rpc {
            code: -32602,
            message,
            ..
        } => message.clone(),
        _ => error.to_string(),
    }
}

fn plugin_rpc_error(
    out: &Out,
    request_id: Option<&str>,
    fallback: &'static str,
    error: &agents_plugins::PluginError,
) {
    err(
        out,
        request_id,
        plugin_error_code(error, fallback),
        &plugin_error_message(error),
    );
}

/// Clone-before-cap guard: `true` when the borrowed value
/// exceeds its serialized or retained cap. Handlers run
/// this on the RPC body subtree BEFORE cloning it into an
/// owned value for core/plugin admission, so an oversize
/// subtree is refused with the downstream cap error
/// instead of being copied first (the body already paid
/// the inbound retained charge; the clone would double
/// it). Both walks are capped prefix walks that allocate
/// nothing.
fn over_clone_caps(value: &Value, serialized_cap: usize, retained_cap: usize) -> bool {
    agents_core::serialized_len_capped(value, serialized_cap) > serialized_cap
        || agents_core::retained_len_capped(value, retained_cap) > retained_cap
}

/// Borrowed agent-config cap check mirroring core
/// `validate_agent_config_caps` messages for one object
/// field (`featureValues`/`providerOptions`/`mcpServers`)
/// before the daemon clones it: entry count, serialized
/// cap, retained cap, and the `mcpServers` nested counts.
/// Returns the exact core error message on refusal; a
/// wrong-typed value returns `None` here and fails the
/// existing shape check after a cap-bounded clone.
fn agent_config_field_cap_error(field: &str, value: &Value) -> Option<String> {
    use agents_core::provider::{
        MAX_AGENT_CONFIG_RETAINED_BYTES, MAX_MCP_SERVERS, MAX_MCP_SERVERS_BYTES,
        MAX_MCP_SERVER_ARGS, MAX_MCP_SERVER_MAP_ENTRIES, MAX_PROVIDER_OPTIONS_BYTES,
        MAX_PROVIDER_OPTIONS_ENTRIES,
    };
    let (max_entries, max_bytes) = if field == "mcpServers" {
        (MAX_MCP_SERVERS, MAX_MCP_SERVERS_BYTES)
    } else {
        (MAX_PROVIDER_OPTIONS_ENTRIES, MAX_PROVIDER_OPTIONS_BYTES)
    };
    if let Some(obj) = value.as_object() {
        if obj.len() > max_entries {
            return Some(format!(
                "'{field}' has {} entries, over the {max_entries} entry limit",
                obj.len()
            ));
        }
        if field == "mcpServers" {
            for server in obj.values() {
                let Some(server) = server.as_object() else {
                    continue;
                };
                if let Some(args) = server.get("args").and_then(Value::as_array) {
                    if args.len() > MAX_MCP_SERVER_ARGS {
                        return Some(format!(
                            "'mcpServers' server 'args' has {} entries, over the \
                             {MAX_MCP_SERVER_ARGS} entry limit",
                            args.len()
                        ));
                    }
                }
                for map_field in ["env", "headers"] {
                    if let Some(map) = server.get(map_field).and_then(Value::as_object) {
                        if map.len() > MAX_MCP_SERVER_MAP_ENTRIES {
                            return Some(format!(
                                "'mcpServers' server '{map_field}' has {} entries, over the \
                                 {MAX_MCP_SERVER_MAP_ENTRIES} entry limit",
                                map.len()
                            ));
                        }
                    }
                }
            }
        }
    }
    if agents_core::serialized_len_capped(value, max_bytes) > max_bytes {
        return Some(format!(
            "'{field}' is over the {max_bytes} byte limit serialized"
        ));
    }
    if agents_core::retained_len_capped(value, MAX_AGENT_CONFIG_RETAINED_BYTES)
        > MAX_AGENT_CONFIG_RETAINED_BYTES
    {
        return Some(format!(
            "'{field}' retained size is over the \
             {MAX_AGENT_CONFIG_RETAINED_BYTES} byte limit"
        ));
    }
    None
}

/// Borrowed schedule cadence/target cap check: either
/// subtree alone over the record admission limit (or
/// retaining more than it) can never be admitted, so it
/// is refused before cloning with the admission error
/// core `validate_schedule_admission` would produce.
fn schedule_subtree_over_admission(value: &Value) -> bool {
    over_clone_caps(
        value,
        agents_core::MAX_SCHEDULE_RECORD_BYTES,
        agents_core::MAX_SCHEDULE_RECORD_BYTES,
    )
}

/// Project an `agent.logs` cursor to the fields the fetch
/// consumes (`seq`, `epoch`, `retirementCount`), dropping
/// unknown keys instead of cloning the whole cursor object
/// — a hostile cursor could otherwise pin a huge unknown
/// subtree through the fetch. Presence (including explicit
/// null epoch/retirementCount) is preserved.
fn project_agent_logs_cursor(obj: &serde_json::Map<String, Value>) -> Value {
    let mut projected = serde_json::Map::new();
    for field in ["seq", "epoch", "retirementCount"] {
        if let Some(value) = obj.get(field) {
            projected.insert(field.to_string(), value.clone());
        }
    }
    Value::Object(projected)
}

fn schedule_admission_cap_message() -> String {
    format!(
        "schedule record is over the {} byte admission limit serialized \
         (state-file cap minus run-history headroom)",
        agents_core::MAX_SCHEDULE_RECORD_BYTES
    )
}

/// Host-link errors are strings; the unknown-registration
/// message is the `HostNotFound` display text, and it keeps
/// the `host_not_found` code (CLI exit 3) instead of
/// flattening into `host_error`. Typed prefixes keep their
/// code likewise: a retained-reply / transport / queue
/// budget refusal is `resource_limit` on the wire, not
/// `host_error`, so callers can tell a retryable budget
/// refusal (outcome unknown for a discarded reply) from a
/// destination failure.
fn host_string_error_code(message: &str) -> &'static str {
    if message.starts_with("no host registration '") {
        "host_not_found"
    } else if message.starts_with("invalid_request") {
        "invalid_request"
    } else if message.starts_with("permission_denied") {
        "permission_denied"
    } else if message.starts_with("resource_limit") {
        "resource_limit"
    } else {
        "host_error"
    }
}

/// Borrowed cap for an agent/workspace id echoed into an
/// error message: at most 256 bytes on a char boundary,
/// sliced from the borrowed id with no allocation. Ids
/// reaching these echoes are caller-supplied and otherwise
/// unbounded on several paths; the full id must not be
/// copied back into the error frame. Also the unknown
/// message-type / unknown host-method echoes (`server.rs`).
pub(crate) fn echo_id_capped(id: &str) -> &str {
    if id.len() <= 256 {
        return id;
    }
    let mut end = 256;
    while !id.is_char_boundary(end) {
        end -= 1;
    }
    &id[..end]
}

fn queue_rpc_error(
    out: &Out,
    request_id: Option<&str>,
    fallback: &'static str,
    error: &agents_core::AgentsError,
) {
    use agents_core::AgentsError;
    // Codes come from `AgentsError::wire_code`; only the
    // message shaping is queue-specific (bare id / provider
    // message instead of the typed display prefix).
    let message = match error {
        AgentsError::AgentNotFound(id) => format!("no agent '{}'", echo_id_capped(id)),
        AgentsError::ProviderUnavailable(message) => message.clone(),
        _ => error.to_string(),
    };
    err(out, request_id, error.wire_code_or(fallback), &message);
}

/// Map a workspace pin/label core error to its wire code
/// (`AgentsError::wire_code`: label-invalid and the frozen
/// registry keep their specific codes, generic failures keep
/// the per-operation `fallback`).
fn workspace_label_rpc_error(
    out: &Out,
    request_id: Option<&str>,
    fallback: &'static str,
    error: &agents_core::AgentsError,
) {
    err(
        out,
        request_id,
        core_error_code(error, fallback),
        &error.to_string(),
    );
}

fn err(out: &Out, request_id: Option<&str>, code: &str, message: &str) {
    send(out, rpc_error(request_id, code, message));
}

/// `password_configured` is passed in, not read here: callers
/// hold the session lock while building the payload, and the
/// auth fact (a stat, plus a bounded re-parse after an external
/// change) must be computed before that lock is taken.
fn session_server_info(
    ctx: &RpcContext,
    session: &SessionState,
    password_configured: bool,
) -> Value {
    let mut permissions: Vec<String> = session.permissions.iter().cloned().collect();
    permissions.sort();
    server_info_payload_with_auth(
        &ctx.server_id,
        &ctx.hostname,
        &ServerInfoAuth {
            password_configured,
            password_managed_by_env: ctx.auth.password_managed_by_env(),
            local_credential_auth: session.auth_kind.as_deref() == Some("localCredential"),
            permissions,
            principal_id: session.principal_id.clone(),
            source_id: session.source_id.clone(),
        },
    )
}

async fn is_authenticated(session: &Arc<Mutex<SessionState>>) -> bool {
    session.lock().await.authenticated
}

/// Permission gate. Sends `permission_denied` and returns false on denial.
async fn require_any(
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    any_of: &[&str],
) -> bool {
    let allowed = session.lock().await.has_any_permission(any_of);
    if !allowed {
        err(
            out,
            request_id,
            "permission_denied",
            &format!("requires one of: {}", any_of.join(", ")),
        );
    }
    allowed
}

async fn require_all(
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    all_of: &[&str],
) -> bool {
    let s = session.lock().await;
    let allowed = all_of.iter().all(|p| s.has_permission(p));
    drop(s);
    if !allowed {
        err(
            out,
            request_id,
            "permission_denied",
            &format!("requires all of: {}", all_of.join(", ")),
        );
    }
    allowed
}

/// Commit-point authority capture for auth mutations whose
/// commit runs on a blocking thread (abort cannot recall a
/// started `spawn_blocking` closure): the session must still
/// be admitted, still hold every required grant, and still
/// be the same principal that passed the gate.
///
/// The async check alone does not close the window: the
/// blocking commit can still wait on the auth-store flock
/// (up to 10s) after it passes, and a revocation landing in
/// that wait would be overrun. Mutation sites therefore
/// pass the returned snapshot into the guarded store call,
/// which rechecks it under the flock immediately before
/// writing. Sends `permission_denied` and returns `None`
/// when the session no longer holds the authority.
async fn capture_commit_authority(
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    principal_id: &Option<String>,
    all_of: &[&str],
) -> Option<crate::auth::CommitAuthority> {
    let s = session.lock().await;
    let allowed = s.authenticated
        && &s.principal_id == principal_id
        && all_of.iter().all(|p| s.has_permission(p));
    let authority = allowed.then(|| {
        crate::auth::CommitAuthority::new(
            s.principal_id.clone(),
            s.credential_id.clone(),
            all_of.iter().map(|p| p.to_string()).collect(),
            agents_core::AuthorityEpochSnapshot::capture(s.authority_epoch.clone()),
        )
    });
    drop(s);
    if authority.is_none() {
        err(
            out,
            request_id,
            "permission_denied",
            "session authority changed before the mutation committed",
        );
    }
    authority
}

/// Issuer state a `daemon.auth.pairing.create` mint is
/// bound to, captured in one session-lock hold.
struct PairingIssuerSnapshot {
    issuer: Vec<String>,
    principal_id: Option<String>,
    binding: IssuerBinding,
    authority: crate::auth::CommitAuthority,
}

/// Capture the pairing issuer's grants, principal, binding,
/// and commit authority (epoch included) atomically under
/// the caller's session lock. Capturing the grants/binding
/// and the epoch in separate lock holds raced attenuation:
/// an attenuation that kept `access.manage` but dropped
/// another grant, landing between the two holds, left the
/// mint validating the requested grant against the old
/// wide issuer set while the authority epoch was already
/// the post-attenuation value — so the commit recheck
/// passed and the invitation carried a grant the session
/// no longer held. The service-escape guard reads the same
/// locked state for the same reason. `Err` is the
/// `permission_denied` message to send.
fn capture_pairing_issuer_snapshot(
    s: &SessionState,
    auth_required: bool,
    principal_kind: PrincipalKind,
    requested: Option<&[String]>,
) -> Result<PairingIssuerSnapshot, &'static str> {
    // A service session cannot mint another service
    // principal, nor a device principal carrying
    // access.manage it could self-redeem to escape the
    // self-management guard (docs/permissions.md).
    if s.principal_kind == Some(PrincipalKind::Service)
        && (principal_kind == PrincipalKind::Service
            || requested.is_some_and(|p| p.iter().any(|x| x == PERM_ACCESS_MANAGE)))
    {
        return Err("service principals cannot create service principals or grant access.manage");
    }
    // Bind the invitation to the issuing session's
    // authority (see IssuerBinding): owner sessions have no
    // principal row, so without this their codes survived
    // password rotation, daemon restart, and enabling
    // auth. A session whose authority cannot be bound
    // mints nothing — an unbound row would look
    // CLI/legacy-grandfathered.
    let binding = match s.auth_kind.as_deref() {
        Some("password") => s
            .password_epoch_digest
            .clone()
            .map(|digest| IssuerBinding::password(Some(digest))),
        Some("localCredential") => s
            .local_credential_hash
            .clone()
            .map(IssuerBinding::local_credential),
        Some("credential") => s.credential_id.clone().map(IssuerBinding::credential),
        // Auth-disabled admission: hello names it `none`; a
        // socket admitted at upgrade in that mode has no
        // auth kind yet. Both are the none marker, and only
        // while auth is actually disabled.
        Some("none") => Some(IssuerBinding::none()),
        None if !auth_required => Some(IssuerBinding::none()),
        _ => None,
    };
    let Some(binding) = binding else {
        return Err("session authority cannot be bound to a pairing invitation");
    };
    if !s.authenticated || !s.has_permission(PERM_ACCESS_MANAGE) {
        return Err("session authority changed before the mutation committed");
    }
    Ok(PairingIssuerSnapshot {
        issuer: s.permissions.iter().cloned().collect(),
        principal_id: s.principal_id.clone(),
        binding,
        authority: crate::auth::CommitAuthority::new(
            s.principal_id.clone(),
            s.credential_id.clone(),
            vec![PERM_ACCESS_MANAGE.to_string()],
            agents_core::AuthorityEpochSnapshot::capture(s.authority_epoch.clone()),
        ),
    })
}

/// Permission gate + epoch snapshot for a core mutation that
/// claims a [`CommitGuard`](agents_core::CommitGuard) at its
/// commit point inside a flock (schedule create/update/
/// pause/resume/delete, skills save-selection/reconcile/
/// uninstall/import-legacy, host add/update/remove,
/// daemon.config.update, agent create/metadata/detach/
/// acknowledge/delete, agent.run/agent.prompt
/// `notifyOnFinish` persist, workspace
/// create/archive/unarchive/restore/title/pin/metadata/
/// labels; plugin.settings.set rechecks the epoch inside
/// its blocking write closure instead, plugin.reload
/// claims inside the registration replace) or at its
/// point of no return (agent archive after the operation
/// lock, agent mode/model before the provider apply, the
/// worktree commit points of workspace create/archive/
/// restore, the journal/provider/retire/publish points of
/// agent timeline-rewind/fork): the
/// grant check and the epoch
/// capture happen under the same session lock, so an
/// attenuation/eviction between them cannot leave the
/// snapshot holding the new epoch under the old grants.
/// Admission, attenuation, and eviction each bump the epoch
/// (`SessionState::admit`/`attenuate`/`evict`), so any of
/// them landing while the mutation queues on the flock
/// refuses the commit. Sends `permission_denied` and returns
/// `None` when the session holds none of `any_of`.
async fn capture_epoch_snapshot(
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    any_of: &[&str],
) -> Option<agents_core::AuthorityEpochSnapshot> {
    let s = session.lock().await;
    let snapshot = (s.authenticated && any_of.iter().any(|p| s.has_permission(p)))
        .then(|| agents_core::AuthorityEpochSnapshot::capture(s.authority_epoch.clone()));
    drop(s);
    if snapshot.is_none() {
        err(
            out,
            request_id,
            "permission_denied",
            &format!("requires one of: {}", any_of.join(", ")),
        );
    }
    snapshot
}

/// Permission gate + caller-grant snapshot + epoch for a
/// forwarded/contribution call (`host.call`, the plugin
/// contribution handlers): grants, producer identity, and
/// epoch captured under the same session lock, so an
/// attenuation between a separate `require_any` and grant
/// snapshot cannot pair the old wide grants with the new
/// epoch (the downstream predicate would pass) or the new
/// narrow grants with a stale epoch. The epoch is
/// rechecked downstream immediately before the frame is
/// serialized and queued/written (`call_gated` /
/// `*_gated` in agents-host-link / agents-plugins), since
/// aborting this handler only lands at an await point and
/// the synchronous send segment would otherwise complete
/// after eviction. Sends `permission_denied` and returns
/// `None` when the session holds none of `any_of`.
struct CallerSnapshot {
    permissions: HashSet<String>,
    producer: String,
    epoch: agents_core::AuthorityEpochSnapshot,
}

async fn capture_caller_snapshot(
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    any_of: &[&str],
) -> Option<CallerSnapshot> {
    let s = session.lock().await;
    let snapshot =
        (s.authenticated && any_of.iter().any(|p| s.has_permission(p))).then(|| CallerSnapshot {
            permissions: s.permissions.clone(),
            producer: s
                .source_id
                .clone()
                .or_else(|| s.principal_id.clone())
                .unwrap_or_else(|| "local".to_string()),
            epoch: agents_core::AuthorityEpochSnapshot::capture(s.authority_epoch.clone()),
        });
    drop(s);
    if snapshot.is_none() {
        err(
            out,
            request_id,
            "permission_denied",
            &format!("requires one of: {}", any_of.join(", ")),
        );
    }
    snapshot
}

/// Persist `agent.run`/`agent.prompt`'s `notifyOnFinish`
/// as a detached gated unit: the guard claims inside the
/// per-record flock, so eviction/attenuation/abort while
/// queued on the flock changes the label neither in
/// memory nor on disk, and the caller must not admit/run
/// the turn under the previous setting either.
async fn persist_notify_on_finish_gated(
    ctx: &RpcContext,
    epoch: agents_core::AuthorityEpochSnapshot,
    agent_id: &str,
    notify: bool,
) -> Result<(), agents_core::AgentsError> {
    let detached_core = ctx.core.clone();
    let detached_id = agent_id.to_string();
    run_detached_gated(epoch, move |guard| async move {
        detached_core
            .set_notify_on_finish_gated(&detached_id, notify, Some(guard))
            .await
            .map(|_| ())
    })
    .await
    .unwrap_or_else(|_| {
        Err(agents_core::AgentsError::Other(
            "notifyOnFinish persist task failed".to_string(),
        ))
    })
}

/// Close every live session matching `pred` (except `exclude`), clearing
/// its authority first so frames already in flight are denied. Returns
/// how many sessions were disconnected.
async fn evict_sessions(
    ctx: &RpcContext,
    exclude: Option<Uuid>,
    pred: impl Fn(&SessionState) -> bool,
) -> usize {
    let handles: Vec<(Uuid, ConnHandle)> = {
        let registry = ctx.registry.lock().await;
        registry
            .iter()
            .map(|(id, handle)| (*id, handle.clone()))
            .collect()
    };
    let mut evicted = Vec::new();
    for (id, handle) in handles {
        if Some(id) == exclude {
            continue;
        }
        let channels = {
            let mut session = handle.session.lock().await;
            if session.authenticated && pred(&session) {
                Some(session.evict())
            } else {
                None
            }
        };
        if let Some(channels) = channels {
            for channel in channels {
                evicted.push(channel.registry_id);
                evicted.extend(evict_session_state(&channel.session).await);
            }
            close(&handle.tx, close_code::AUTH_FAILED, "session evicted");
            evicted.push(id);
        }
    }
    if !evicted.is_empty() {
        let mut registry = ctx.registry.lock().await;
        for id in &evicted {
            registry.remove(id);
        }
    }
    evicted.len()
}

/// Close every admitted session in the registry with `code`/
/// `reason`, clearing authority and subscriptions first and
/// removing the registry entries, so no fan-out targets the
/// closing sockets. Unauthenticated sockets are untouched: they
/// receive no events and their hello deadline still governs
/// them. Returns how many sessions were closed. Used when the
/// fan-out receiver lags: events were dropped, so admitted
/// clients must reconnect and resync instead of silently
/// missing rows (docs/rpc-index.md).
pub(crate) async fn close_admitted_sessions(
    registry: &SessionRegistry,
    code: u16,
    reason: &str,
) -> usize {
    let handles: Vec<(Uuid, ConnHandle)> = {
        let registry = registry.lock().await;
        registry
            .iter()
            .map(|(id, handle)| (*id, handle.clone()))
            .collect()
    };
    let mut closed = Vec::new();
    for (id, handle) in handles {
        let channels = {
            let mut session = handle.session.lock().await;
            if session.authenticated {
                Some(session.evict())
            } else {
                None
            }
        };
        if let Some(channels) = channels {
            for channel in channels {
                closed.push(channel.registry_id);
                closed.extend(evict_session_state(&channel.session).await);
            }
            close(&handle.tx, code, reason);
            closed.push(id);
        }
    }
    if !closed.is_empty() {
        let mut registry = registry.lock().await;
        for id in &closed {
            registry.remove(id);
        }
    }
    closed.len()
}

/// Evict live sessions whose authority was revoked or
/// rotated externally (CLI writes the auth store directly;
/// RPC revoke / password-set evict synchronously): credential
/// sessions whose credential/principal is no longer live, and
/// password sessions whose admission epoch digest no longer
/// matches the current password epoch (external rotation or
/// clear). Local-credential sessions carry no epoch and are
/// untouched; an env-managed password's epoch is constant, so
/// its sessions never mismatch. Store load error keeps
/// credential sessions: new admissions already fail closed on
/// a corrupt store, mass-evict on transient IO is worse.
pub(crate) async fn evict_revoked_sessions(ctx: &RpcContext) -> usize {
    // Snapshot + evict as one unit against the detached
    // auth-mutation units (see `RpcContext::eviction_lock`):
    // the live-id set / epoch digest read below must not
    // straddle a password/revoke commit, or this tick
    // evicts sessions that unit was about to count (or the
    // caller it just refreshed) on a stale snapshot.
    let _eviction_guard = ctx.eviction_lock.lock().await;
    // Skip the store load entirely when no live session
    // carries a credential/principal id to revalidate and
    // none admitted by password (the common local-only
    // daemon): polling the file every second was pure IO +
    // flock contention. Password-only sessions still tick:
    // the epoch digest is a cached stat, not a store load,
    // and skipping them left external rotations unevicted.
    let (any_ids, any_password) = {
        let handles: Vec<ConnHandle> = {
            let registry = ctx.registry.lock().await;
            registry.values().cloned().collect()
        };
        let mut any_ids = false;
        let mut any_password = false;
        for handle in handles {
            let session = handle.session.lock().await;
            if !session.authenticated {
                continue;
            }
            any_ids |= session.credential_id.is_some() || session.principal_id.is_some();
            any_password |= session.auth_kind.as_deref() == Some("password");
            if any_ids && any_password {
                break;
            }
        }
        (any_ids, any_password)
    };
    if !any_ids && !any_password {
        return 0;
    }
    // Current epoch digest, read before any session lock
    // (cached facts: one stat, re-parse only after an
    // external rename).
    let current_digest = any_password.then(|| ctx.auth.password_epoch_digest());
    let password_stale = |s: &SessionState| {
        s.auth_kind.as_deref() == Some("password")
            && current_digest
                .as_ref()
                .is_some_and(|current| &s.password_epoch_digest != current)
    };
    if !any_ids {
        return evict_sessions(ctx, None, password_stale).await;
    }
    // The 1s revalidation tick reads/parses the auth store
    // (up to the state-file cap) under its store lock; keep
    // that off the async worker.
    let auth = ctx.auth.clone();
    let live = tokio::task::spawn_blocking(move || auth.live_ids())
        .await
        .expect("auth revalidation task panicked");
    let (principals, credentials) = match live {
        Ok(ids) => ids,
        Err(e) => {
            // Rate-limit the log: a corrupt store would
            // otherwise spam stderr once a second forever.
            static LAST_LOG_SECS: std::sync::atomic::AtomicU64 =
                std::sync::atomic::AtomicU64::new(0);
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let last = LAST_LOG_SECS.load(std::sync::atomic::Ordering::SeqCst);
            if now.saturating_sub(last) >= 60
                && LAST_LOG_SECS
                    .compare_exchange(
                        last,
                        now,
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                    )
                    .is_ok()
            {
                eprintln!("daemon: auth revalidation skipped: {e}");
            }
            return 0;
        }
    };
    evict_sessions(ctx, None, |s| {
        password_stale(s)
            || s.credential_id
                .as_ref()
                .is_some_and(|id| !credentials.contains(id))
            || s.principal_id
                .as_ref()
                .is_some_and(|id| !principals.contains(id))
    })
    .await
}

/// Send a fresh `server_info` to every admitted session (per-session
/// auth facts differ, so each payload is built from its own session).
async fn broadcast_server_info(ctx: &RpcContext) {
    let handles: Vec<ConnHandle> = {
        let registry = ctx.registry.lock().await;
        registry.values().cloned().collect()
    };
    // One auth-fact read for the whole broadcast, before any
    // session lock (it is daemon-wide, not per-session).
    let password_configured = ctx.auth.password_configured();
    for handle in handles {
        let session = handle.session.lock().await;
        if session.authenticated {
            let payload = session_server_info(ctx, &session, password_configured);
            send(
                &handle.tx,
                session_wrap(json!({ "type": "status", "payload": payload })),
            );
        }
    }
}

/// Handle one inbound text frame. Replies (if any) go to `out`.
/// Pre-admission frames (hello, pairing redeem) are small;
/// the socket frame cap is sized for admitted traffic
/// (100 MiB). Bound unauthenticated input before JSON parsing
/// so an unauthenticated peer cannot make the daemon parse or
/// clone hundred-megabyte hellos.
const MAX_PRE_AUTH_FRAME_BYTES: usize = 64 * 1024;

pub async fn handle_inbound(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    raw: &str,
) {
    // Terminal close: an evicted/rejected physical session
    // whose close frame is still queued behind a blocked
    // writer must not dispatch pipelined frames — a valid
    // hello would re-admit a socket eviction already removed
    // from the registry, invisible to later revocation. The
    // client reconnects on a fresh socket instead. (Re-hello
    // attenuation on a live, non-closed admitted session is
    // unaffected: it is authenticated, not closed.)
    {
        let s = session.lock().await;
        if s.closed && !s.authenticated {
            return;
        }
    }
    let authenticated = is_authenticated(session).await;
    if raw.len() > MAX_PRE_AUTH_FRAME_BYTES && !authenticated {
        close_session(
            &ctx.registry,
            session,
            out,
            close_code::INVALID_HELLO,
            "message before hello too large",
        )
        .await;
        return;
    }
    // Global inbound budget: admitted frames charge their
    // estimated parse expansion (raw + Value tree) for
    // parse+dispatch; pre-admission (hello/pairing, 64 KiB
    // capped above) is exempt. Refusal closes 1013 before
    // parsing — there is no requestId to answer yet without
    // paying the parse this budget exists to bound.
    let _inbound_guard = if authenticated {
        match ctx.global_inbound.try_acquire_json(raw.as_bytes()) {
            Some(guard) => Some(guard),
            None => {
                close_session(
                    &ctx.registry,
                    session,
                    out,
                    close_code::THROTTLED,
                    "daemon inbound budget exceeded; retry",
                )
                .await;
                return;
            }
        }
    } else {
        None
    };
    // Per-physical-connection parse cap, charged alongside
    // the daemon-wide account: one socket (with all its
    // virtual channels' retained clones) cannot hold more
    // than its physical share of parse memory. Same refusal
    // shape as the global budget.
    let _physical_inbound_guard = if authenticated {
        let physical = session.lock().await.physical_inbound_budget();
        match physical.try_acquire_json(raw.as_bytes()) {
            Some(guard) => Some(guard),
            None => {
                close_session(
                    &ctx.registry,
                    session,
                    out,
                    close_code::THROTTLED,
                    "connection inbound budget exceeded; retry",
                )
                .await;
                return;
            }
        }
    } else {
        None
    };
    let parsed: std::result::Result<InboundMessage, _> = serde_json::from_str(raw);
    let msg = match parsed {
        Ok(m) => m,
        Err(e) => {
            if is_authenticated(session).await {
                err(
                    out,
                    None,
                    "invalid_json",
                    &format!("message is not valid JSON: {e}"),
                );
            } else {
                close_session(
                    &ctx.registry,
                    session,
                    out,
                    close_code::INVALID_HELLO,
                    "invalid message before hello",
                )
                .await;
            }
            return;
        }
    };
    dispatch(ctx, session, out, msg, 0).await;
}

/// Most session envelopes that may wrap one message. One wrap is
/// the TS envelope, a second covers a channel envelope around it;
/// deeper nesting is never a real client and only served to make
/// unwrap recursion (and the clone at each level) unbounded.
const MAX_SESSION_ENVELOPE_DEPTH: usize = 2;

/// Reject a malformed/too-deep session envelope the same way in
/// both cases: `invalid_json` after admission, close 4002 before.
async fn reject_session_envelope(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    reason: &str,
) {
    if is_authenticated(session).await {
        err(out, request_id, "invalid_json", reason);
    } else {
        close_session(
            &ctx.registry,
            session,
            out,
            close_code::INVALID_HELLO,
            "invalid message before hello",
        )
        .await;
    }
}

/// Take the `message` field out of an envelope body by value, so
/// unwrapping moves the inner message instead of cloning it.
fn take_envelope_message(body: Value) -> Option<Value> {
    match body {
        Value::Object(mut map) => map.remove("message"),
        _ => None,
    }
}

async fn dispatch(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    msg: InboundMessage,
    envelope_depth: usize,
) {
    let request_id = msg.request_id();
    let InboundMessage {
        msg_type,
        rest: body,
        ..
    } = msg;
    // Bound the echoed envelope fields before anything
    // reflects them: `requestId` is repeated into every reply
    // (twice) and an unknown `type` into the error message,
    // while the admitted frame cap is attachment-sized. An
    // oversize/control-bearing id or type is refused without
    // echoing it (a still-valid id correlates the refusal);
    // pre-admission it closes like any other malformed hello.
    if !valid_msg_type(&msg_type)
        || request_id
            .as_deref()
            .is_some_and(|id| !valid_request_id(id))
    {
        if is_authenticated(session).await {
            err(
                out,
                request_id.as_deref().filter(|id| valid_request_id(id)),
                "invalid_request",
                "message 'type'/'requestId' must be at most 256 bytes without control characters",
            );
        } else {
            close_session(
                &ctx.registry,
                session,
                out,
                close_code::INVALID_HELLO,
                "invalid message before hello",
            )
            .await;
        }
        return;
    }
    if session.lock().await.virtual_channel
        && matches!(
            msg_type.as_str(),
            "hello" | "daemon.auth.pairing.redeem.request"
        )
    {
        err(
            out,
            request_id.as_deref(),
            "invalid_channel",
            "virtual session is already admitted; nested admission is not allowed",
        );
        return;
    }
    match msg_type.as_str() {
        "hello" => handle_hello(ctx, session, out, &body).await,
        // Pairing redeem is the one RPC allowed before admission: the
        // code is the secret. It does not admit the session; the client
        // hellos next with the issued credential.
        "daemon.auth.pairing.redeem.request" => {
            handle_pairing_redeem(ctx, session, out, request_id.as_deref(), &body).await
        }
        // TS session envelope: unwrap and dispatch the inner message.
        // With a `channelId` it is a multiplexed virtual-session
        // envelope admitted under this physical link (issue #3).
        "session" if body.get("channelId").is_some() => {
            if envelope_depth >= MAX_SESSION_ENVELOPE_DEPTH {
                reject_session_envelope(
                    ctx,
                    session,
                    out,
                    request_id.as_deref(),
                    "session envelope nested too deeply",
                )
                .await;
                return;
            }
            handle_channel_envelope(ctx, session, out, body, envelope_depth).await
        }
        "session" => {
            if envelope_depth >= MAX_SESSION_ENVELOPE_DEPTH {
                reject_session_envelope(
                    ctx,
                    session,
                    out,
                    request_id.as_deref(),
                    "session envelope nested too deeply",
                )
                .await;
                return;
            }
            match take_envelope_message(body) {
                Some(inner) => match serde_json::from_value::<InboundMessage>(inner) {
                    Ok(inner_msg) => {
                        Box::pin(dispatch(ctx, session, out, inner_msg, envelope_depth + 1)).await
                    }
                    Err(_) => {
                        reject_session_envelope(
                            ctx,
                            session,
                            out,
                            request_id.as_deref(),
                            "session.message is malformed",
                        )
                        .await;
                    }
                },
                None => {
                    if !is_authenticated(session).await {
                        close_session(
                            &ctx.registry,
                            session,
                            out,
                            close_code::INVALID_HELLO,
                            "invalid message before hello",
                        )
                        .await;
                    }
                }
            }
        }
        other => {
            // Pre-admission, anything else (ping included) closes 4002.
            // Health exemption is HTTP-only; this daemon has no HTTP.
            if !is_authenticated(session).await {
                err(
                    out,
                    request_id.as_deref(),
                    "unauthorized",
                    "hello with valid auth is required before any other message",
                );
                close_session(
                    &ctx.registry,
                    session,
                    out,
                    close_code::INVALID_HELLO,
                    "message before hello",
                )
                .await;
                return;
            }
            dispatch_admitted(ctx, session, out, other, request_id.as_deref(), &body).await;
        }
    }
}

/// Wrap one channel frame in its session envelope. Daemon
/// frames are JSON objects serialized once at the producer
/// (`send`, fan-out), so the envelope splices the raw inner
/// text instead of parsing it into a `Value` tree and
/// re-serializing — a whole queue snapshot used to pay that
/// parse+copy per virtual channel. Only the channel id is
/// JSON-escaped here. A frame that is not a JSON object
/// (no producer emits one) falls back to the old
/// parse-or-empty-object shape.
fn wrap_channel_frame(channel_id: &str, text: &str) -> String {
    let inner = text.trim();
    if inner.starts_with('{') && inner.ends_with('}') {
        let channel = serde_json::to_string(channel_id).unwrap_or_else(|_| "\"\"".into());
        format!("{{\"type\":\"session\",\"channelId\":{channel},\"message\":{inner}}}")
    } else {
        let message: Value = serde_json::from_str(text).unwrap_or_else(|_| json!({}));
        json!({
            "type": "session",
            "channelId": channel_id,
            "message": message,
        })
        .to_string()
    }
}

/// Forward one virtual channel's outbound queue onto the
/// physical socket, wrapping frames in the channel envelope.
/// The channel queue reserves against the physical socket's
/// shared budget (see `Out::channel_sharing_budget`); forwarding
/// transfers each reservation to the wrapped frame.
///
/// On exit — channel budget overflow, a channel-level close
/// frame, the physical queue refusing, or every sender dropping
/// — the channel is removed from the physical session's channel
/// map (only if it is still this incarnation) and from the
/// session registry, its authority is evicted (grants cleared,
/// in-flight long RPCs aborted — unregistering alone left the
/// session authenticated for any holder of its `Arc`), its
/// queued reservations are released, and later sends refuse.
/// Without that, fan-out kept targeting a dead channel's queue
/// and the next envelope reused a session whose forwarder was
/// gone. A budget overflow also reports
/// `{closed:true, reason:"outbound_budget"}` on the physical
/// socket (best effort, after the drain frees headroom) so the
/// peer re-admits instead of waiting on a silent channel.
fn spawn_channel_forwarder(
    channel: OutChannel,
    physical_out: Out,
    physical_session: Arc<Mutex<SessionState>>,
    channel_session: Arc<Mutex<SessionState>>,
    registry: SessionRegistry,
    channel_id: String,
    registry_id: Uuid,
) -> tokio::task::JoinHandle<()> {
    let OutChannel {
        out: channel_out,
        rx: mut channel_rx,
        overflow_rx: mut channel_overflow,
        ..
    } = channel;
    // Hold only the state, not a sender clone, so the receiver
    // observes the last real sender dropping.
    let channel_state = channel_out.state.clone();
    drop(channel_out);
    tokio::spawn(async move {
        #[derive(PartialEq)]
        enum Exit {
            Overflow,
            CloseFrame,
            PhysicalRefused,
            SendersGone,
        }
        let exit = loop {
            let frame = tokio::select! {
                frame = channel_rx.recv() => match frame {
                    Some(frame) => frame,
                    None => break Exit::SendersGone,
                },
                _ = channel_overflow.changed() => {
                    if *channel_overflow.borrow() {
                        break Exit::Overflow;
                    }
                    continue;
                }
            };
            let inner_len = frame.byte_len();
            let is_close = matches!(frame, Outbound::Close(..));
            let wrapped = match frame {
                Outbound::Text(text) => {
                    Outbound::Text(wrap_channel_frame(&channel_id, &text).into())
                }
                Outbound::Pong(payload) => Outbound::Pong(payload),
                Outbound::Ping(payload) => Outbound::Ping(payload),
                Outbound::Close(code, reason) => Outbound::Text(
                    json!({
                        "type": "session",
                        "channelId": channel_id,
                        "closed": true,
                        "code": code,
                        "reason": reason,
                    })
                    .to_string()
                    .into(),
                ),
            };
            if physical_out
                .send_replacing(wrapped, inner_len, &channel_state)
                .is_err()
            {
                break if channel_state.overflowed.load(Ordering::SeqCst) {
                    Exit::Overflow
                } else {
                    Exit::PhysicalRefused
                };
            }
            if is_close {
                break Exit::CloseFrame;
            }
        };
        // Stop producers counting into a queue nobody drains,
        // then unregister so fan-out/dispatch stop targeting
        // this channel. The map entry is removed only when it
        // still names this incarnation: an explicit close may
        // already have re-admitted the same channelId. Eviction
        // is incarnation-checked the same way — when the map no
        // longer names this channel, the path that removed it
        // (explicit close, grant/source change, attenuation,
        // physical eviction, failed registration) already
        // evicted this session, and the entry now present is a
        // different incarnation whose authority must not end.
        channel_state.mark_overflowed();
        let evict_channel = {
            let mut physical = physical_session.lock().await;
            if physical
                .channels
                .get(&channel_id)
                .is_some_and(|channel| channel.registry_id == registry_id)
            {
                physical.channels.remove(&channel_id);
                true
            } else {
                false
            }
        };
        if evict_channel {
            evict_session_state(&channel_session).await;
        }
        registry.lock().await.remove(&registry_id);
        // Release reservations for frames still queued; sends
        // racing the mark either enqueued before it (drained
        // here) or refused after it (never counted).
        while let Ok(frame) = channel_rx.try_recv() {
            channel_state.release(frame.byte_len());
        }
        if exit == Exit::Overflow {
            physical_out.send_if_fits(Outbound::Text(
                json!({
                    "type": "session",
                    "channelId": channel_id,
                    "closed": true,
                    "reason": "outbound_budget",
                })
                .to_string()
                .into(),
            ));
        }
    })
}

/// Commit a newly admitted virtual channel to the session
/// registry, then recheck the physical admission it was cut
/// under. Inserting into the physical channel map and then
/// awaiting the registry lock is an eviction window: a
/// revocation/attenuation landing there drains the map and
/// unregisters a registry id that is not inserted yet, so the
/// insert that follows would resurrect an authenticated
/// channel no later eviction can find. The generation (bumped
/// on admission, attenuation, and eviction) plus
/// `authenticated && !closed` and the map still naming this
/// incarnation must all still hold after the insert; on any
/// mismatch the channel is removed from both maps and evicted
/// instead of being handed to dispatch. Returns whether the
/// channel is live.
async fn register_virtual_channel(
    registry: &SessionRegistry,
    session: &Arc<Mutex<SessionState>>,
    channel_id: &str,
    channel: &VirtualChannel,
    admission_generation: u64,
) -> bool {
    registry.lock().await.insert(
        channel.registry_id,
        ConnHandle {
            tx: channel.out.clone(),
            session: channel.session.clone(),
        },
    );
    let still_current = {
        let physical = session.lock().await;
        physical.authenticated
            && !physical.closed
            && physical.admission_generation == admission_generation
            && physical
                .channels
                .get(channel_id)
                .is_some_and(|current| current.registry_id == channel.registry_id)
    };
    if still_current {
        return true;
    }
    {
        let mut physical = session.lock().await;
        if physical
            .channels
            .get(channel_id)
            .is_some_and(|current| current.registry_id == channel.registry_id)
        {
            physical.channels.remove(channel_id);
        }
    }
    evict_session_state(&channel.session).await;
    registry.lock().await.remove(&channel.registry_id);
    false
}

/// Destination-side virtual-session channel admission (issue #3,
/// docs/connected-hosts.md). The physical session must already be
/// admitted; a channel is admitted under its principal with grants
/// attenuated by the envelope's `sessionPermissions` (intersection
/// only, never widening). Each channel owns isolated subscriptions.
/// An envelope with no `message` admits (or reports) the channel; an
/// envelope with `close:true` releases it. Re-admitting an existing
/// channel with different effective grants closes it — changing a
/// parent's grants closes its channels; the next envelope re-admits
/// with current authority. Replies and fan-out for the channel are
/// wrapped in the same envelope shape.
async fn handle_channel_envelope(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    body: Value,
    envelope_depth: usize,
) {
    if !is_authenticated(session).await {
        close_session(
            &ctx.registry,
            session,
            out,
            close_code::INVALID_HELLO,
            "channel envelope before hello",
        )
        .await;
        return;
    }
    let Some(channel_id) = body.get("channelId").and_then(|v| v.as_str()) else {
        err(out, None, "invalid_channel", "channelId must be a string");
        return;
    };
    if channel_id.is_empty() || channel_id.len() > 256 || channel_id.chars().any(|c| c.is_control())
    {
        err(
            out,
            None,
            "invalid_channel",
            "channelId must be 1-256 bytes without control characters",
        );
        return;
    }
    let channel_id = channel_id.to_string();
    // `close` is strict: a wrong-typed value must not fall
    // through into admission/message handling for the channel.
    let close_channel = match body.get("close") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => false,
        Some(Value::Bool(true)) => true,
        Some(_) => {
            err(out, None, "invalid_channel", "close must be a boolean");
            return;
        }
    };
    if close_channel {
        let removed = session.lock().await.channels.remove(&channel_id);
        if let Some(channel) = removed {
            // Authority ends with the channel: its in-flight
            // long RPCs abort instead of completing mutations
            // for a closed scope.
            evict_session_state(&channel.session).await;
            ctx.registry.lock().await.remove(&channel.registry_id);
        }
        send(
            out,
            json!({ "type": "session", "channelId": channel_id, "closed": true }),
        );
        return;
    }
    // Requested attenuation, validated like hello.sessionPermissions:
    // invalid permission strings reject, never silently drop.
    // `null` is absent, as in hello (serde Option) and the
    // envelope's own `close` above: a client that serializes
    // unset optionals as null must not be refused for it.
    let requested: Option<Vec<String>> = match body.get("sessionPermissions") {
        None | Some(Value::Null) => None,
        Some(Value::Array(items)) => {
            // Same caps as hello.sessionPermissions, checked
            // before cloning: a max-size frame of tiny strings
            // must not force unbounded clone/validation work.
            if items.len() > MAX_PERMISSION_ENTRIES
                || items
                    .iter()
                    .any(|v| v.as_str().is_some_and(|perm| perm.len() > 128))
            {
                err(out, None, "invalid_channel", "invalid sessionPermissions");
                return;
            }
            let strings: Option<Vec<String>> = items
                .iter()
                .map(|v| v.as_str().map(str::to_string))
                .collect();
            match strings.and_then(|list| validate_permissions(&list).ok()) {
                Some(valid) => Some(valid),
                None => {
                    err(out, None, "invalid_channel", "invalid sessionPermissions");
                    return;
                }
            }
        }
        Some(_) => {
            err(
                out,
                None,
                "invalid_channel",
                "sessionPermissions must be an array",
            );
            return;
        }
    };
    // Routed-producer origin assertion (docs/connected-hosts.md):
    // both fields or neither, bounded like channelId. The
    // destination qualifies it under the physical link principal,
    // so the assertion only ever names a producer inside that
    // principal's namespace. `null` counts as absent on each
    // side (as above): both null is no assertion, one null
    // beside a value is still half an assertion and refused.
    let origin: Option<(String, String)> = match (
        body.get("originServerId").filter(|v| !v.is_null()),
        body.get("originProducer").filter(|v| !v.is_null()),
    ) {
        (None, None) => None,
        (Some(server), Some(producer)) => {
            fn valid(v: &Value) -> Option<&str> {
                v.as_str().filter(|s| {
                    !s.is_empty() && s.len() <= 128 && !s.chars().any(|c| c.is_control())
                })
            }
            match (valid(server), valid(producer)) {
                (Some(server), Some(producer)) => Some((server.to_string(), producer.to_string())),
                _ => {
                    err(
                            out,
                            None,
                            "invalid_channel",
                            "originServerId/originProducer must be 1-128 bytes without control characters",
                        );
                    return;
                }
            }
        }
        _ => {
            err(
                out,
                None,
                "invalid_channel",
                "originServerId and originProducer must arrive together",
            );
            return;
        }
    };
    let channel = {
        let mut physical = session.lock().await;
        // Recheck under the physical lock: the
        // `is_authenticated` gate at entry ran outside it, so
        // an eviction (revocation, attenuation-close, inbound
        // budget) landing between that check and this lock
        // must not admit a channel under cleared authority —
        // or resurrect one the eviction already drained past.
        // `closed` is terminal even while `authenticated`
        // still reads true (close queued, reader stopping).
        if !physical.authenticated || physical.closed {
            drop(physical);
            close_session(
                &ctx.registry,
                session,
                out,
                close_code::INVALID_HELLO,
                "channel envelope before hello",
            )
            .await;
            return;
        }
        let admission_generation = physical.admission_generation;
        let source_id = origin.as_ref().map(|(server, producer)| {
            agents_host_link::qualified_routed_producer(
                physical.principal_id.as_deref().unwrap_or("local"),
                server,
                producer,
            )
        });
        let effective: HashSet<String> = match &requested {
            Some(requested) => physical
                .permissions
                .iter()
                .filter(|p| requested.contains(p))
                .cloned()
                .collect(),
            None => physical.permissions.clone(),
        };
        if let Some(existing) = physical.channels.get(&channel_id).cloned() {
            let (admitted, admitted_source) = {
                let s = existing.session.lock().await;
                (s.permissions.clone(), s.source_id.clone())
            };
            if source_id.is_some() && admitted_source != source_id {
                // A channel never silently changes producer: close
                // it, the next envelope re-admits under the new
                // qualified identity.
                physical.channels.remove(&channel_id);
                drop(physical);
                evict_session_state(&existing.session).await;
                ctx.registry.lock().await.remove(&existing.registry_id);
                send(
                    out,
                    json!({
                        "type": "session",
                        "channelId": channel_id,
                        "closed": true,
                        "reason": "source_changed",
                    }),
                );
                return;
            }
            if !admitted.is_subset(&physical.permissions)
                || (requested.is_some() && admitted != effective)
            {
                // Grant change closes the channel; it does not
                // silently re-scope a live virtual session. The
                // subset check covers a bare envelope (no
                // sessionPermissions) arriving after the
                // physical session attenuated below the
                // channel's grants: re-admission under current
                // authority, never the stale wider set.
                physical.channels.remove(&channel_id);
                drop(physical);
                evict_session_state(&existing.session).await;
                ctx.registry.lock().await.remove(&existing.registry_id);
                send(
                    out,
                    json!({
                        "type": "session",
                        "channelId": channel_id,
                        "closed": true,
                        "reason": "grants_changed",
                    }),
                );
                return;
            }
            existing
        } else {
            if physical.channels.len() >= MAX_VIRTUAL_CHANNELS {
                err(
                    out,
                    None,
                    "channel_limit",
                    "too many virtual channels on this link",
                );
                return;
            }
            let registry_id = Uuid::new_v4();
            let mut virtual_state = SessionState {
                client_id: physical
                    .client_id
                    .as_ref()
                    .map(|id| format!("{id}#{channel_id}")),
                client_type: physical.client_type.clone(),
                protocol_version: physical.protocol_version,
                capabilities: physical.capabilities.clone(),
                conn_id: Some(registry_id),
                authenticated: true,
                principal_id: physical.principal_id.clone(),
                source_id: source_id.clone(),
                credential_id: physical.credential_id.clone(),
                principal_kind: physical.principal_kind,
                auth_kind: physical.auth_kind.clone(),
                password_epoch_digest: physical.password_epoch_digest.clone(),
                local_credential_hash: physical.local_credential_hash.clone(),
                permissions: effective,
                virtual_channel: true,
                ..Default::default()
            };
            // Fairness budgets are per physical connection:
            // the channel draws long-RPC slots and parse
            // charges from the physical session's accounts.
            virtual_state.inherit_physical_budgets(&mut physical);
            let virtual_session = Arc::new(Mutex::new(virtual_state));
            // Forwarding task: wrap every channel outbound frame
            // in the channel envelope, reserving against the
            // physical socket's shared outbound budget. A
            // channel-level close never closes the physical
            // socket.
            let channel = out.channel_sharing_budget();
            let channel_tx = channel.out.clone();
            spawn_channel_forwarder(
                channel,
                out.clone(),
                session.clone(),
                virtual_session.clone(),
                ctx.registry.clone(),
                channel_id.clone(),
                registry_id,
            );
            let channel = VirtualChannel {
                session: virtual_session.clone(),
                registry_id,
                out: channel_tx.clone(),
            };
            physical
                .channels
                .insert(channel_id.clone(), channel.clone());
            drop(physical);
            // Registry commit + admission recheck as one unit
            // (see `register_virtual_channel`): authority that
            // moved while the registry lock was awaited closes
            // this channel instead of resurrecting it.
            if !register_virtual_channel(
                &ctx.registry,
                session,
                &channel_id,
                &channel,
                admission_generation,
            )
            .await
            {
                send(
                    out,
                    json!({
                        "type": "session",
                        "channelId": channel_id,
                        "closed": true,
                        "reason": "grants_changed",
                    }),
                );
                return;
            }
            channel
        }
    };
    let Some(inner) = take_envelope_message(body) else {
        let mut permissions: Vec<String> = channel
            .session
            .lock()
            .await
            .permissions
            .iter()
            .cloned()
            .collect();
        permissions.sort();
        let mut admitted = json!({
            "type": "session",
            "channelId": channel_id,
            "admitted": true,
            "permissions": permissions,
        });
        if let Some(source_id) = channel.session.lock().await.source_id.clone() {
            admitted["sourceId"] = json!(source_id);
        }
        send(out, admitted);
        return;
    };
    let nested_channel = inner.get("channelId").is_some();
    let inner_msg = match serde_json::from_value::<InboundMessage>(inner) {
        Ok(msg) => msg,
        Err(_) => {
            err(
                &channel.out,
                None,
                "invalid_json",
                "session.message is malformed",
            );
            return;
        }
    };
    // A virtual session is already admitted under the physical
    // principal: no second hello, no pairing, no sub-channels.
    // No second hop either: `host.call`/`host.probe` on a
    // virtual session are refused in `dispatch_admitted`.
    if matches!(
        inner_msg.msg_type.as_str(),
        "hello" | "daemon.auth.pairing.redeem.request"
    ) || nested_channel
    {
        err(
            &channel.out,
            // Never echo an oversize id (dispatch caps it, but
            // this refusal runs before dispatch).
            inner_msg
                .request_id()
                .as_deref()
                .filter(|id| valid_request_id(id)),
            "invalid_channel",
            "virtual session is already admitted; nested admission is not allowed",
        );
        return;
    }
    Box::pin(dispatch(
        ctx,
        &channel.session,
        &channel.out,
        inner_msg,
        envelope_depth + 1,
    ))
    .await;
}

// ---------------------------------------------------------------------------
// Hello / admission
// ---------------------------------------------------------------------------

/// Admission kinds this daemon accepts right now, for `hello.rejected`.
fn accepts(ctx: &RpcContext) -> Vec<&'static str> {
    let mut accepts = Vec::new();
    if ctx.auth.password_configured() {
        accepts.push("password");
    }
    accepts.push("localCredential");
    accepts.push("credential");
    accepts
}

/// Refuse admission: `hello.rejected` first when the client can parse it,
/// then close 4401. No session data is ever sent before admission.
async fn reject_hello(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    hello: &HelloMessage,
    reason: &str,
) {
    reject_hello_close(ctx, session, out, hello, reason, close_code::AUTH_FAILED).await
}

async fn reject_hello_close(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    hello: &HelloMessage,
    reason: &str,
    close: u16,
) {
    let evolvable = hello.has_capability("evolvable_hello_rejection");
    let legacy = hello.has_capability("hello_rejection");
    if evolvable {
        // Message must match the reason: "authentication
        // required" for a wrong password/credential sent
        // operators hunting a missing-auth bug that did not
        // exist (real dogfood).
        let message = match reason {
            "password_required" => "password required",
            "credential_required" => "credential required",
            "incorrect_password" => "incorrect password",
            "invalid_credential" => "invalid credential",
            "invalid_hello" => "invalid hello",
            "throttled" => "too many auth attempts",
            _ => "authentication required",
        };
        send(
            out,
            json!({
                "type": "hello.rejected",
                "reason": reason,
                "accepts": accepts(ctx),
                "message": message,
            }),
        );
    } else if (legacy || hello.auth.is_some()) && reason != "invalid_hello" {
        // invalid_hello is evolvable-only vocabulary; legacy
        // clients get the close code alone, as before.
        // COMPAT(helloRejectionDowngrade): added in v0.1 (Rust daemon),
        // remove after clients advertising only `hello_rejection` are
        // gone. Those clients accept only the legacy reason/accepts
        // vocabulary and no `message` field; a client that sent
        // `hello.auth` without a capability gets the same downgraded
        // frame (docs/protocol-compatibility.md).
        let accepts = accepts(ctx);
        let (reason, accepts): (&str, Vec<&str>) = if accepts.contains(&"password") {
            ("password_required", vec!["password"])
        } else {
            ("incompatible_protocol", vec![])
        };
        send(
            out,
            json!({
                "type": "hello.rejected",
                "reason": reason,
                "accepts": accepts,
            }),
        );
    }
    // Clients with neither capability nor hello.auth get only the close
    // code, so their validator never sees an unknown envelope.
    close_session(&ctx.registry, session, out, close, "authentication failed").await;
}

/// Outcome of [`admit_and_greet`]: credential identities are
/// revalidated at admission, so admission can refuse (the
/// caller sends the hello rejection) or throttle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdmitOutcome {
    Admitted,
    /// Credential/principal no longer live, or grants moved
    /// since the proof was checked.
    Rejected,
    /// No credential slot free for the revalidation reload.
    Throttled,
    /// Session already closed and unauthenticated (evicted
    /// while the hello was pipelined or verifying): terminal,
    /// a close frame is already queued and the client must
    /// reconnect. No rejection frame is sent behind it.
    Closed,
}

async fn admit_and_greet(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    who: Authenticated,
    session_permissions: Option<Vec<String>>,
) -> AdmitOutcome {
    // Terminal close, checked before any revalidation work
    // and again atomically inside `admit` under the session
    // lock below (eviction can land during verification).
    {
        let s = session.lock().await;
        if s.closed && !s.authenticated {
            return AdmitOutcome::Closed;
        }
    }
    // Credential admission revalidates against a freshly
    // reloaded store immediately before admitting: the proof
    // was checked on a blocking thread, and a revocation
    // landing between that check and admission targets a
    // not-yet-admitted session neither synchronous revoke
    // eviction nor the periodic revalidation tick can see.
    // Owner identities have no row to revalidate (password
    // epoch / local credential cover their rotation races).
    let who = if who.principal_id.is_none() && who.credential_id.is_none() {
        who
    } else {
        let Ok(permit) = ctx.auth.credential_slots.clone().try_acquire_owned() else {
            return AdmitOutcome::Throttled;
        };
        let auth = ctx.auth.clone();
        // The permit moves into the blocking closure: if this
        // future is cancelled while the reload runs, the slot
        // stays held until the blocking work actually ends,
        // so cancelled hellos cannot pile up unbounded store
        // reloads past the semaphore bound.
        let revalidated = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            auth.revalidate_authenticated(&who)
        })
        .await;
        match revalidated {
            Ok(Ok(who)) => who,
            _ => return AdmitOutcome::Rejected,
        }
    };
    let password_configured = ctx.auth.password_configured();
    let payload = {
        let mut s = session.lock().await;
        if !s.admit(who, session_permissions) {
            return AdmitOutcome::Closed;
        }
        session_server_info(ctx, &s, password_configured)
    };
    send(
        out,
        session_wrap(json!({ "type": "status", "payload": payload })),
    );
    AdmitOutcome::Admitted
}

/// Admit a credential identity, translating an admission-time
/// revalidation refusal into the hello rejection (never a
/// silent admit on the stale proof, never a fall-through to
/// another auth kind with the same token).
async fn admit_credential_or_reject(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    hello: &HelloMessage,
    who: Authenticated,
    session_permissions: Option<Vec<String>>,
) {
    match admit_and_greet(ctx, session, out, who, session_permissions).await {
        AdmitOutcome::Admitted => {}
        // Close frame already queued by the eviction; a
        // rejection behind it would never be written.
        AdmitOutcome::Closed => {}
        AdmitOutcome::Rejected => {
            reject_hello(ctx, session, out, hello, "invalid_credential").await
        }
        AdmitOutcome::Throttled => {
            close_session(
                &ctx.registry,
                session,
                out,
                close_code::THROTTLED,
                "too many auth attempts",
            )
            .await
        }
    }
}

fn owner_identity(kind: &'static str) -> Authenticated {
    Authenticated {
        principal_id: None,
        credential_id: None,
        permissions: owner_permissions(),
        kind,
        principal_kind: None,
        external_subject: None,
        password_epoch_digest: None,
        local_credential_hash: None,
    }
}

/// Owner identity admitted by local-credential proof,
/// carrying the hash of the token proved so invitations it
/// mints bind to this run's token (see `IssuerBinding`).
fn local_identity(token: &str) -> Authenticated {
    Authenticated {
        local_credential_hash: Some(AuthManager::local_credential_hash(token)),
        ..owner_identity("localCredential")
    }
}

/// Owner identity admitted by password proof, carrying the
/// digest of the epoch the proof was checked against so the
/// revalidation tick can evict after an external rotation.
fn password_identity(epoch_digest: Option<String>) -> Authenticated {
    Authenticated {
        password_epoch_digest: epoch_digest,
        ..owner_identity("password")
    }
}

/// Verify a password under the attempt limiter (bcrypt on a blocking
/// thread). `Err(())` means throttled; `Ok((true, digest))`
/// carries the digest of the epoch the proof was checked
/// against, for the admitted session's rotation eviction.
/// `deadline` bounds the
/// limiter wait only: hello passes the remaining hello
/// deadline, the authenticated password-change path passes
/// `None` and waits as before.
async fn verify_password_limited(
    ctx: &RpcContext,
    candidate: Option<String>,
    peer_ip: Option<std::net::IpAddr>,
    deadline: Option<tokio::time::Instant>,
) -> Result<(bool, Option<String>), ()> {
    let permit = ctx
        .auth
        .password_limiter
        .acquire_from(peer_ip, deadline)
        .await?;
    let auth = ctx.auth.clone();
    // The limiter permit and the success/failure record
    // ride into the blocking closure (same shape as pairing
    // redeem): aborting/disconnecting the handler while
    // bcrypt runs on the blocking pool must neither free
    // the verify slot early nor lose the failure record —
    // either let a disconnecting attacker verify past the
    // concurrency cap and the backoff alike.
    let (ok, epoch) = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        // `None` is a borrowed-length known-incorrect
        // candidate (see `password_candidate`): it still
        // took the limiter above and records its failure
        // below, in the same order as a verified miss, but
        // no frame-sized string was cloned to reach here
        // and no bcrypt runs for it.
        let (ok, epoch) = match &candidate {
            Some(candidate) => auth.verify_password_with_epoch(candidate),
            None => (false, auth.password_epoch()),
        };
        // Rotation race: password changed/removed while
        // bcrypt verified — the proof is stale, do not
        // admit on it (and record it as the failure it is).
        let ok = ok && auth.password_epoch() == epoch;
        if ok {
            auth.password_limiter.record_success_from(peer_ip);
        } else {
            auth.password_limiter.record_failure_from(peer_ip);
        }
        (ok, epoch)
    })
    .await
    .unwrap_or((false, None));
    // Digest of the verified epoch, captured from the epoch
    // itself (not re-read): a rotation landing after the
    // equality check above leaves the session holding the
    // old digest, so the tick evicts it instead of the
    // session silently adopting the new epoch unproved.
    Ok((ok, crate::auth::AuthManager::digest_password_epoch(&epoch)))
}

/// Borrowed pre-cap for a password candidate: clone only
/// a length that could match (env exact length, else the
/// 72-byte bcrypt bound); anything else is the
/// known-incorrect `None` [`verify_password_limited`]
/// still throttles and records.
fn password_candidate(ctx: &RpcContext, candidate: &str) -> Option<String> {
    ctx.auth
        .password_candidate_len_could_match(candidate.len())
        .then(|| candidate.to_string())
}

async fn session_peer_ip(session: &Arc<Mutex<SessionState>>) -> Option<std::net::IpAddr> {
    session.lock().await.peer_ip
}

/// The limiter wait deadline for a pre-admission attempt on
/// this session: the remaining hello deadline while
/// unauthenticated, `None` once admitted (an authenticated
/// pairing redeem or password change is not racing the
/// hello timer and waits as before).
async fn session_limiter_deadline(
    session: &Arc<Mutex<SessionState>>,
) -> Option<tokio::time::Instant> {
    let s = session.lock().await;
    if s.authenticated {
        None
    } else {
        s.hello_deadline
    }
}

/// Credential authentication off the async workers, bounded
/// by the credential semaphore: `authenticate_credential`
/// reloads the auth store from disk (file IO + flock-adjacent
/// reads), which must not pin a runtime thread per hello.
/// `None` = throttled (all slots busy); caller closes 1013.
/// Auth-store operation off the async workers: store mutations
/// wait on the file flock (up to 10s) and reload from disk, so
/// running them inline pins runtime threads when an external
/// process holds the lock.
async fn auth_store_blocking<T, F>(
    ctx: &RpcContext,
    operation: F,
) -> Result<T, crate::auth::AuthError>
where
    T: Send + 'static,
    F: FnOnce(&crate::auth::AuthManager) -> Result<T, crate::auth::AuthError> + Send + 'static,
{
    let auth = ctx.auth.clone();
    match tokio::task::spawn_blocking(move || operation(&auth)).await {
        Ok(result) => result,
        Err(_) => Err(crate::auth::AuthError::Io(std::io::Error::other(
            "auth store task failed",
        ))),
    }
}

async fn authenticate_credential_blocking(
    ctx: &RpcContext,
    token: String,
) -> Option<Result<crate::auth::Authenticated, crate::auth::AuthError>> {
    let permit = ctx.auth.credential_slots.clone().try_acquire_owned().ok()?;
    let auth = ctx.auth.clone();
    // Permit into the blocking closure (see `admit_and_greet`):
    // a cancelled hello must not free the slot while its store
    // reload is still running on the blocking pool.
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        auth.authenticate_credential(&token)
    })
    .await
    {
        Ok(result) => Some(result),
        // A join failure is a store-side failure, not proof
        // the credential is invalid: mapping it to
        // `InvalidCredential` let the bearer path fall
        // through to a password verify (and its limiter
        // record) on an internal error.
        Err(_) => Some(Err(crate::auth::AuthError::Io(std::io::Error::other(
            "credential auth task failed",
        )))),
    }
}

/// What a bearer value's credential attempt decides. Only
/// `InvalidCredential` may fall through to the password
/// verify: the bearer value might be the password. Every
/// other outcome is terminal for this hello — throttling
/// closes `THROTTLED` and a store/join/other error rejects —
/// and neither records a password attempt for a verify that
/// never legitimately ran.
enum BearerCredentialStep {
    Admit(crate::auth::Authenticated),
    PasswordFallback,
    Reject,
    Throttled,
}

fn bearer_credential_step(
    result: Option<Result<crate::auth::Authenticated, crate::auth::AuthError>>,
) -> BearerCredentialStep {
    match result {
        Some(Ok(who)) => BearerCredentialStep::Admit(who),
        Some(Err(crate::auth::AuthError::InvalidCredential)) => {
            BearerCredentialStep::PasswordFallback
        }
        Some(Err(_)) => BearerCredentialStep::Reject,
        None => BearerCredentialStep::Throttled,
    }
}

async fn handle_hello(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    body: &Value,
) {
    // A wrong-typed hello field rejects the whole hello. Falling
    // back to a default hello would silently drop the client's
    // stated identity/attenuation and still admit it on the
    // upgrade bearer token, which is exactly the confusion the
    // strict envelope parse exists to prevent. Unknown keys stay
    // ignored (protocol compatibility); only known fields with
    // wrong types fail. Deserialize from the borrowed body so a
    // large frame is not cloned whole just to read the hello.
    let hello: HelloMessage = match HelloMessage::deserialize(body) {
        Ok(hello) => hello,
        Err(_) => {
            // Best-effort capability read for the rejection
            // frame: an evolvable client still learns
            // `invalid_hello`. Only the one flag is extracted;
            // the malformed body is never cloned into the reply.
            let evolvable = match body.get("capabilities") {
                Some(Value::Array(items)) => items
                    .iter()
                    .any(|v| v.as_str() == Some("evolvable_hello_rejection")),
                Some(Value::Object(map)) => map
                    .get("evolvable_hello_rejection")
                    .is_some_and(|v| *v != Value::Bool(false)),
                _ => false,
            };
            let fallback = HelloMessage {
                capabilities: evolvable.then(|| json!(["evolvable_hello_rejection"])),
                ..Default::default()
            };
            reject_hello_close(
                ctx,
                session,
                out,
                &fallback,
                "invalid_hello",
                close_code::INVALID_HELLO,
            )
            .await;
            return;
        }
    };
    // Field bounds: identity/capability strings are stored on
    // the session and echoed in server_info; cap them (and the
    // auth secret) instead of retaining frame-sized strings.
    let bounded = |value: &Option<String>, max: usize| {
        value
            .as_ref()
            .is_none_or(|v| v.len() <= max && !v.chars().any(|c| c.is_control()))
    };
    let capabilities_ok = match &hello.capabilities {
        None => true,
        Some(Value::Array(items)) => {
            items.len() <= 64
                && items
                    .iter()
                    .all(|v| v.as_str().is_some_and(|s| s.len() <= 128))
        }
        Some(Value::Object(map)) => map.len() <= 64 && map.keys().all(|k| k.len() <= 128),
        Some(_) => false,
    };
    let auth_ok = hello.auth.as_ref().is_none_or(|auth| {
        auth.get("kind")
            .and_then(|v| v.as_str())
            .is_none_or(|v| v.len() <= 64)
            && ["password", "token"].iter().all(|field| {
                auth.get(field)
                    .and_then(|v| v.as_str())
                    .is_none_or(|v| v.len() <= 4096)
            })
    });
    if !bounded(&hello.client_id, 256)
        || !bounded(&hello.client_type, 256)
        || !bounded(&hello.app_version, 256)
        || !capabilities_ok
        || !auth_ok
        || hello.session_permissions.as_ref().is_some_and(|perms| {
            perms.len() > MAX_PERMISSION_ENTRIES || perms.iter().any(|perm| perm.len() > 128)
        })
    {
        close_session(
            &ctx.registry,
            session,
            out,
            close_code::INVALID_HELLO,
            "invalid hello: field too large",
        )
        .await;
        return;
    }
    // sessionPermissions must be valid permission strings; invalid ones
    // reject the hello, they are never silently dropped.
    let session_permissions = match &hello.session_permissions {
        Some(perms) => match validate_permissions(perms) {
            Ok(valid) => Some(valid),
            Err(_) => {
                close_session(
                    &ctx.registry,
                    session,
                    out,
                    close_code::INVALID_HELLO,
                    "invalid sessionPermissions",
                )
                .await;
                return;
            }
        },
        None => None,
    };
    // Auth fact for a possible re-hello greeting, computed
    // before the session lock below.
    let password_configured = ctx.auth.password_configured();
    {
        let mut s = session.lock().await;
        if s.closed && !s.authenticated {
            // Evicted after `handle_inbound`'s check (or a
            // pipelined hello on a dying socket): terminal,
            // do not even record the hello's identity fields.
            return;
        }
        s.client_id = hello.client_id.clone();
        s.client_type = hello.client_type.clone();
        s.protocol_version = hello.protocol_version;
        s.capabilities = hello.capability_names();
        if s.authenticated {
            // Re-hello on an admitted session: a carried
            // sessionPermissions attenuates the live grants
            // (intersection only); omission keeps them. It was
            // previously ignored, so a client that believed it
            // had narrowed its session still held full grants.
            // Channels whose grants fall outside the attenuated
            // set close with it (evicted inside `attenuate`);
            // unregister and report each after the status reply
            // so fan-out stops targeting them and the peer
            // re-admits under current authority.
            let closed_channels = match &session_permissions {
                Some(requested) => s.attenuate(requested).await,
                None => Vec::new(),
            };
            let payload = session_server_info(ctx, &s, password_configured);
            drop(s);
            send(
                out,
                session_wrap(json!({ "type": "status", "payload": payload })),
            );
            if !closed_channels.is_empty() {
                let mut registry = ctx.registry.lock().await;
                for (_, channel) in &closed_channels {
                    registry.remove(&channel.registry_id);
                }
                drop(registry);
                for (channel_id, _) in closed_channels {
                    send(
                        out,
                        json!({
                            "type": "session",
                            "channelId": channel_id,
                            "closed": true,
                            "reason": "grants_changed",
                        }),
                    );
                }
            }
            return;
        }
    }

    if !ctx.auth_required {
        // Unsafe opt-in, loopback-only (enforced at bind): admit as owner.
        admit_and_greet(
            ctx,
            session,
            out,
            owner_identity("none"),
            session_permissions,
        )
        .await;
        return;
    }

    // Candidate: explicit hello.auth, else a bearer token captured at
    // upgrade (COMPAT(bearerAuth) in server.rs).
    let auth_value = match &hello.auth {
        Some(value) => Some(value.clone()),
        None => session
            .lock()
            .await
            .pending_bearer
            .clone()
            .map(|token| json!({ "kind": "bearer", "token": token })),
    };
    let Some(auth_value) = auth_value else {
        let reason = if ctx.auth.password_configured() {
            "password_required"
        } else {
            "credential_required"
        };
        reject_hello(ctx, session, out, &hello, reason).await;
        return;
    };
    let kind = auth_value
        .get("kind")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    match kind {
        "password" => {
            let Some(password) = auth_value.get("password").and_then(|v| v.as_str()) else {
                reject_hello_close(
                    ctx,
                    session,
                    out,
                    &hello,
                    "invalid_hello",
                    close_code::INVALID_HELLO,
                )
                .await;
                return;
            };
            match verify_password_limited(
                ctx,
                password_candidate(ctx, password),
                session_peer_ip(session).await,
                session_limiter_deadline(session).await,
            )
            .await
            {
                Err(()) => {
                    close_session(
                        &ctx.registry,
                        session,
                        out,
                        close_code::THROTTLED,
                        "too many auth attempts",
                    )
                    .await
                }
                Ok((true, epoch_digest)) => {
                    admit_and_greet(
                        ctx,
                        session,
                        out,
                        password_identity(epoch_digest),
                        session_permissions,
                    )
                    .await;
                }
                Ok((false, _)) => {
                    let reason = if ctx.auth.password_configured() {
                        "incorrect_password"
                    } else {
                        "invalid_credential"
                    };
                    reject_hello(ctx, session, out, &hello, reason).await;
                }
            }
        }
        "localCredential" => {
            let Some(token) = auth_value.get("token").and_then(|v| v.as_str()) else {
                reject_hello_close(
                    ctx,
                    session,
                    out,
                    &hello,
                    "invalid_hello",
                    close_code::INVALID_HELLO,
                )
                .await;
                return;
            };
            if ctx.auth.authenticate_local(token) {
                admit_and_greet(
                    ctx,
                    session,
                    out,
                    local_identity(token),
                    session_permissions,
                )
                .await;
            } else {
                reject_hello(ctx, session, out, &hello, "invalid_credential").await;
            }
        }
        "credential" => {
            let Some(token) = auth_value.get("token").and_then(|v| v.as_str()) else {
                reject_hello_close(
                    ctx,
                    session,
                    out,
                    &hello,
                    "invalid_hello",
                    close_code::INVALID_HELLO,
                )
                .await;
                return;
            };
            match authenticate_credential_blocking(ctx, token.to_string()).await {
                Some(Ok(who)) => {
                    admit_credential_or_reject(ctx, session, out, &hello, who, session_permissions)
                        .await
                }
                Some(Err(_)) => reject_hello(ctx, session, out, &hello, "invalid_credential").await,
                None => {
                    close_session(
                        &ctx.registry,
                        session,
                        out,
                        close_code::THROTTLED,
                        "too many auth attempts",
                    )
                    .await
                }
            }
        }
        "bearer" => {
            // COMPAT(bearerAuth): added in v0.1 (Rust daemon), remove
            // after bearer-header clients migrate to hello.auth. The
            // bearer value is tried as local credential, then credential
            // token, then password.
            let token = auth_value
                .get("token")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            if ctx.auth.authenticate_local(&token) {
                admit_and_greet(
                    ctx,
                    session,
                    out,
                    local_identity(&token),
                    session_permissions,
                )
                .await;
                return;
            }
            // Only an invalid credential falls through to the
            // password verify (see `bearer_credential_step`):
            // a throttled credential attempt closes THROTTLED
            // and a store/join/other error rejects, neither
            // recording a password attempt.
            match bearer_credential_step(authenticate_credential_blocking(ctx, token.clone()).await)
            {
                BearerCredentialStep::Admit(who) => {
                    admit_credential_or_reject(ctx, session, out, &hello, who, session_permissions)
                        .await;
                }
                BearerCredentialStep::Reject => {
                    reject_hello(ctx, session, out, &hello, "invalid_credential").await;
                }
                BearerCredentialStep::Throttled => {
                    close_session(
                        &ctx.registry,
                        session,
                        out,
                        close_code::THROTTLED,
                        "too many auth attempts",
                    )
                    .await;
                }
                BearerCredentialStep::PasswordFallback => {
                    match verify_password_limited(
                        ctx,
                        ctx.auth
                            .password_candidate_len_could_match(token.len())
                            .then_some(token),
                        session_peer_ip(session).await,
                        session_limiter_deadline(session).await,
                    )
                    .await
                    {
                        Err(()) => {
                            close_session(
                                &ctx.registry,
                                session,
                                out,
                                close_code::THROTTLED,
                                "too many auth attempts",
                            )
                            .await
                        }
                        Ok((true, epoch_digest)) => {
                            admit_and_greet(
                                ctx,
                                session,
                                out,
                                password_identity(epoch_digest),
                                session_permissions,
                            )
                            .await;
                        }
                        Ok((false, _)) => {
                            reject_hello(ctx, session, out, &hello, "invalid_credential").await
                        }
                    }
                }
            }
        }
        _ => {
            reject_hello_close(
                ctx,
                session,
                out,
                &hello,
                "invalid_hello",
                close_code::INVALID_HELLO,
            )
            .await;
        }
    }
}

// ---------------------------------------------------------------------------
// daemon.auth.* RPCs
// ---------------------------------------------------------------------------

async fn handle_pairing_redeem(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    body: &Value,
) {
    let Some(code) = req_str_capped(body, "code", 4096) else {
        err(
            out,
            request_id,
            "invalid_request",
            "daemon.auth.pairing.redeem requires 'code'",
        );
        return;
    };
    let peer_ip = session_peer_ip(session).await;
    let deadline = session_limiter_deadline(session).await;
    let permit = match ctx
        .auth
        .pairing_limiter
        .acquire_from(peer_ip, deadline)
        .await
    {
        Ok(permit) => permit,
        Err(()) => {
            close_session(
                &ctx.registry,
                session,
                out,
                close_code::THROTTLED,
                "too many auth attempts",
            )
            .await;
            return;
        }
    };
    // Session-epoch authority + commit gate, both checked
    // inside the store closure under the flock: redeem is
    // pre-admission, so eviction/disconnect cannot abort this
    // handler the way it aborts long RPCs — without the epoch
    // check a redeem queued on the flock burned the code and
    // orphaned a credential after its session was gone.
    // Aborting the handler drops the guard and cancels the
    // gate the same way. Either way nothing is consumed.
    let authority = {
        let s = session.lock().await;
        crate::auth::CommitAuthority::new(
            None,
            None,
            Vec::new(),
            agents_core::AuthorityEpochSnapshot::capture(s.authority_epoch.clone()),
        )
    };
    let gate = CommitGate::new();
    let _cancel_on_drop = CancelCommitOnDrop(gate.clone());
    // Redeem reloads/mutates the auth store under its flock:
    // blocking IO, off the async workers. The limiter permit
    // and the success/failure record ride into the blocking
    // closure: aborting the handler must not free the slot
    // or lose the record while the redeem is still queued.
    // A gate/epoch refusal (`AuthorityChanged`, which redeem
    // otherwise never returns) records neither.
    let redeem_auth = ctx.auth.clone();
    let redeem_code = code.clone();
    let auth_required = ctx.auth_required;
    let redeemed = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let result = redeem_auth.redeem_invitation_gated(
            &redeem_code,
            auth_required,
            Some(&authority),
            Some(&gate),
        );
        match &result {
            Ok(_) => redeem_auth.pairing_limiter.record_success_from(peer_ip),
            Err(crate::auth::AuthError::AuthorityChanged) => {}
            Err(_) => redeem_auth.pairing_limiter.record_failure_from(peer_ip),
        }
        result
    })
    .await
    .unwrap_or(Err(crate::auth::AuthError::Io(std::io::Error::other(
        "redeem task failed",
    ))));
    match redeemed {
        Ok(redeemed) => {
            // The token is returned exactly once; only its hash is stored.
            // The session is not admitted yet — hello with the credential.
            send(
                out,
                rpc_response(
                    "daemon.auth.pairing.redeem",
                    request_id,
                    json!({
                        "credential": {
                            "token": redeemed.token,
                            "credentialId": redeemed.credential_id,
                            "principalId": redeemed.principal_id,
                            "permissions": redeemed.permissions,
                        },
                        "principalId": redeemed.principal_id,
                        "credentialId": redeemed.credential_id,
                        "permissions": redeemed.permissions,
                    }),
                ),
            );
        }
        Err(e) => {
            err(out, request_id, e.code(), &e.to_string());
        }
    }
}

async fn handle_pairing_create(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    body: &Value,
) {
    if !require_any(session, out, request_id, &[PERM_ACCESS_MANAGE]).await {
        return;
    }
    // Strict field types: a present-but-wrong-typed field (including
    // null) is an error, never a silent fall-through to a default
    // grant/label/TTL the caller did not ask for. Omitting both
    // `preset` and `permissions` selects the viewer preset — unlike
    // the local CLI, whose default is owner (docs/permissions.md).
    if body.get("preset").is_some() && body.get("permissions").is_some() {
        err(
            out,
            request_id,
            "invalid_request",
            "specify either preset or permissions, not both",
        );
        return;
    }
    let requested: Option<Vec<String>> = if let Some(value) = body.get("preset") {
        match value.as_str().and_then(expand_preset) {
            Some(perms) => Some(perms),
            None => {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "preset must be a string: owner, operator, or viewer",
                );
                return;
            }
        }
    } else if let Some(value) = body.get("permissions") {
        let Some(items) = value.as_array() else {
            err(
                out,
                request_id,
                "invalid_request",
                "permissions must be an array of permission strings",
            );
            return;
        };
        // Cap before cloning any entry; duplicates collapse
        // here instead of in auth validation downstream.
        if items.len() > MAX_PERMISSION_ENTRIES {
            err(
                out,
                request_id,
                "invalid_request",
                "permissions must contain at most 64 entries",
            );
            return;
        }
        let mut perms: Vec<String> = Vec::new();
        for item in items {
            match item.as_str() {
                Some(p) if p.len() > 128 => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "permissions entries must be at most 128 bytes",
                    );
                    return;
                }
                Some(p) => {
                    if !perms.iter().any(|existing| existing == p) {
                        perms.push(p.to_string());
                    }
                }
                None => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "permissions must be an array of permission strings",
                    );
                    return;
                }
            }
        }
        // An empty array is rejected in auth (EmptyPermissions):
        // omission asks for the viewer default, empty is a bug.
        Some(perms)
    } else {
        None
    };
    let ttl_secs = match body.get("ttlSecs") {
        None => DEFAULT_INVITATION_TTL_SECS,
        Some(value) => match value.as_i64() {
            Some(ttl) if (1..=MAX_INVITATION_TTL_SECS).contains(&ttl) => ttl,
            _ => {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "ttlSecs must be an integer between 1 and 3600",
                );
                return;
            }
        },
    };
    let label = match body.get("label") {
        None => None,
        Some(value) => match value.as_str() {
            Some(label) if label.len() > crate::auth::MAX_LABEL_BYTES => {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "label must be at most 256 bytes with no control characters",
                );
                return;
            }
            Some(label) => Some(label.to_string()),
            None => {
                err(out, request_id, "invalid_request", "label must be a string");
                return;
            }
        },
    };
    let principal_kind = match body.get("principalKind") {
        None => PrincipalKind::Device,
        Some(value) => match value.as_str().and_then(PrincipalKind::parse) {
            Some(kind) => kind,
            None => {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "principalKind must be device or service",
                );
                return;
            }
        },
    };
    let external_subject = match body.get("externalSubject") {
        None => None,
        Some(value) => match value.as_str() {
            Some(subject) if subject.len() > crate::auth::MAX_EXTERNAL_SUBJECT_BYTES => {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "externalSubject must be at most 256 bytes",
                );
                return;
            }
            Some(subject) => Some(subject.to_string()),
            None => {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "externalSubject must be a string",
                );
                return;
            }
        },
    };
    // Issuer grants, principal, binding, and commit
    // authority (epoch included) in one session-lock hold:
    // separate holds raced attenuation (see
    // `capture_pairing_issuer_snapshot`).
    let snapshot = {
        let s = session.lock().await;
        capture_pairing_issuer_snapshot(&s, ctx.auth_required, principal_kind, requested.as_deref())
    };
    let PairingIssuerSnapshot {
        issuer,
        principal_id: issuer_principal,
        binding: issuer_binding,
        authority,
    } = match snapshot {
        Ok(snapshot) => snapshot,
        Err(message) => {
            err(out, request_id, "permission_denied", message);
            return;
        }
    };
    // Gate claimed inside the store closure: aborting this
    // handler while the mint queues on the flock mints
    // nothing instead of orphaning a live invitation whose
    // code was never delivered.
    let gate = CommitGate::new();
    let _cancel_on_drop = CancelCommitOnDrop(gate.clone());
    match auth_store_blocking(ctx, move |auth| {
        auth.create_invitation_from_issuer_gated(
            issuer_principal,
            &issuer,
            requested,
            ttl_secs,
            label,
            principal_kind,
            external_subject,
            Some(issuer_binding),
            Some(&authority),
            Some(&gate),
        )
    })
    .await
    {
        Ok(created) => send(
            out,
            rpc_response(
                "daemon.auth.pairing.create",
                request_id,
                json!({
                    // Shown once to the issuer; only its hash is stored.
                    "code": created.code,
                    "invitationId": created.invitation_id,
                    "permissions": created.permissions,
                    "expiresAt": created.expires_at,
                }),
            ),
        ),
        Err(e) => err(out, request_id, e.code(), &e.to_string()),
    }
}

async fn handle_credential_revoke(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    body: &Value,
) {
    if body
        .get("credentialId")
        .and_then(Value::as_str)
        .is_some_and(|v| v.len() > 256)
    {
        err(out, request_id, "invalid_request", "credentialId too long");
        return;
    }
    let Some(credential_id) = req_str_capped(body, "credentialId", MAX_RPC_ID_BYTES) else {
        err(
            out,
            request_id,
            "invalid_request",
            "daemon.auth.credential.revoke requires 'credentialId'",
        );
        return;
    };
    // Self-revoke of one's own credential needs no access.manage —
    // except for service principals, which cannot manage their own
    // access (docs/hub.md); a normal session revokes them.
    let (is_self, is_service, caller_principal) = {
        let s = session.lock().await;
        (
            s.credential_id.as_deref() == Some(credential_id.as_str()),
            s.principal_kind == Some(PrincipalKind::Service),
            s.principal_id.clone(),
        )
    };
    if is_service {
        // Fail closed: a lookup error (corrupt/unreadable
        // store) must not read as "not a service credential"
        // and wave the revoke through — the guard could not
        // prove the target is revocable by this caller.
        let credential_owner = {
            let credential_id = credential_id.clone();
            match auth_store_blocking(ctx, move |auth| auth.credential_owner(&credential_id)).await
            {
                Ok(owner) => owner,
                Err(e) => {
                    err(out, request_id, e.code(), &e.to_string());
                    return;
                }
            }
        };
        if let Some((owner, kind)) = credential_owner {
            if kind == PrincipalKind::Service || Some(&owner) == caller_principal.as_ref() {
                err(
                    out,
                    request_id,
                    "permission_denied",
                    "service principals cannot revoke service credentials",
                );
                return;
            }
        }
    }
    if !is_self && !require_any(session, out, request_id, &[PERM_ACCESS_MANAGE]).await {
        return;
    }
    let required: &[&str] = if is_self { &[] } else { &[PERM_ACCESS_MANAGE] };
    let Some(authority) =
        capture_commit_authority(session, out, request_id, &caller_principal, required).await
    else {
        return;
    };
    // Commit + response + eviction as one detached unit,
    // gate claimed inside the store flock: aborting this
    // handler while queued revokes nothing; aborting after
    // the claim still evicts instead of leaving the revoked
    // credential's sessions live until the revalidation
    // tick. Response first inside the unit, then evict
    // (including the caller on self-revoke; writer is FIFO).
    let detached_ctx = ctx.clone();
    let detached_out = out.clone();
    let detached_request_id = request_id.map(str::to_string);
    let outcome = run_detached_commit(move |gate| async move {
        // Commit + evict under the eviction lock, against
        // the revalidation tick (see `eviction_lock`).
        let _eviction_guard = detached_ctx.eviction_lock.lock().await;
        let revoked = auth_store_blocking(&detached_ctx, {
            let credential_id = credential_id.clone();
            move |auth| auth.revoke_credential_gated(&credential_id, Some(&authority), Some(&gate))
        })
        .await?;
        send(
            &detached_out,
            rpc_response(
                "daemon.auth.credential.revoke",
                detached_request_id.as_deref(),
                json!({ "revoked": revoked, "credentialId": credential_id }),
            ),
        );
        if revoked {
            evict_sessions(&detached_ctx, None, |s| {
                s.credential_id.as_deref() == Some(credential_id.as_str())
            })
            .await;
        }
        Ok::<(), crate::auth::AuthError>(())
    })
    .await;
    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(e)) => err(out, request_id, e.code(), &e.to_string()),
        Err(_) => err(
            out,
            request_id,
            "auth_store_error",
            "credential revoke task failed",
        ),
    }
}

async fn handle_principal_revoke(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    body: &Value,
) {
    if !require_any(session, out, request_id, &[PERM_ACCESS_MANAGE]).await {
        return;
    }
    if body
        .get("principalId")
        .and_then(Value::as_str)
        .is_some_and(|v| v.len() > 256)
    {
        err(out, request_id, "invalid_request", "principalId too long");
        return;
    }
    let Some(principal_id) = req_str_capped(body, "principalId", MAX_RPC_ID_BYTES) else {
        err(
            out,
            request_id,
            "invalid_request",
            "daemon.auth.principal.revoke requires 'principalId'",
        );
        return;
    };
    // Service principals cannot revoke themselves even with
    // access.manage (docs/hub.md); revoking linked device principals
    // stays allowed. Copy the caller's kind/principal and
    // drop the session lock before the store lookup: holding
    // it across the blocking await stalls every other frame
    // on this session behind a flock wait. Fail closed on a
    // lookup error, as in credential revoke.
    let (caller_kind, caller_principal) = {
        let s = session.lock().await;
        (s.principal_kind, s.principal_id.clone())
    };
    if caller_kind == Some(PrincipalKind::Service) {
        let target_kind = match auth_store_blocking(ctx, {
            let principal_id = principal_id.clone();
            move |auth| auth.principal_kind_of(&principal_id)
        })
        .await
        {
            Ok(kind) => kind,
            Err(e) => {
                err(out, request_id, e.code(), &e.to_string());
                return;
            }
        };
        if target_kind == Some(PrincipalKind::Service) {
            err(
                out,
                request_id,
                "permission_denied",
                "service principals cannot revoke service principals",
            );
            return;
        }
    }
    let Some(authority) = capture_commit_authority(
        session,
        out,
        request_id,
        &caller_principal,
        &[PERM_ACCESS_MANAGE],
    )
    .await
    else {
        return;
    };
    // Commit + response + eviction detached, as in
    // credential revoke: abort after the claim still
    // evicts the revoked principal's sessions.
    let detached_ctx = ctx.clone();
    let detached_out = out.clone();
    let detached_request_id = request_id.map(str::to_string);
    let outcome = run_detached_commit(move |gate| async move {
        // Commit + evict under the eviction lock, against
        // the revalidation tick (see `eviction_lock`).
        let _eviction_guard = detached_ctx.eviction_lock.lock().await;
        let revoked = auth_store_blocking(&detached_ctx, {
            let principal_id = principal_id.clone();
            move |auth| auth.revoke_principal_gated(&principal_id, Some(&authority), Some(&gate))
        })
        .await?;
        send(
            &detached_out,
            rpc_response(
                "daemon.auth.principal.revoke",
                detached_request_id.as_deref(),
                json!({ "revoked": revoked, "principalId": principal_id }),
            ),
        );
        if revoked {
            evict_sessions(&detached_ctx, None, |s| {
                s.principal_id.as_deref() == Some(principal_id.as_str())
            })
            .await;
        }
        Ok::<(), crate::auth::AuthError>(())
    })
    .await;
    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(e)) => err(out, request_id, e.code(), &e.to_string()),
        Err(_) => err(
            out,
            request_id,
            "auth_store_error",
            "principal revoke task failed",
        ),
    }
}

async fn handle_principal_list(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
) {
    if !require_any(session, out, request_id, &[PERM_ACCESS_MANAGE]).await {
        return;
    }
    // Rows charged one at a time (BoundedRows) inside the
    // blocking store read: cloning every principal view
    // plus its Value tree first let parallel access.manage
    // callers clone the whole store uncharged.
    let rows = BoundedRows::new(
        out,
        ctx.global_inbound.clone(),
        "daemon.auth.principal.list",
        request_id,
        "principals",
    );
    match auth_store_blocking(ctx, move |auth| {
        let mut rows = rows;
        let mut outcome = RowPush::Accepted;
        auth.visit_principal_views(|view| {
            outcome = rows.push(serde_json::to_value(view).unwrap_or(Value::Null));
            outcome == RowPush::Accepted
        })?;
        Ok((rows, outcome))
    })
    .await
    {
        Ok((rows, outcome)) => settle_bounded_rows(
            rows,
            outcome,
            out,
            "daemon.auth.principal.list",
            request_id,
            "principals",
        ),
        Err(e) => err(out, request_id, e.code(), &e.to_string()),
    }
}

/// TS-compat `daemon.auth.password.set.request`:
/// `{password: string|null, currentPassword?}` ->
/// payload `{requestId, passwordConfigured, disconnectedSessionCount}`.
async fn handle_password_set(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    body: &Value,
) {
    if session.lock().await.principal_kind == Some(PrincipalKind::Service) {
        err(
            out,
            request_id,
            "permission_denied",
            "service principals cannot set the daemon password",
        );
        return;
    }
    if !require_all(
        session,
        out,
        request_id,
        &[PERM_DAEMON_MANAGE, PERM_ACCESS_MANAGE],
    )
    .await
    {
        return;
    }
    let Some(password_value) = body.get("password") else {
        err(
            out,
            request_id,
            "invalid_request",
            "daemon.auth.password.set requires 'password' (string or null)",
        );
        return;
    };
    // Borrowed until the caps below pass: a frame-sized
    // new password must not clone before `managed_by_env`
    // or the 72-byte check refuses it. Error precedence is
    // unchanged: missing, then wrong type, then
    // managed_by_env, then empty/oversize.
    let new_password: Option<&str> = match password_value {
        Value::Null => None,
        Value::String(p) => Some(p.as_str()),
        _ => {
            err(
                out,
                request_id,
                "invalid_password",
                "password must be a string or null",
            );
            return;
        }
    };
    if ctx.auth.password_managed_by_env() {
        err(
            out,
            request_id,
            "managed_by_env",
            "password is managed by environment and cannot be changed here",
        );
        return;
    }
    if let Some(p) = new_password {
        if p.is_empty() || p.len() > crate::auth::MAX_PASSWORD_BYTES {
            err(
                out,
                request_id,
                "invalid_password",
                "password must be non-empty and at most 72 UTF-8 bytes",
            );
            return;
        }
    }
    // Changing/removing an existing stored password requires proving the
    // current one — except from a local-credential session, which already
    // proved same-user filesystem access to the daemon home.
    let (auth_kind, conn_id, caller_principal) = {
        let s = session.lock().await;
        (s.auth_kind.clone(), s.conn_id, s.principal_id.clone())
    };
    // One facts read: the epoch's presence is exactly
    // "configured" (env-managed was refused above), and
    // deriving both from it keeps them consistent across a
    // concurrent rotation.
    let password_epoch = ctx.auth.password_epoch();
    if password_epoch.is_some() && auth_kind.as_deref() != Some("localCredential") {
        let Some(current) = body.get("currentPassword").and_then(|v| v.as_str()) else {
            err(
                out,
                request_id,
                "current_password_required",
                "currentPassword is required to change the daemon password",
            );
            return;
        };
        // Oversize current passwords are known-incorrect
        // borrowed (stored passwords fit 72 bytes;
        // env-managed refused above): the limiter still
        // runs first (`throttled` beats `incorrect_password`)
        // and the failure still records, without cloning
        // the frame-sized candidate.
        match verify_password_limited(
            ctx,
            password_candidate(ctx, current),
            session_peer_ip(session).await,
            None,
        )
        .await
        {
            Err(()) => {
                err(out, request_id, "throttled", "too many auth attempts");
                return;
            }
            Ok((false, _)) => {
                err(out, request_id, "incorrect_password", "incorrect password");
                return;
            }
            Ok((true, _)) => {}
        }
    }
    let hash = match new_password {
        Some(p) => {
            // bcrypt hashing is deliberately expensive and was
            // the one unbounded bcrypt surface (verify/pairing
            // run under attempt limiters): cap concurrent
            // hashes daemon-wide, try-acquire only — past the
            // cap the caller retries instead of queueing more
            // CPU-bound blocking work. The permit rides into
            // the blocking closure so an aborted handler does
            // not free the slot while its hash still runs.
            let Some(hash_permit) = ctx
                .auth
                .password_hash_slots
                .clone()
                .try_acquire_owned()
                .ok()
            else {
                err(
                    out,
                    request_id,
                    "resource_limit",
                    "too many password hashes in flight; retry",
                );
                return;
            };
            let p = p.to_string();
            match tokio::task::spawn_blocking(move || {
                let _hash_permit = hash_permit;
                AuthManager::hash_password(&p)
            })
            .await
            {
                Ok(Ok(hash)) => Some(hash),
                Ok(Err(e)) => {
                    err(out, request_id, e.code(), &e.to_string());
                    return;
                }
                Err(_) => {
                    err(
                        out,
                        request_id,
                        "auth_store_error",
                        "password hashing failed",
                    );
                    return;
                }
            }
        }
        None => None,
    };
    let Some(authority) = capture_commit_authority(
        session,
        out,
        request_id,
        &caller_principal,
        &[PERM_DAEMON_MANAGE, PERM_ACCESS_MANAGE],
    )
    .await
    else {
        return;
    };
    // Epoch digest of the password being installed (the
    // stored hash decides the epoch; removal is `None`), for
    // refreshing the caller's own session below — computed
    // from the hash itself, not re-read after the write, so
    // a racing external rotation is not adopted unproved.
    let installed_digest = crate::auth::AuthManager::digest_password_epoch(
        &hash.as_ref().map(|hash| format!("store:{hash}")),
    );
    // Commit + caller refresh + eviction as one detached
    // unit, gate claimed inside the store closure: aborting
    // this handler while the commit queues on the flock
    // rotates nothing; aborting after the claim (the old
    // shape lost the eviction here, leaving credential and
    // local-credential sessions live under the rotated
    // password) still refreshes and evicts to completion.
    let detached_ctx = ctx.clone();
    let detached_session = session.clone();
    let password_configured = new_password.is_some();
    let outcome = run_detached_commit(move |gate| async move {
        // Commit + caller refresh + evict + broadcast under
        // the eviction lock, against the revalidation tick
        // (see `eviction_lock`): the tick must neither steal
        // this unit's evictions (the reported
        // `disconnectedSessionCount` then undercounts) nor
        // evict the refreshed caller on its pre-commit
        // snapshot.
        let _eviction_guard = detached_ctx.eviction_lock.lock().await;
        auth_store_blocking(&detached_ctx, move |auth| {
            auth.set_password_hash_cas_gated(&password_epoch, hash, Some(&authority), Some(&gate))
        })
        .await?;
        // The caller is excluded from the eviction below, so
        // refresh its admission epoch to the one it just
        // installed (or `None` on removal, matching the
        // stay-admitted removal semantics); otherwise the
        // revalidation tick would evict the caller within a
        // second for holding the pre-rotation digest. A racing
        // external rotation after this still mismatches and
        // evicts, as it should.
        {
            let mut s = detached_session.lock().await;
            if s.authenticated && s.auth_kind.as_deref() == Some("password") {
                s.password_epoch_digest = installed_digest;
            }
        }
        let disconnected = if password_configured {
            // Set/change evicts every other session; they must re-admit.
            evict_sessions(&detached_ctx, conn_id, |_| true).await
        } else {
            // Removal evicts sessions admitted by that password:
            // their authority came from a credential that no
            // longer exists. Other sessions (local credential,
            // pairing credential, the caller) stay and get fresh
            // server_info.
            let evicted = evict_sessions(&detached_ctx, conn_id, |s| {
                s.auth_kind.as_deref() == Some("password")
            })
            .await;
            broadcast_server_info(&detached_ctx).await;
            evicted
        };
        Ok::<usize, crate::auth::AuthError>(disconnected)
    })
    .await;
    let disconnected = match outcome {
        Ok(Ok(disconnected)) => disconnected,
        Ok(Err(e)) => {
            err(out, request_id, e.code(), &e.to_string());
            return;
        }
        Err(_) => {
            err(
                out,
                request_id,
                "auth_store_error",
                "password set task failed",
            );
            return;
        }
    };
    send(
        out,
        rpc_response(
            "daemon.auth.password.set",
            request_id,
            json!({
                "passwordConfigured": password_configured,
                "disconnectedSessionCount": disconnected,
            }),
        ),
    );
}

// ---------------------------------------------------------------------------
// Admitted-session RPCs
// ---------------------------------------------------------------------------

async fn skills_rpc<F>(
    ctx: &RpcContext,
    out: &Out,
    request_id: Option<&str>,
    rpc_name: &str,
    operation: F,
) where
    F: FnOnce(&agents_core::SkillsController) -> agents_core::Result<agents_core::SkillsSnapshot>
        + Send
        + 'static,
{
    let skills = ctx.skills.clone();
    match tokio::task::spawn_blocking(move || operation(&skills)).await {
        Ok(Ok(snapshot)) => send(
            out,
            rpc_response(
                rpc_name,
                request_id,
                serde_json::to_value(snapshot).unwrap_or_default(),
            ),
        ),
        Ok(Err(e)) => err(
            out,
            request_id,
            core_error_code(&e, "skills_error"),
            &e.to_string(),
        ),
        Err(e) => err(out, request_id, "skills_error", &e.to_string()),
    }
}

/// Mutating skills RPC (save-selection/reconcile/uninstall/
/// import-legacy): the operation runs as a detached unit on
/// the blocking pool behind a [`CommitGate`] plus the epoch
/// snapshot captured atomically with the `daemon.manage`
/// grant check. The controller queues on the controller
/// mutex and the `skills.lock` flock (60s) inside
/// `spawn_blocking`, which handler abort cannot recall, so
/// the guard claims inside the flock after transaction
/// recovery and before `Transaction::begin`/`patch_config`:
/// eviction/attenuation/abort during the wait commits
/// nothing (`permission_denied`), and abort after the claim
/// leaves the detached convergence/import (and its status
/// snapshot) to finish instead of stranding a half-applied
/// transaction. Read-only status stays on [`skills_rpc`].
async fn skills_rpc_gated<F>(
    ctx: &RpcContext,
    out: &Out,
    request_id: Option<&str>,
    rpc_name: &str,
    epoch: agents_core::AuthorityEpochSnapshot,
    operation: F,
) where
    F: FnOnce(
            &agents_core::SkillsController,
            Option<agents_core::CommitGuard>,
        ) -> agents_core::Result<agents_core::SkillsSnapshot>
        + Send
        + 'static,
{
    let skills = ctx.skills.clone();
    let outcome = run_detached_commit(move |gate| async move {
        let guard = Some(agents_core::CommitGuard::new(gate, epoch));
        tokio::task::spawn_blocking(move || operation(&skills, guard)).await
    })
    .await;
    match outcome {
        Ok(Ok(Ok(snapshot))) => send(
            out,
            rpc_response(
                rpc_name,
                request_id,
                serde_json::to_value(snapshot).unwrap_or_default(),
            ),
        ),
        Ok(Ok(Err(e))) => err(
            out,
            request_id,
            core_error_code(&e, "skills_error"),
            &e.to_string(),
        ),
        Ok(Err(e)) => err(out, request_id, "skills_error", &e.to_string()),
        Err(e) => err(out, request_id, "skills_error", &e.to_string()),
    }
}

static FORGE_SLOTS: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
/// Acquire per-session (2) then daemon-wide (8) forge slots;
/// try-acquire only, past either cap the caller answers
/// `resource_limit` instead of queueing behind 60s CLI calls.
async fn forge_slots(
    session: &Arc<Mutex<SessionState>>,
) -> Option<(
    tokio::sync::OwnedSemaphorePermit,
    tokio::sync::OwnedSemaphorePermit,
)> {
    let session_slots = {
        let mut s = session.lock().await;
        s.forge_slots
            .get_or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(MAX_FORGE_PER_SESSION)))
            .clone()
    };
    let session_permit = session_slots.try_acquire_owned().ok()?;
    let global_permit = FORGE_SLOTS
        .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(MAX_FORGE_GLOBAL)))
        .clone()
        .try_acquire_owned()
        .ok()?;
    Some((session_permit, global_permit))
}
async fn forge_rpc<F>(
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    rpc_name: &str,
    host: Option<String>,
    operation: F,
) where
    F: FnOnce(&agents_core::forge_github::GitHubClient) -> agents_core::Result<Value>
        + Send
        + 'static,
{
    let Some(slots) = forge_slots(session).await else {
        err(
            out,
            request_id,
            "resource_limit",
            "too many concurrent forge operations",
        );
        return;
    };
    // The permits move INTO the blocking closure: aborting
    // this async task (disconnect/evict) cannot recall a
    // started `spawn_blocking`, so permits held here would
    // release while the forge CLI (60s, checkout 300s) is
    // still running — cap bypass by disconnect churn. Held
    // in the closure they release only at CLI exit.
    // Cancellation rides the same path: the guard lives in
    // this async future across the await, so abort/drop
    // cancels the token the client's runners captured and the
    // blocking thread kills and reaps the CLI process group.
    // That stops the local CLI only — a mutation request
    // already sent to the forge may still land after revoke;
    // it stays counted against the caps until the CLI exits.
    let cancel = agents_core::subprocess::CancelToken::new();
    let mut cancel_guard = agents_core::subprocess::CancelOnDrop::new(cancel.clone());
    let result = tokio::task::spawn_blocking(move || {
        let _slots = slots;
        let client = match &host {
            // Pin with the normalized host, never the raw
            // caller string (validated at the forge gate).
            Some(host) => agents_core::forge_github::GitHubClient::with_host(
                &agents_core::forge::normalize_host(host),
            ),
            None => agents_core::forge_github::GitHubClient::new(),
        }
        .with_cancellation(cancel);
        operation(&client)
    })
    .await;
    // Blocking work finished normally: a later drop of this
    // future must not cancel anything.
    cancel_guard.disarm();
    match result {
        Ok(Ok(payload)) => send(out, rpc_response(rpc_name, request_id, payload)),
        Ok(Err(e)) => err(
            out,
            request_id,
            core_error_code(&e, "forge_error"),
            &e.to_string(),
        ),
        Err(e) => err(out, request_id, "forge_error", &e.to_string()),
    }
}

async fn gitlab_rpc<F>(
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    rpc_name: &str,
    operation: F,
) where
    F: FnOnce(&agents_core::forge_gitlab::GitLabClient) -> agents_core::Result<Value>
        + Send
        + 'static,
{
    let Some(slots) = forge_slots(session).await else {
        err(
            out,
            request_id,
            "resource_limit",
            "too many concurrent forge operations",
        );
        return;
    };
    // Permits move into the blocking closure (see
    // `forge_rpc`): they must outlive an abort of this
    // async task and release only when the CLI exits. The
    // cancel guard likewise lives in this future across the
    // await: abort/drop kills the local CLI process group
    // (a request already sent to GitLab may still land).
    let cancel = agents_core::subprocess::CancelToken::new();
    let mut cancel_guard = agents_core::subprocess::CancelOnDrop::new(cancel.clone());
    let result = tokio::task::spawn_blocking(move || {
        let _slots = slots;
        operation(&agents_core::forge_gitlab::GitLabClient::new().with_cancellation(cancel))
    })
    .await;
    cancel_guard.disarm();
    match result {
        Ok(Ok(payload)) => send(out, rpc_response(rpc_name, request_id, payload)),
        Ok(Err(e)) => err(
            out,
            request_id,
            core_error_code(&e, "forge_error"),
            &e.to_string(),
        ),
        Err(e) => err(out, request_id, "forge_error", &e.to_string()),
    }
}

async fn gitea_rpc<F>(
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    request_id: Option<&str>,
    rpc_name: &str,
    operation: F,
) where
    F: FnOnce(&agents_core::forge_gitea::GiteaClient) -> agents_core::Result<Value>
        + Send
        + 'static,
{
    let Some(slots) = forge_slots(session).await else {
        err(
            out,
            request_id,
            "resource_limit",
            "too many concurrent forge operations",
        );
        return;
    };
    // Permits move into the blocking closure (see
    // `forge_rpc`): they must outlive an abort of this
    // async task and release only when the CLI exits. The
    // cancel guard likewise lives in this future across the
    // await: abort/drop kills the local CLI process group
    // (a request already sent to the instance may still
    // land).
    let cancel = agents_core::subprocess::CancelToken::new();
    let mut cancel_guard = agents_core::subprocess::CancelOnDrop::new(cancel.clone());
    let result = tokio::task::spawn_blocking(move || {
        let _slots = slots;
        operation(&agents_core::forge_gitea::GiteaClient::new().with_cancellation(cancel))
    })
    .await;
    cancel_guard.disarm();
    match result {
        Ok(Ok(payload)) => send(out, rpc_response(rpc_name, request_id, payload)),
        Ok(Err(e)) => err(
            out,
            request_id,
            core_error_code(&e, "forge_error"),
            &e.to_string(),
        ),
        Err(e) => err(out, request_id, "forge_error", &e.to_string()),
    }
}

static PLUGIN_RELOAD_SLOTS: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> =
    std::sync::OnceLock::new();
/// Acquire per-session (2) then daemon-wide (8) plugin-reload
/// resolve slots; try-acquire only, past either cap the
/// caller answers `resource_limit` instead of queueing
/// behind 300s-per-command git resolves.
async fn plugin_reload_slots(
    session: &Arc<Mutex<SessionState>>,
) -> Option<(
    tokio::sync::OwnedSemaphorePermit,
    tokio::sync::OwnedSemaphorePermit,
)> {
    let session_slots = {
        let mut s = session.lock().await;
        s.plugin_reload_slots
            .get_or_insert_with(|| {
                Arc::new(tokio::sync::Semaphore::new(MAX_PLUGIN_RELOAD_PER_SESSION))
            })
            .clone()
    };
    let session_permit = session_slots.try_acquire_owned().ok()?;
    let global_permit = PLUGIN_RELOAD_SLOTS
        .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(MAX_PLUGIN_RELOAD_GLOBAL)))
        .clone()
        .try_acquire_owned()
        .ok()?;
    Some((session_permit, global_permit))
}

/// Two config entries are the same reload target only when
/// every field the resolve/replace consumes is identical:
/// source shape (`source`/`path`/`url`/`ref`/`subdir`),
/// `enabled`, the operator grant, the initial settings, and
/// any unknown keys (a typo introduced mid-resolve must not
/// be silently ignored by the stale entry).
fn plugin_reload_entry_matches(
    expected: &agents_core::PluginSourceConfig,
    fresh: &agents_core::PluginSourceConfig,
) -> bool {
    expected.source == fresh.source
        && expected.path == fresh.path
        && expected.url == fresh.url
        && expected.git_ref == fresh.git_ref
        && expected.subdir == fresh.subdir
        && expected.enabled == fresh.enabled
        && expected.permissions == fresh.permissions
        && expected.settings == fresh.settings
        && expected.extra == fresh.extra
}

/// Validate one `plugin.reload` config read. With
/// `expected: None` (the read that starts the reload) this
/// is the entry gate: plugins enabled, entry present and
/// enabled, no typo'd keys. With `expected: Some(entry)`
/// (the re-read after source resolution, which can spend
/// minutes in git clone/fetch) the fresh entry must still
/// pass that gate *and* be identical to the entry the
/// source was resolved from: an operator who disabled the
/// plugin, narrowed its grant, changed its settings, or
/// pointed it at another source mid-resolve must not get a
/// fresh generation spawned from the stale wider entry —
/// the reload refuses and the operator retries against the
/// config now on disk. `Err` is the wire `(code, message)`.
fn validate_plugin_reload_config(
    config: &mut agents_core::DaemonConfig,
    plugin_id: &str,
    expected: Option<&agents_core::PluginSourceConfig>,
) -> Result<agents_core::PluginSourceConfig, (&'static str, String)> {
    if !config.plugins_enabled {
        return Err((
            "plugins_disabled",
            "plugins are disabled: set pluginsEnabled=true in config.json".to_string(),
        ));
    }
    // Take the entry out of the freshly-read config
    // instead of cloning it (settings object included):
    // the config is discarded after this read either way.
    let Some(entry) = config.plugins.remove(plugin_id) else {
        return Err((
            "plugin_not_found",
            format!("no plugin '{}' in config.json", echo_id_capped(plugin_id)),
        ));
    };
    if !entry.enabled {
        return Err((
            "plugins_disabled",
            format!(
                "plugin '{}' is disabled in config.json",
                echo_id_capped(plugin_id)
            ),
        ));
    }
    let typos = entry.typo_keys();
    if !typos.is_empty() {
        let detail = typos
            .iter()
            .map(|(written, suggested)| format!("'{written}' (did you mean '{suggested}'?)"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err((
            "plugin_error",
            format!("plugin config has unknown near-miss key(s): {detail}"),
        ));
    }
    if let Some(expected) = expected {
        if !plugin_reload_entry_matches(expected, &entry) {
            return Err((
                "plugin_error",
                format!(
                    "plugin '{plugin_id}' config changed during reload; \
                     retry the reload"
                ),
            ));
        }
    }
    Ok(entry)
}

/// The committing half of `plugin.reload`, run as one
/// detached gated unit (see `run_detached_gated`): resolve
/// the source off-executor, re-read config and require the
/// entry unchanged, recheck the epoch, then replace the
/// registration behind the same guard (which claims again
/// inside the replace at its shutdown/register/spawn/
/// initialize points).
///
/// The reload permits move INTO the blocking resolve
/// closure: aborting the handler cannot recall a started
/// `spawn_blocking`, so permits held by the async side
/// would release while the git clone/fetch (300s per
/// command) is still detached — cap bypass by disconnect
/// churn. Held in the closure they release only at git
/// exit. Cancellation rides the handler-side `CancelOnDrop`
/// guard: abort/drop before the replace claim cancels the
/// token, and the resolve group-kills the git process
/// instead of running detached; the gate claim then refuses
/// the replace either way. Abort after the replace claim
/// leaves this detached unit to finish (or roll back at
/// the next epoch recheck) instead of stranding a
/// half-replaced registration.
async fn plugin_reload_gated(
    ctx: RpcContext,
    plugin_id: String,
    entry: agents_core::PluginSourceConfig,
    guard: agents_core::CommitGuard,
    cancel: agents_core::subprocess::CancelToken,
    permits: (
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    ),
) -> Result<agents_plugins::PluginInfo, (&'static str, String)> {
    let authority_changed = || {
        (
            "permission_denied",
            "session authority changed before the plugin reload committed".to_string(),
        )
    };
    // Handler aborted (or session evicted/attenuated) before
    // this unit started: resolve nothing.
    guard.check().map_err(|_| authority_changed())?;
    let home = ctx.core.home().clone();
    let resolve_id = plugin_id.clone();
    let resolve_entry = entry.source_only_clone();
    let resolved = tokio::task::spawn_blocking(move || {
        let _permits = permits;
        agents_plugins::resolve_plugin_source_with_cancel(
            &home,
            &resolve_id,
            &resolve_entry,
            Some(cancel),
        )
    })
    .await
    .unwrap_or_else(|e| {
        Err(agents_plugins::PluginError::Io {
            plugin: plugin_id.clone(),
            message: format!("plugin source resolve task: {e}"),
        })
    });
    let directory = resolved.map_err(|e| {
        (
            plugin_error_code(&e, "plugin_error"),
            plugin_error_message(&e),
        )
    })?;
    // Re-read config after the resolve: the entry that was
    // resolved may no longer be the entry on disk (see
    // `validate_plugin_reload_config`).
    let mut config = ctx
        .core
        .load_daemon_config_async()
        .await
        .map_err(|e| (core_error_code(&e, "plugin_error"), e.to_string()))?;
    let mut fresh = validate_plugin_reload_config(&mut config, &plugin_id, Some(&entry))?;
    // Epoch recheck immediately before the replace; the
    // guard claims again inside it at each commit point.
    guard.check().map_err(|_| authority_changed())?;
    ctx.plugins
        .replace_registration_gated(
            &directory,
            &plugin_id,
            fresh.permissions.as_deref(),
            fresh.settings.take(),
            Some(guard),
        )
        .await
        .map_err(|e| {
            (
                plugin_error_code(&e, "plugin_error"),
                plugin_error_message(&e),
            )
        })
}

/// Parse a `schedule.update` body strictly: a present field with
/// the wrong type is `invalid_request`, never a silent clear.
/// (`name: 123` used to map to `Some(None)` and erase the name;
/// `maxRuns: "x"` erased the cap and `maxRuns: 2^32` truncated
/// to 0.) Explicit `null` still clears `name`/`maxRuns`.
fn parse_schedule_update(body: &Value) -> std::result::Result<agents_core::ScheduleUpdate, String> {
    let name = match body.get("name") {
        None => None,
        Some(Value::Null) => Some(None),
        Some(Value::String(name)) => Some(Some(name.clone())),
        Some(_) => {
            return Err("schedule.update 'name' must be a string or null".into());
        }
    };
    let max_runs = match body.get("maxRuns") {
        None => None,
        Some(Value::Null) => Some(None),
        Some(value) => match value.as_u64().and_then(|n| u32::try_from(n).ok()) {
            Some(n) => Some(Some(n)),
            None => {
                return Err(
                    "schedule.update 'maxRuns' must be a non-negative integer or null".into(),
                );
            }
        },
    };
    let cadence = match body.get("cadence") {
        None => None,
        Some(value) => {
            // Borrowed admission cap before the clone.
            if schedule_subtree_over_admission(value) {
                return Err(schedule_admission_cap_message());
            }
            Some(
                serde_json::from_value(value.clone())
                    .map_err(|_| "schedule.update 'cadence' is malformed".to_string())?,
            )
        }
    };
    let prompt = match body.get("prompt") {
        None | Some(Value::Null) => None,
        Some(Value::String(prompt)) => Some(prompt.clone()),
        Some(_) => {
            return Err("schedule.update 'prompt' must be a string".into());
        }
    };
    Ok(agents_core::ScheduleUpdate {
        name,
        prompt,
        cadence,
        max_runs,
    })
}

/// RPCs dispatched on a spawned task instead of inline on the
/// connection reader: forge/plugin calls, provider catalog and
/// usage reports, host forwarding, git status, the
/// external-state-refreshing list reads (`agent.list`,
/// `workspace.list`, `workspace.labels.list`: each merges
/// secondary-process records on the blocking pool, and
/// `workspace.list` additionally derives `forgeWeb` per
/// workspace), the mutations
/// that can block on provider/process/filesystem work
/// (agent/workspace creation, archive/delete teardown, skills
/// convergence, daemon config patch + provider reload), and
/// every flock-bound mutation (schedule/host/labels/auth-store/
/// agent+workspace metadata/mode/model/title/pin/detach/
/// attention): each waits up to 10s on a cross-process flock
/// (password-set additionally bcrypt-hashes), so awaiting one
/// on the reader head-of-line blocked ping, reads, and sibling
/// virtual channels sharing the connection, with no cap on how
/// many connections could pile onto the blocking pool. As long
/// RPCs they take the per-session + daemon-wide caps and the
/// admission-generation abort registration; ordering is the
/// documented spawned-RPC caveat (await the response before a
/// dependent call), not wire order.
fn is_long_rpc(msg_type: &str) -> bool {
    msg_type.starts_with("forge.")
        || msg_type.starts_with("plugin.")
        || msg_type.starts_with("agent.skills.")
        || matches!(
            msg_type,
            "provider.list.request"
                | "usage.list_reports.request"
                // Refreshing list reads (see fn docs): spawned
                // under the caps + abort registration, so a
                // slow merge / forgeWeb derivation cannot
                // head-of-line block ping or sibling channels,
                // and a list burst cannot queue unbounded on
                // the blocking pool. Concurrent refreshes
                // single-flight in the core, so the burst
                // shares one fingerprint + merge.
                | "agent.list.request"
                | "workspace.list.request"
                | "workspace.labels.list.request"
                | "host.call.request"
                | "host.probe.request"
                | "workspace.git.status.request"
                | "workspace.script.run.request"
                | "workspace.create.request"
                // Workspace archive/unarchive/recovery cascade
                // into agent archive/teardown, git worktree
                // removal/recreation, and native unarchive
                // hooks: minutes-scale work that must not
                // head-of-line block the connection (the CLI
                // already allows these 600s routed). The
                // recovery *inspect* read stays inline.
                | "workspace.archive.request"
                | "workspace.unarchive.request"
                | "workspace.recovery.restore.request"
                | "agent.create.request"
                | "agent.archive.request"
                | "agent.delete.request"
                // Agent operations that wait on a turn / op lock:
                // these used to spawn unbounded detached tasks
                // inside the handler, bypassing the per-connection
                // cap — a client could queue unlimited stale runs
                // behind one agent's op lock and disconnect.
                | "agent.run.request"
                | "agent.provider.switch.request"
                | "agent.queue.promote.request"
                | "agent.timeline.rewind.request"
                | "agent.fork.request"
                | "daemon.config.update.request"
                // Flock-bound mutations (see fn docs): schedule
                // file, hosts registry, workspace registry /
                // label catalog, auth store, and agent-record
                // saves each wait on a cross-process flock.
                | "agent.attention.acknowledge.request"
                | "agent.detach.request"
                | "agent.metadata.update.request"
                | "agent.mode.set.request"
                | "agent.model.set.request"
                | "daemon.auth.credential.revoke.request"
                | "daemon.auth.pairing.create.request"
                | "daemon.auth.password.set.request"
                | "daemon.auth.principal.revoke.request"
                | "host.add.request"
                | "host.remove.request"
                | "host.update.request"
                | "schedule.create.request"
                | "schedule.delete.request"
                | "schedule.pause.request"
                | "schedule.resume.request"
                | "schedule.update.request"
                | "workspace.labels.create.request"
                | "workspace.labels.delete.request"
                | "workspace.labels.set.request"
                | "workspace.labels.update.request"
                | "workspace.metadata.update.request"
                | "workspace.pin.set.request"
                | "workspace.title.set.request"
        )
}

/// Spawn a long RPC under the session's current admission:
/// the task rechecks the admission generation before running
/// (revocation/channel-close between dispatch and first poll
/// refuses), and its abort handle is registered on the
/// session so eviction aborts it mid-await instead of
/// letting it complete a mutation under revoked authority.
/// Registration rechecks the generation too, closing the
/// race where eviction drained the handle list before this
/// task registered.
async fn spawn_long_rpc<F>(
    session: &Arc<Mutex<SessionState>>,
    work: F,
) -> tokio::task::JoinHandle<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let generation = session.lock().await.admission_generation;
    let task_session = session.clone();
    let handle = tokio::spawn(async move {
        let current = {
            let s = task_session.lock().await;
            s.authenticated && s.admission_generation == generation
        };
        if current {
            work.await;
        }
    });
    let mut s = session.lock().await;
    if s.authenticated && s.admission_generation == generation {
        s.long_rpc_tasks.retain(|task| !task.is_finished());
        s.long_rpc_tasks.push(handle.abort_handle());
    } else {
        handle.abort();
    }
    handle
}

/// Admit one long RPC under both caps: per-session first
/// (the existing refusal), then the daemon-wide semaphore
/// shared across sessions/channels. Try-acquire only — past
/// either cap the caller answers `resource_limit` instead of
/// queueing. Both permits move into the spawned task and are
/// released when it finishes or is aborted.
async fn try_admit_long_rpc(
    session: &Arc<Mutex<SessionState>>,
    global_slots: &Arc<tokio::sync::Semaphore>,
) -> Result<
    (
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    ),
    &'static str,
> {
    let session_slots = {
        let mut s = session.lock().await;
        s.long_rpc_slots
            .get_or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(MAX_LONG_RPCS_PER_SESSION)))
            .clone()
    };
    let session_permit = session_slots
        .try_acquire_owned()
        .map_err(|_| "too many long RPCs in flight on this connection")?;
    let global_permit = global_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| "too many long RPCs in flight on this daemon")?;
    Ok((session_permit, global_permit))
}

/// Inline RPCs that mutate durable/core state without a
/// cross-process flock wait: prompt admission, stop,
/// permission response, and queue withdraw stay awaited on
/// the reader so their wire ordering against each other is
/// preserved, but run through the abort-registered spawn:
/// eviction or attenuation landing after the permission gate,
/// while the handler awaits, aborts the handler instead of
/// letting the mutation commit under revoked authority.
/// Read-only and session-local RPCs stay plain inline.
/// Flock-bound mutations are long RPCs (is_long_rpc), which
/// spawn detached under the caps with the same admission
/// generation check + abort registration.
fn is_mutating_inline_rpc(msg_type: &str) -> bool {
    matches!(
        msg_type,
        "agent.permission.respond.request"
            | "agent.prompt.request"
            | "agent.queue.withdraw.request"
            | "agent.stop.request"
    )
}

/// Charge a retained `Value` clone against the daemon-wide
/// inbound budget and this physical connection's parse
/// account (shared with its virtual channels, so channel
/// churn cannot multiply one socket's retained-parse
/// share), before the clone is made. Spawned RPC body
/// clones go through here — long RPCs and mutating inline
/// RPCs alike: the mutating-inline clone was uncharged, so
/// a dense-junk prompt/stop/permission body duplicated its
/// `Value` tree for the handler's lifetime on top of the
/// original frame's parse charge, past either budget. So
/// does the `host.call` params clone, which duplicates the
/// client-controlled payload beside the already-charged
/// spawned body for the forwarded call's lifetime. The
/// caller answers `resource_limit` with the returned
/// message and clones/runs nothing on refusal; on success
/// the guards are held for as long as the clone is
/// retained and release on finish or abort. A physical
/// refusal drops the global guard, so a refused clone
/// leaves neither account charged.
async fn try_charge_clone(
    global_inbound: &Arc<GlobalInbound>,
    session: &Arc<Mutex<SessionState>>,
    value: &Value,
) -> Result<(InboundGuard, InboundGuard), &'static str> {
    let value_bytes = estimate_value_bytes(value).max(1);
    let inbound_guard = global_inbound
        .try_acquire(value_bytes)
        .ok_or("daemon inbound budget exceeded; retry")?;
    let physical_inbound = session.lock().await.physical_inbound_budget();
    let physical_inbound_guard = physical_inbound
        .try_acquire(value_bytes)
        .ok_or("connection inbound budget exceeded; retry")?;
    Ok((inbound_guard, physical_inbound_guard))
}

async fn dispatch_admitted(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    msg_type: &str,
    request_id: Option<&str>,
    body: &Value,
) {
    // No second hop: a virtual channel is already one routed
    // hop from its origin, so it may not select another host
    // through `host.call`/`host.probe` (docs/connected-hosts.md:
    // a routed API cannot select a second hop). Registration
    // management (`host.add`/`update`/`remove`/`list`) stays
    // available inside the channel under its qualified
    // producer. Rejected before the long-RPC spawn so the
    // refusal consumes no slots.
    if matches!(msg_type, "host.call.request" | "host.probe.request")
        && session.lock().await.virtual_channel
    {
        err(
            out,
            request_id,
            "permission_denied",
            "host.call/host.probe are not available on a virtual channel (no second hop); use a direct session",
        );
        return;
    }
    // Long RPCs run spawned so one slow call does not head-of-line
    // block ping/reads/other channels on this connection. Responses
    // may be out of order; requestId correlates. Cap in-flight.
    // Ordering caveat (docs/rpc-index.md): a pipelined dependent
    // call is not ordered behind a spawned one — a list read
    // pipelined behind/before a mutation or another list is
    // not ordered against it (await the list response when a
    // following call must reflect exactly that snapshot),
    // agent.create ->
    // agent.run, workspace.create -> agent.create, archive/delete
    // -> list, daemon.config.update -> config.get/provider.list,
    // agent.skills.* mutations -> get_status, and the flock-bound
    // mutations (schedule/host/labels/auth/metadata/mode/model
    // -> a following list/prompt/read that must reflect them)
    // must await the first response. Two pipelined calls of the
    // same kind are serialized where the handler locks (config
    // update, skills controller, the flock itself) but in spawn
    // order, not wire order.
    let long = is_long_rpc(msg_type);
    if long {
        let permits = match try_admit_long_rpc(session, &ctx.global_long_rpc_slots).await {
            Ok(permits) => permits,
            Err(message) => {
                err(out, request_id, "resource_limit", message);
                return;
            }
        };
        // The spawned task retains a body clone past dispatch:
        // charge it against both inbound budgets before
        // cloning (see `try_charge_clone`).
        let (inbound_guard, physical_inbound_guard) =
            match try_charge_clone(&ctx.global_inbound, session, body).await {
                Ok(guards) => guards,
                Err(message) => {
                    err(out, request_id, "resource_limit", message);
                    return;
                }
            };
        let (ctx, session, out, msg_type, request_id, body) = (
            ctx.clone(),
            session.clone(),
            out.clone(),
            msg_type.to_string(),
            request_id.map(str::to_string),
            body.clone(),
        );
        spawn_long_rpc(&session.clone(), async move {
            // Held for the whole spawned run (per-session +
            // daemon-wide); dropped on finish or abort.
            let _permits = permits;
            let _inbound_guard = inbound_guard;
            let _physical_inbound_guard = physical_inbound_guard;
            dispatch_admitted_inner(
                &ctx,
                &session,
                &out,
                &msg_type,
                request_id.as_deref(),
                &body,
            )
            .await;
        })
        .await;
        return;
    }
    if is_mutating_inline_rpc(msg_type) {
        // Awaited inline, but still spawned with a body clone
        // retained beside the original frame's parse charge
        // for the handler's lifetime: charge the clone
        // against both inbound budgets before cloning, like
        // a long RPC. Past either budget the handler does
        // not run and the caller answers `resource_limit`.
        let (inbound_guard, physical_inbound_guard) =
            match try_charge_clone(&ctx.global_inbound, session, body).await {
                Ok(guards) => guards,
                Err(message) => {
                    err(out, request_id, "resource_limit", message);
                    return;
                }
            };
        let (ctx, session, out, msg_type, request_id, body) = (
            ctx.clone(),
            session.clone(),
            out.clone(),
            msg_type.to_string(),
            request_id.map(str::to_string),
            body.clone(),
        );
        let handle = spawn_long_rpc(&session.clone(), async move {
            // Held for the whole spawned run; dropped on
            // finish or abort.
            let _inbound_guard = inbound_guard;
            let _physical_inbound_guard = physical_inbound_guard;
            dispatch_admitted_inner(
                &ctx,
                &session,
                &out,
                &msg_type,
                request_id.as_deref(),
                &body,
            )
            .await;
        })
        .await;
        // Awaited inline: ordering on this connection is
        // unchanged; an abort (evict/attenuate) simply ends
        // the handler without a response, as the socket is
        // being closed or re-admitted under new grants.
        let _ = handle.await;
        return;
    }
    dispatch_admitted_inner(ctx, session, out, msg_type, request_id, body).await;
}

async fn dispatch_admitted_inner(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    msg_type: &str,
    request_id: Option<&str>,
    body: &Value,
) {
    // Test-only: scope this context's detached-commit
    // counters so `run_detached_commit` units started by
    // this dispatch report waiter/claim/finished counts.
    #[cfg(test)]
    {
        return DETACHED_COUNTERS
            .scope(
                ctx.commit_counters.clone(),
                dispatch_admitted_inner_impl(ctx, session, out, msg_type, request_id, body),
            )
            .await;
    }
    #[cfg(not(test))]
    dispatch_admitted_inner_impl(ctx, session, out, msg_type, request_id, body).await
}

async fn dispatch_admitted_inner_impl(
    ctx: &RpcContext,
    session: &Arc<Mutex<SessionState>>,
    out: &Out,
    msg_type: &str,
    request_id: Option<&str>,
    body: &Value,
) {
    if let Err(message) = forge_rpc_gate(msg_type, body) {
        err(out, request_id, "invalid_request", &message);
        return;
    }
    // Attachment honesty: non-empty images/attachments on a
    // prompt-bearing request are refused before any receipt is
    // claimed or agent created, never silently dropped.
    // Schedule create/update scan recursively: the stored
    // prompt's attachment field can sit nested in the target
    // (`target.config.images`, a flat sibling, or an update
    // body field the update parser does not consume), where a
    // top-level-only check dropped it silently.
    if matches!(
        msg_type,
        "agent.create.request"
            | "agent.run.request"
            | "agent.prompt.request"
            | "agent.provider.switch.request"
    ) {
        if let Err(message) = agents_core::provider::reject_nonempty_attachments(body) {
            err(out, request_id, "attachments_unsupported", &message);
            return;
        }
    }
    if matches!(
        msg_type,
        "schedule.create.request" | "schedule.update.request"
    ) {
        if let Err(message) = agents_core::provider::reject_nonempty_attachments_recursive(body) {
            err(out, request_id, "attachments_unsupported", &message);
            return;
        }
    }
    match msg_type {
        "ping" => {
            if require_any(session, out, request_id, &[PERM_DAEMON_READ]).await {
                send(out, json!({ "type": "pong" }));
            }
        }
        "pong" => {}
        "daemon.auth.pairing.create.request" => {
            handle_pairing_create(ctx, session, out, request_id, body).await
        }
        "daemon.auth.credential.revoke.request" => {
            handle_credential_revoke(ctx, session, out, request_id, body).await
        }
        "daemon.auth.principal.list.request" => {
            handle_principal_list(ctx, session, out, request_id).await
        }
        "daemon.auth.principal.revoke.request" => {
            handle_principal_revoke(ctx, session, out, request_id, body).await
        }
        "daemon.auth.password.set.request" => {
            handle_password_set(ctx, session, out, request_id, body).await
        }
        "daemon.config.get.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_READ]).await {
                return;
            }
            match ctx.core.daemon_config_view_async().await {
                Ok(view) => send(
                    out,
                    rpc_response(
                        "daemon.config.get",
                        request_id,
                        json!({
                            "config": view.config,
                            "restartRequired": view.restart_required,
                            "storedNoConsumer": view.stored_no_consumer,
                        }),
                    ),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "daemon_config_get_failed"),
                    &e.to_string(),
                ),
            }
        }
        "daemon.config.update.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            // Sparse patch: only the requested fields are
            // written, `null` removes, lists replace whole
            // (docs/data-model.md §2). The store validates
            // known fields and classifies live vs
            // restart-required against the launch snapshot.
            let Some(patch) = body.get("patch").filter(|patch| patch.is_object()) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "daemon.config.update requires 'patch' as an object",
                );
                return;
            };
            // Early serialized cap, before cloning the patch
            // into the detached unit (and its config-update
            // queue / flock wait): the store re-checks, this
            // keeps a huge patch from being cloned and queued
            // just to be refused there.
            if agents_core::serialized_len_capped(patch, agents_core::MAX_CONFIG_PATCH_BYTES)
                > agents_core::MAX_CONFIG_PATCH_BYTES
            {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    &format!(
                        "daemon.config.update patch exceeds {} byte limit",
                        agents_core::MAX_CONFIG_PATCH_BYTES
                    ),
                );
                return;
            }
            // Patch + provider reload run detached behind a
            // commit gate + epoch snapshot claimed inside the
            // config flock: aborting/evicting this session
            // (revoke, disconnect) before the patch commits
            // cancels the update, but after the commit point
            // the reload always follows, so the live registry
            // can never be left stale behind the stored config
            // (see `CommitGate` / `apply_daemon_config_update`).
            let update_ctx = ctx.clone();
            let update_patch = patch.clone();
            match run_detached_commit(move |gate| {
                apply_daemon_config_update(update_ctx, update_patch, gate, epoch)
            })
            .await
            {
                Ok(Ok(result)) => {
                    send(
                        out,
                        rpc_response(
                            "daemon.config.update",
                            request_id,
                            json!({
                                "config": result.config,
                                "applied": result.applied,
                                "restartRequired": result.restart_required,
                                "storedNoConsumer": result.stored_no_consumer,
                            }),
                        ),
                    );
                }
                Ok(Err(ref e @ agents_core::AgentsError::InvalidConfig(ref message))) => {
                    err(out, request_id, e.wire_code(), message)
                }
                Ok(Err(e)) => err(
                    out,
                    request_id,
                    core_error_code(&e, "daemon_config_update_failed"),
                    &e.to_string(),
                ),
                Err(join_error) => err(
                    out,
                    request_id,
                    "daemon_config_update_failed",
                    &format!("daemon.config.update task failed: {join_error}"),
                ),
            }
        }
        "provider.list.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_READ]).await {
                return;
            }
            // Optional providerId narrows to one catalog; an
            // unknown/disabled id is provider_unavailable, a
            // failing catalog fetch degrades per-provider.
            let provider_id = match body.get("providerId") {
                None | Some(Value::Null) => None,
                Some(Value::String(id)) if !id.trim().is_empty() => Some(id.clone()),
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "provider.list 'providerId' must be a non-empty string",
                    );
                    return;
                }
            };
            let mut rows = BoundedRows::new(
                out,
                ctx.global_inbound.clone(),
                "provider.list",
                request_id,
                "providers",
            );
            let mut outcome = RowPush::Accepted;
            match ctx
                .core
                .visit_provider_catalogs(provider_id.as_deref(), |entry| {
                    outcome = rows.push(serde_json::to_value(entry).unwrap_or(Value::Null));
                    outcome == RowPush::Accepted
                })
                .await
            {
                Ok(()) => settle_bounded_rows(
                    rows,
                    outcome,
                    out,
                    "provider.list",
                    request_id,
                    "providers",
                ),
                Err(ref e @ agents_core::AgentsError::ProviderUnavailable(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no provider '{}'", echo_id_capped(id)),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "provider_catalog_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.list.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let Some(include_archived) =
                opt_bool_or_err(body, "includeArchived", false, out, request_id)
            else {
                return;
            };
            // Workspace-only visibility without the
            // `background_agents` hello capability: an inclusive
            // read still excludes agent-level background agents
            // (agents in background workspaces stay visible).
            let Some(include_background) =
                opt_bool_or_err(body, "includeBackground", false, out, request_id)
            else {
                return;
            };
            let include_background =
                include_background && session.lock().await.has_capability("background_agents");
            ctx.core.refresh_external_state().await;
            if out.is_dead_or_overflowed() {
                return;
            }
            // Rows are built and charged one at a time
            // (BoundedRows): cloning every record plus the
            // full response first let a large registry
            // materialize GiB before capped serialization
            // refused the frame at the outbound budget.
            let mut rows = BoundedRows::new(
                out,
                ctx.global_inbound.clone(),
                "agent.list",
                request_id,
                "agents",
            );
            let mut outcome = RowPush::Accepted;
            ctx.core
                .visit_agent_wire_rows(include_archived, include_background, |row| {
                    outcome = rows.push(row);
                    outcome == RowPush::Accepted
                })
                .await;
            settle_bounded_rows(rows, outcome, out, "agent.list", request_id, "agents");
        }
        "agent.create.request" => {
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(provider) =
                req_str_capped(body, "provider", agents_core::MAX_PROVIDER_ID_BYTES)
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.create requires 'provider'",
                );
                return;
            };
            let Some(cwd) = req_str(body, "cwd") else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.create requires 'cwd'",
                );
                return;
            };
            // `initialPrompt` is not an agent.create field (the
            // initial prompt is `prompt`): reject a non-null
            // value instead of silently creating an agent whose
            // prompt never runs. Null is absent, like every
            // other optional field here.
            if matches!(body.get("initialPrompt"), Some(v) if !v.is_null()) {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.create does not accept 'initialPrompt'; use 'prompt' (omit it with 'idempotencyKey')",
                );
                return;
            }
            // Full AgentSessionConfig parity: silently dropping
            // background/workspaceId/thinking/systemPrompt/
            // providerOptions/mcpServers made clients believe they
            // applied (audit loop 10).
            // Legacy featureValues fold under providerOptions
            // (explicit options win), matching CLI/MCP: a
            // direct RPC client's values must not vanish.
            let feature_values = match body.get("featureValues") {
                None | Some(Value::Null) => None,
                Some(v) => {
                    // Borrowed cap check before the clone:
                    // an oversize subtree is refused with
                    // the core admission message, not
                    // copied first.
                    if let Some(message) = agent_config_field_cap_error("featureValues", v) {
                        err(out, request_id, "invalid_request", &message);
                        return;
                    }
                    match serde_json::from_value::<std::collections::HashMap<String, Value>>(
                        v.clone(),
                    ) {
                        Ok(map) => Some(map),
                        Err(_) => {
                            err(
                                out,
                                request_id,
                                "invalid_request",
                                "agent.create 'featureValues' must be an object",
                            );
                            return;
                        }
                    }
                }
            };
            let provider_options = match body.get("providerOptions") {
                None | Some(Value::Null) => None,
                Some(v) => {
                    // Borrowed cap check before the clone:
                    // an oversize subtree is refused with
                    // the core admission message, not
                    // copied first.
                    if let Some(message) = agent_config_field_cap_error("providerOptions", v) {
                        err(out, request_id, "invalid_request", &message);
                        return;
                    }
                    match serde_json::from_value::<std::collections::HashMap<String, Value>>(
                        v.clone(),
                    ) {
                        Ok(map) => Some(map),
                        Err(_) => {
                            err(
                                out,
                                request_id,
                                "invalid_request",
                                "agent.create 'providerOptions' must be an object",
                            );
                            return;
                        }
                    }
                }
            };
            let provider_options = {
                let mut options = feature_values.unwrap_or_default();
                if let Some(explicit) = provider_options {
                    options.extend(explicit);
                }
                if options.is_empty() {
                    None
                } else {
                    Some(options)
                }
            };
            let mcp_servers = match body.get("mcpServers") {
                None | Some(Value::Null) => None,
                Some(v) => {
                    if let Some(message) = agent_config_field_cap_error("mcpServers", v) {
                        err(out, request_id, "invalid_request", &message);
                        return;
                    }
                    match serde_json::from_value(v.clone()) {
                        Ok(map) => Some(map),
                        Err(_) => {
                            err(
                                out,
                                request_id,
                                "invalid_request",
                                "agent.create 'mcpServers' must be an object of MCP server configs",
                            );
                            return;
                        }
                    }
                }
            };
            // Optional config fields are strict-typed: a
            // wrong-typed `modeId`/`workspaceId`/`background`
            // must not silently create the agent in the default
            // mode/workspace/visibility.
            let Some(title) = opt_str_or_err(body, "title", out, request_id) else {
                return;
            };
            let Some(mode_id) = opt_str_or_err(body, "modeId", out, request_id) else {
                return;
            };
            let Some(model) = opt_str_or_err(body, "model", out, request_id) else {
                return;
            };
            let Some(thinking_option_id) =
                opt_str_or_err(body, "thinkingOptionId", out, request_id)
            else {
                return;
            };
            let Some(system_prompt) = opt_str_or_err(body, "systemPrompt", out, request_id) else {
                return;
            };
            let Some(workspace_id) = opt_str_or_err(body, "workspaceId", out, request_id) else {
                return;
            };
            let Some(prompt) = opt_str_or_err(body, "prompt", out, request_id) else {
                return;
            };
            // A blank initial prompt rejects before creation:
            // validating only in the spawned run_agent left a
            // created agent behind for a prompt that can never
            // run (and journaled an idempotency key for it).
            if let Some(prompt) = &prompt {
                if let Err(e) = agents_core::validate_prompt(prompt) {
                    err(out, request_id, e.wire_code(), &e.to_string());
                    return;
                }
            }
            let Some(auto_archive) = opt_bool_option_or_err(body, "autoArchive", out, request_id)
            else {
                return;
            };
            let Some(background) = opt_bool_option_or_err(body, "background", out, request_id)
            else {
                return;
            };
            // notifyOnFinish is part of the creation payload
            // (docs/hub.md): strict-typed and applied, never
            // silently dropped. internal/parentAgentId stay
            // unexposed on this surface.
            let Some(notify_on_finish) =
                opt_bool_option_or_err(body, "notifyOnFinish", out, request_id)
            else {
                return;
            };
            let config = AgentSessionConfig {
                provider,
                cwd,
                title,
                auto_archive,
                mode_id,
                model,
                thinking_option_id,
                system_prompt,
                workspace_id,
                background,
                notify_on_finish,
                provider_options,
                mcp_servers,
                ..Default::default()
            };
            // Optional `idempotencyKey` (1..=256 bytes, daemon-wide;
            // docs/hub.md): the assigned agent id is journaled
            // before creation and a retry returns the durable
            // agent. With a key the initial prompt is omitted by
            // contract (deliver it via agent.prompt + messageId),
            // so key + prompt is rejected instead of guessing.
            let idempotency_key = match body.get("idempotencyKey") {
                None | Some(Value::Null) => None,
                Some(Value::String(key)) if !key.is_empty() && key.len() <= 256 => {
                    Some(key.clone())
                }
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "agent.create 'idempotencyKey' must be a string of 1..=256 bytes",
                    );
                    return;
                }
            };
            if idempotency_key.is_some() && prompt.is_some() {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.create with 'idempotencyKey' must omit 'prompt'; deliver it via agent.prompt with a stable messageId",
                );
                return;
            }
            // The initial turn outlives this request: it runs
            // detached after the create response, so this
            // request's own long-RPC permits and inbound charge
            // (released when the handler returns) never bounded
            // it — create+prompt churn spawned unbounded turns
            // past both caps, and eviction could not abort a
            // turn that was never registered. Admit the turn as
            // its own long RPC before creating anything: a
            // second permit pair plus an inbound charge for
            // the retained prompt, both moved into the spawned
            // run below. No slot (or no budget) refuses with
            // `resource_limit` and no agent is created, instead
            // of creating one whose prompt silently never runs
            // or runs unbounded.
            let detached_admission = match &prompt {
                None => None,
                Some(prompt) => {
                    let permits =
                        match try_admit_long_rpc(session, &ctx.global_long_rpc_slots).await {
                            Ok(permits) => permits,
                            Err(message) => {
                                err(out, request_id, "resource_limit", message);
                                return;
                            }
                        };
                    let Some(inbound_guard) = ctx
                        .global_inbound
                        .try_acquire(prompt.len().saturating_add(64))
                    else {
                        err(
                            out,
                            request_id,
                            "resource_limit",
                            "daemon inbound budget exceeded; retry",
                        );
                        return;
                    };
                    let physical_inbound = session.lock().await.physical_inbound_budget();
                    let Some(physical_inbound_guard) =
                        physical_inbound.try_acquire(prompt.len().saturating_add(64))
                    else {
                        err(
                            out,
                            request_id,
                            "resource_limit",
                            "connection inbound budget exceeded; retry",
                        );
                        return;
                    };
                    Some((permits, inbound_guard, physical_inbound_guard))
                }
            };
            // Create + initial-turn registration as one
            // detached gated unit: the guard claims at the
            // record insert inside its flock (at the receipt
            // journal first, with an idempotency key), not
            // before creation starts, so eviction/attenuation
            // or a handler abort during validation or the
            // flock wait creates nothing instead of committing
            // the record after eviction. Aborting the handler
            // after the agent committed but before
            // `spawn_long_rpc` registered the prompt used to
            // lose the prompt (a retry then duplicated the
            // agent); abort after the claim still registers
            // the turn in the detached unit, whose own
            // admission-generation check in `spawn_long_rpc`
            // refuses it if the session was evicted meanwhile.
            let detached_ctx = ctx.clone();
            let detached_session = session.clone();
            let created = run_detached_gated(epoch, move |guard| async move {
                let record = match &idempotency_key {
                    Some(key) => detached_ctx
                        .core
                        .create_agent_idempotent_gated(config, key, Some(guard))
                        .await
                        .map(|(record, _duplicate)| record)?,
                    None => {
                        detached_ctx
                            .core
                            .agents()
                            .create_gated(config, Some(guard))
                            .await?
                    }
                };
                let agent_id = record.id.clone();
                if let (Some(prompt), Some((permits, inbound_guard, physical_inbound_guard))) =
                    (prompt, detached_admission)
                {
                    let core = detached_ctx.core.clone();
                    let run_id = agent_id.clone();
                    // Registered like every long RPC:
                    // eviction/attenuation aborts the
                    // initial turn mid-flight (the core's
                    // turn-abort guard settles the agent),
                    // and the permits/inbound charge release
                    // when the turn finishes or is aborted.
                    spawn_long_rpc(&detached_session, async move {
                        let _permits = permits;
                        let _inbound_guard = inbound_guard;
                        let _physical_inbound_guard = physical_inbound_guard;
                        let _ = core.run_agent(&run_id, &prompt).await;
                    })
                    .await;
                }
                let snapshot = detached_ctx.core.snapshot_async(&agent_id).await;
                Ok(match snapshot {
                    Some(s) => json!({ "agent": agent_json(&s) }),
                    None => json!({ "agentId": agent_id }),
                })
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "agent.create task failed".to_string(),
                ))
            });
            match created {
                Ok(payload) => {
                    send(out, rpc_response("agent.create", request_id, payload));
                }
                Err(e @ agents_core::AgentsError::MessageIdConflict { .. }) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e @ agents_core::AgentsError::RequestOutcomeUnknown { .. }) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e @ agents_core::AgentsError::InvalidConfig(_)) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_create_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.run.request" => {
            // Epoch captured atomically with the grant check:
            // the `notifyOnFinish` persist below claims it
            // inside the per-record flock.
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(agent_id) = req_str_capped(body, "agentId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.run requires 'agentId'",
                );
                return;
            };
            let Some(prompt) = req_str(body, "prompt") else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.run requires 'prompt'",
                );
                return;
            };
            // Optional strict-boolean `notifyOnFinish`, same
            // as `agent.prompt`: persisted before the turn so
            // this run settles under the new setting (CLI
            // `run --agent-id --no-notify-on-finish` routed).
            let Some(notify_on_finish) =
                opt_bool_option_or_err(body, "notifyOnFinish", out, request_id)
            else {
                return;
            };
            if let Some(notify) = notify_on_finish {
                match ctx.core.snapshot_async(&agent_id).await {
                    None => {
                        err(
                            out,
                            request_id,
                            "agent_not_found",
                            &format!("no agent '{}'", echo_id_capped(&agent_id)),
                        );
                        return;
                    }
                    Some(snap) if snap.record.is_archived() => {
                        err(
                            out,
                            request_id,
                            "agent_archived",
                            &format!("agent {} is archived", echo_id_capped(&agent_id)),
                        );
                        return;
                    }
                    Some(_) => {}
                }
                if let Err(e) = persist_notify_on_finish_gated(ctx, epoch, &agent_id, notify).await
                {
                    err(
                        out,
                        request_id,
                        core_error_code(&e, "agent_run_failed"),
                        &e.to_string(),
                    );
                    return;
                }
            }
            // The response is sent when the turn settles; stream events
            // reach subscribers through the core event bus meanwhile.
            // A long RPC: dispatch spawns it (capped per connection),
            // keeping this connection responsive to pings and other
            // RPCs during a long turn.
            match ctx.core.run_agent(&agent_id, &prompt).await {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "agent.run",
                        request_id,
                        json!({
                            "agentId": agent_id,
                            "finalText": result.final_text,
                            "canceled": result.canceled,
                            "error": result.error,
                            "code": result.code,
                            "usage": result.usage,
                            "timelineCount": result.timeline_count,
                        }),
                    ),
                ),
                Err(e @ agents_core::AgentsError::AgentArchived(_)) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e @ agents_core::AgentsError::AgentNotFound(_)) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                // A provider/session-open failure (bad model,
                // missing provider binary, resume auth) settles
                // the turn in `error` in the core; answer with
                // the same settled payload a turn-stage failure
                // carries (`error` + `code: "turn_failed"`), not
                // an RPC error the routed CLI flattened to
                // `code: "error"` (dogfood loop 33).
                Err(
                    e @ (agents_core::AgentsError::Provider { .. }
                    | agents_core::AgentsError::ProviderUnavailable(_)
                    | agents_core::AgentsError::StaleSessionHandle { .. }),
                ) => send(
                    out,
                    rpc_response(
                        "agent.run",
                        request_id,
                        json!({
                            "agentId": agent_id,
                            "finalText": "",
                            "canceled": false,
                            "error": e.to_string(),
                            "code": "turn_failed",
                            "usage": null,
                            "timelineCount": ctx.core.timeline_count(&agent_id).await,
                        }),
                    ),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_run_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.prompt.request" => {
            // Acceptance-acknowledged prompt (issue #3): unlike
            // agent.run, which replies when the turn settles, this
            // validates the agent, admits the prompt, and
            // acknowledges acceptance once admission is durable —
            // the shape a routed caller on another host needs so
            // the physical link does not block to its timeout with
            // an unknown outcome. Admission is awaited (queue
            // admission + receipt claim; a steer attempt when the
            // behaviour asks for one), dispatch is not: the turn
            // runs in a spawned task and a post-acceptance failure
            // is logged, not answered. A definitely-unsent prompt
            // (unknown agent, missing/empty fields, invalid
            // `messageId`/`activeTurnBehavior`) is an error before
            // acceptance and leaves no receipt, so its `messageId`
            // stays retryable.
            //
            // Optional `messageId` (1..=256 bytes) makes the prompt
            // idempotent (docs/agent-lifecycle.md): the core claims
            // a durable receipt before dispatch, a retry with the
            // same id/request answers `status: "duplicate"` without
            // submitting again, the same id with a different
            // request is `message_id_conflict`, and an id left
            // dispatching by a previous process is
            // `agent_request_outcome_unknown`. `activeTurnBehavior`
            // is `queue`|`steer`|`interrupt`; absent, the sender
            // kind decides. Optional `notifyOnFinish` (strict
            // boolean, same `workspace.write|hub.execute` gate as
            // the prompt itself and as `agent.create`) persists
            // the finish-notification opt-out on the agent before
            // admission — local MCP `send_agent_message` parity,
            // and the field routed MCP forwards — so `false`
            // stays silent for later prompts that omit it and
            // `true` re-enables. The response carries `messageId`
            // (the client's, or the generated queue id),
            // `status` (`queued`|`dispatched`|`duplicate`), the
            // effective `behavior`, and the admission `guidance`
            // text (docs/agent-lifecycle.md; host-link forwarding
            // relays the payload verbatim). Creation idempotency keys
            // are covered too (`agent.create.request`
            // `idempotencyKey`), so `agentRequestReceipts` is
            // advertised in server_info.
            // Epoch captured atomically with the grant check:
            // the `notifyOnFinish` persist below claims it
            // inside the per-record flock.
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(agent_id) =
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES).filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.prompt requires 'agentId'",
                );
                return;
            };
            let Some(prompt) = prompt_alias_or_err(body, "agent.prompt", out, request_id) else {
                return;
            };
            let message_id = match body.get("messageId") {
                None | Some(Value::Null) => None,
                Some(Value::String(value)) if !value.is_empty() && value.len() <= 256 => {
                    Some(value.clone())
                }
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "agent.prompt 'messageId' must be a string of 1..=256 bytes",
                    );
                    return;
                }
            };
            let behavior = match body.get("activeTurnBehavior") {
                None | Some(Value::Null) => None,
                Some(Value::String(value)) => match value.as_str() {
                    "queue" => Some(agents_core::tasks::ActiveTurnBehavior::Queue),
                    "steer" => Some(agents_core::tasks::ActiveTurnBehavior::Steer),
                    "interrupt" => Some(agents_core::tasks::ActiveTurnBehavior::Interrupt),
                    _ => {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            "agent.prompt 'activeTurnBehavior' must be 'queue', 'steer' or 'interrupt'",
                        );
                        return;
                    }
                },
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "agent.prompt 'activeTurnBehavior' must be 'queue', 'steer' or 'interrupt'",
                    );
                    return;
                }
            };
            // Strict-typed like agent.create: a wrong-typed
            // notifyOnFinish is invalid_request before any
            // mutation or admission (no receipt claimed), never
            // silently dropped while the prompt runs.
            let Some(notify_on_finish) =
                opt_bool_option_or_err(body, "notifyOnFinish", out, request_id)
            else {
                return;
            };
            if ctx.core.snapshot_async(&agent_id).await.is_none() {
                err(
                    out,
                    request_id,
                    "agent_not_found",
                    &format!("no agent '{}'", echo_id_capped(&agent_id)),
                );
                return;
            }
            // Strict: an unknown/wrong-typed senderKind must
            // not become Human, whose default behavior
            // (interrupt) is more disruptive than agent/system.
            let sender = match body.get("senderKind") {
                None | Some(Value::Null) => agents_core::tasks::MessageSenderKind::Human,
                Some(Value::String(kind)) => match kind.as_str() {
                    "human" => agents_core::tasks::MessageSenderKind::Human,
                    "agent" => agents_core::tasks::MessageSenderKind::Agent,
                    "system" => agents_core::tasks::MessageSenderKind::System,
                    _ => {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            "agent.prompt 'senderKind' must be 'human', 'agent' or 'system'",
                        );
                        return;
                    }
                },
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "agent.prompt 'senderKind' must be 'human', 'agent' or 'system'",
                    );
                    return;
                }
            };
            // COMPAT(agentActiveTurnBehaviors): added in v0.1 (Rust
            // daemon), remove after clients that send explicit
            // `steer` for every default agent send are gone. Older
            // CLIs/connected hosts mean queue by that steer; only a
            // client advertising the capability gets a real steer
            // from an agent sender (docs/agent-lifecycle.md).
            // Non-agent senders are honored as sent.
            let behavior = if sender == agents_core::tasks::MessageSenderKind::Agent
                && behavior == Some(agents_core::tasks::ActiveTurnBehavior::Steer)
                && !session
                    .lock()
                    .await
                    .has_capability("agent_active_turn_behaviors")
            {
                Some(agents_core::tasks::ActiveTurnBehavior::Queue)
            } else {
                behavior
            };
            // Persist the opt-out before admission, matching
            // local MCP send: the turn this prompt starts (and
            // every later one, until re-enabled) settles under
            // the new setting, never the previous one.
            if let Some(notify) = notify_on_finish {
                if let Err(e) = persist_notify_on_finish_gated(ctx, epoch, &agent_id, notify).await
                {
                    match e {
                        agents_core::AgentsError::AgentNotFound(ref id) => err(
                            out,
                            request_id,
                            e.wire_code(),
                            &format!("no agent '{}'", echo_id_capped(id)),
                        ),
                        e => err(
                            out,
                            request_id,
                            core_error_code(&e, "agent_prompt_failed"),
                            &e.to_string(),
                        ),
                    }
                    return;
                }
            }
            match ctx
                .core
                .admit_message(&agent_id, &prompt, sender, behavior, message_id.as_deref())
                .await
            {
                Ok(admission) => {
                    let receipt = admission.receipt.clone();
                    // Observe the dispatch outcome for the log;
                    // the acknowledgement below does not wait it.
                    let run_id = agent_id.clone();
                    tokio::spawn(async move {
                        if let Err(e) = admission.wait().await {
                            eprintln!("agent.prompt for {run_id} failed after acceptance: {e}");
                        }
                    });
                    send(
                        out,
                        rpc_response(
                            "agent.prompt",
                            request_id,
                            json!({
                                "agentId": agent_id,
                                "accepted": true,
                                "messageId": receipt.message_id,
                                "status": receipt.status.as_str(),
                                "behavior": receipt.behavior.as_str(),
                                "guidance": receipt.guidance,
                            }),
                        ),
                    );
                }
                Err(ref e @ agents_core::AgentsError::AgentNotFound(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no agent '{}'", echo_id_capped(id)),
                ),
                Err(e @ agents_core::AgentsError::AgentArchived(_)) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e @ agents_core::AgentsError::MessageIdConflict { .. }) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e @ agents_core::AgentsError::RequestOutcomeUnknown { .. }) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_prompt_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.provider.switch.request" => {
            // Provider switch (docs/agent-lifecycle.md): stage the
            // switch prompt as the queue divider through the core
            // admission API and answer with its receipt
            // (`accepted`/`queued`/`messageId`/`provider`). The
            // prompt is required and non-empty — there is no default
            // continuation prompt. `activeTurnBehavior` absent or
            // `"direct"` inserts behind current-provider items,
            // `"queue"` appends behind everything, `"interrupt"`
            // admits direct then promotes (preflight, interrupt,
            // dispatch in queue order); `"steer"` is invalid — a
            // switch cannot enter a running turn. A client
            // `messageId` is ignored: the core generates the queued
            // message id and the response carries that id. On an
            // idle agent admission dispatches synchronously, so the
            // response can wait for the switch turn to settle and
            // reports `queued: false`; mid-turn it acknowledges at
            // once with `queued: true`. A pre-swap failure (unknown
            // or unavailable target) is an `rpc_error` and the
            // switch message stays in the held queue.
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let Some(agent_id) =
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES).filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.provider.switch requires 'agentId'",
                );
                return;
            };
            let Some(provider) =
                req_str_capped(body, "provider", agents_core::MAX_PROVIDER_ID_BYTES)
                    .filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.provider.switch requires 'provider'",
                );
                return;
            };
            let Some(prompt) = prompt_alias_or_err(body, "agent.provider.switch", out, request_id)
            else {
                return;
            };
            let behavior = match body.get("activeTurnBehavior") {
                // Null is absent, like agent.prompt/promote/MCP.
                None | Some(Value::Null) => {
                    Some((agents_core::ProviderSwitchBehavior::Direct, false))
                }
                Some(Value::String(v)) => match v.as_str() {
                    "direct" => Some((agents_core::ProviderSwitchBehavior::Direct, false)),
                    "queue" => Some((agents_core::ProviderSwitchBehavior::Queue, false)),
                    "interrupt" => Some((agents_core::ProviderSwitchBehavior::Direct, true)),
                    _ => None,
                },
                Some(_) => None,
            };
            let Some((behavior, promote)) = behavior else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.provider.switch 'activeTurnBehavior' must be 'queue', 'direct' or 'interrupt' ('steer' cannot switch provider)",
                );
                return;
            };
            if ctx.core.snapshot_async(&agent_id).await.is_none() {
                err(
                    out,
                    request_id,
                    "agent_not_found",
                    &format!("no agent '{}'", echo_id_capped(&agent_id)),
                );
                return;
            }
            let Some(model) = opt_str_or_err(body, "model", out, request_id) else {
                return;
            };
            let Some(mode_id) = opt_str_or_err(body, "modeId", out, request_id) else {
                return;
            };
            let Some(thinking_option_id) =
                opt_str_or_err(body, "thinkingOptionId", out, request_id)
            else {
                return;
            };
            // Blank settings pass through to the core, which
            // rejects them as `invalid_request`; filtering them
            // to absent here silently dropped a supplied value
            // and switched with defaults instead.
            let settings = agents_core::ProviderSwitchSettings {
                model,
                mode_id,
                thinking_option_id,
            };
            // Long RPC (spawned by dispatch, capped per
            // connection): a synchronous idle dispatch must not
            // block this connection's other RPCs.
            let receipt = match ctx
                .core
                .queue_provider_switch(&agent_id, &provider, settings, &prompt, behavior)
                .await
            {
                Ok(receipt) if promote && receipt.queued => {
                    ctx.core
                        .promote_provider_switch(&agent_id, &receipt.message_id)
                        .await
                }
                other => other,
            };
            match receipt {
                Ok(receipt) => send(
                    out,
                    rpc_response(
                        "agent.provider.switch",
                        request_id,
                        json!({
                            "agentId": agent_id,
                            "accepted": true,
                            "queued": receipt.queued,
                            "messageId": receipt.message_id,
                            "provider": provider,
                            "finalText": receipt.result.as_ref().map(|r| r.final_text.clone()),
                            // Settled outcome, like agent.run:
                            // a dispatched switch whose turn
                            // settled in error/canceled must not
                            // read as success to CLI scripts.
                            "error": receipt.result.as_ref().and_then(|r| r.error.clone()),
                            "code": receipt.result.as_ref().and_then(|r| r.code.clone()),
                            "canceled": receipt.result.as_ref().map(|r| r.canceled).unwrap_or(false),
                        }),
                    ),
                ),
                Err(ref e @ agents_core::AgentsError::AgentNotFound(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no agent '{}'", echo_id_capped(id)),
                ),
                Err(e @ agents_core::AgentsError::AgentArchived(_)) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(ref e @ agents_core::AgentsError::ProviderUnavailable(ref message)) => {
                    err(out, request_id, e.wire_code(), message)
                }
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_provider_switch_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.queue.list.request" => {
            // Queue track read (docs/agent-lifecycle.md): held
            // state plus every row in dispatch order, dispatching
            // rows included. Gate on
            // `server_info.features.agentQueueTrack`. Cursor sync
            // (`features.agentQueueCursorSync`): snapshots carry
            // an opaque `cursor`; a current `sinceCursor` answers
            // `unchanged: true` with no rows.
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let Some(agent_id) =
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES).filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.queue.list requires 'agentId'",
                );
                return;
            };
            let Some(since_cursor) = opt_str_or_err(body, "sinceCursor", out, request_id) else {
                return;
            };
            // Descriptor first: a current `sinceCursor` and an
            // oversize (grandfathered) queue both answer from
            // cursor/held/cached bytes alone, without cloning
            // the whole queue to compare or to withhold. Only
            // a snapshot that will actually be sent is built,
            // and it is bounded again from its own cached
            // bytes in case the queue grew meanwhile.
            match ctx.core.queue_snapshot_descriptor(&agent_id).await {
                Ok(descriptor) if since_cursor.as_deref() == Some(descriptor.cursor.as_str()) => {
                    send(
                        out,
                        rpc_response(
                            "agent.queue.list",
                            request_id,
                            queue_unchanged_json(&descriptor),
                        ),
                    )
                }
                Ok(descriptor) if queue_snapshot_oversize(&descriptor) => send(
                    out,
                    rpc_response(
                        "agent.queue.list",
                        request_id,
                        queue_invalidated_json(&descriptor),
                    ),
                ),
                Ok(_) => match ctx.core.queue_snapshot(&agent_id).await {
                    Ok(snapshot) => send(
                        out,
                        rpc_response(
                            "agent.queue.list",
                            request_id,
                            queue_snapshot_json_bounded(&snapshot),
                        ),
                    ),
                    Err(e) => queue_rpc_error(out, request_id, "agent_queue_list_failed", &e),
                },
                Err(e) => queue_rpc_error(out, request_id, "agent_queue_list_failed", &e),
            }
        }
        "agent.queue.withdraw.request" => {
            // Queue-track Cancel/Edit: remove one queued row and
            // answer with it (an editor restores its text/switch).
            // A dispatching row refuses
            // (`queue_message_dispatching`); the prompt receipt
            // stays spent, so the messageId cannot resubmit.
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let Some(agent_id) =
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES).filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.queue.withdraw requires 'agentId'",
                );
                return;
            };
            let Some(message_id) = req_str_capped(body, "messageId", MAX_RPC_ID_BYTES)
                .filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.queue.withdraw requires 'messageId'",
                );
                return;
            };
            match ctx.core.withdraw_queued(&agent_id, &message_id).await {
                Ok(message) => send(
                    out,
                    rpc_response(
                        "agent.queue.withdraw",
                        request_id,
                        json!({
                            "agentId": agent_id,
                            "messageId": message_id,
                            "withdrawn": true,
                            "message": queued_message_json(&message),
                        }),
                    ),
                ),
                Err(e) => queue_rpc_error(out, request_id, "agent_queue_withdraw_failed", &e),
            }
        }
        "agent.queue.promote.request" => {
            // Queue-track Send now: `activeTurnBehavior` is
            // `steer` (default) or `interrupt`; a provider-switch
            // row delegates to the switch promote (preflight,
            // interrupt, dispatch in queue order). Interrupt and
            // idle-steer dispatch synchronously in the core, so
            // this runs spawned like agent.run and the response
            // can wait for the dispatched turn to settle; a steer
            // the provider cannot take answers `queued: true`.
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let Some(agent_id) =
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES).filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.queue.promote requires 'agentId'",
                );
                return;
            };
            let Some(message_id) = req_str_capped(body, "messageId", MAX_RPC_ID_BYTES)
                .filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.queue.promote requires 'messageId'",
                );
                return;
            };
            let behavior = match body.get("activeTurnBehavior") {
                None | Some(Value::Null) => Some(agents_core::ActiveTurnBehavior::Steer),
                Some(Value::String(value)) => match value.as_str() {
                    "steer" => Some(agents_core::ActiveTurnBehavior::Steer),
                    "interrupt" => Some(agents_core::ActiveTurnBehavior::Interrupt),
                    _ => None,
                },
                Some(_) => None,
            };
            let Some(behavior) = behavior else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.queue.promote 'activeTurnBehavior' must be 'steer' or 'interrupt'",
                );
                return;
            };
            match ctx
                .core
                .promote_queued(&agent_id, &message_id, behavior)
                .await
            {
                Ok(receipt) => send(
                    out,
                    rpc_response(
                        "agent.queue.promote",
                        request_id,
                        json!({
                            "agentId": agent_id,
                            "accepted": true,
                            "messageId": receipt.message_id,
                            "behavior": receipt.behavior.as_str(),
                            "queued": receipt.queued,
                            "status": receipt.status.as_str(),
                            "finalText": receipt.result.as_ref().map(|r| r.final_text.clone()),
                            "error": receipt.result.as_ref().and_then(|r| r.error.clone()),
                            "code": receipt.result.as_ref().and_then(|r| r.code.clone()),
                            "canceled": receipt.result.as_ref().map(|r| r.canceled).unwrap_or(false),
                        }),
                    ),
                ),
                Err(e) => queue_rpc_error(out, request_id, "agent_queue_promote_failed", &e),
            }
        }
        "agent.timeline.rewind.request" => {
            // Conversation rewind (docs/timeline-sync.md): cut the
            // provider conversation and the owned timeline before
            // the named user message. Gate on
            // `features.timelineRewind`; the response carries the
            // retired row count, and subscribers learn of the
            // retirement through `agent.timeline.retired`.
            // Providers without a wired rewind answer
            // `rewind_unsupported` and retire nothing; an unknown
            // or non-user messageId is `message_not_found`.
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(agent_id) =
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES).filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.timeline.rewind requires 'agentId'",
                );
                return;
            };
            let Some(message_id) = req_str_capped(body, "messageId", MAX_RPC_ID_BYTES)
                .filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.timeline.rewind requires 'messageId'",
                );
                return;
            };
            if ctx.core.snapshot_async(&agent_id).await.is_none() {
                err(
                    out,
                    request_id,
                    "agent_not_found",
                    &format!("no agent '{}'", echo_id_capped(&agent_id)),
                );
                return;
            }
            // Long RPC (spawned by dispatch, capped per
            // connection): interrupting a running turn must not
            // block this connection's other RPCs. Detached
            // gated unit: the guard claims at the intent
            // journal and rechecks before the provider cut,
            // handle adopt, and retire, so eviction/abort
            // while queued or cutting retires nothing (the
            // journal/handle roll back, the queue hold
            // reopens); after the claim the unit settles
            // whole instead of stranding a half-cut agent.
            let detached_core = ctx.core.clone();
            let detached_id = agent_id.clone();
            let detached_message = message_id.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .rewind_agent_gated(&detached_id, &detached_message, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "agent.timeline.rewind task failed".to_string(),
                ))
            });
            match outcome {
                Ok(retired) => send(
                    out,
                    rpc_response(
                        "agent.timeline.rewind",
                        request_id,
                        json!({ "agentId": agent_id, "retired": retired }),
                    ),
                ),
                Err(ref e @ agents_core::AgentsError::AgentNotFound(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no agent '{}'", echo_id_capped(id)),
                ),
                Err(e @ agents_core::AgentsError::RewindUnsupported { .. }) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e @ agents_core::AgentsError::RewindMessageNotFound { .. }) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e @ agents_core::AgentsError::RewindAmbiguous { .. }) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e @ agents_core::AgentsError::RewindNotApplied) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(ref e @ agents_core::AgentsError::ProviderUnavailable(ref message)) => {
                    err(out, request_id, e.wire_code(), message)
                }
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_timeline_rewind_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.fork.request" => {
            // Fork at current context, native provider fork only
            // (docs/timeline-sync.md). Gate on `features.agentFork`.
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(agent_id) =
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES).filter(|v| !v.trim().is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.fork requires 'agentId'",
                );
                return;
            };
            if ctx.core.snapshot_async(&agent_id).await.is_none() {
                err(
                    out,
                    request_id,
                    "agent_not_found",
                    &format!("no agent '{}'", echo_id_capped(&agent_id)),
                );
                return;
            }
            let Some(title) = opt_str_or_err(body, "title", out, request_id) else {
                return;
            };
            // Detached gated unit: the guard claims at the
            // fork journal and rechecks before the provider
            // fork, each timeline-copy chunk, and inside the
            // flock at publish, so eviction/abort while
            // queued, forking, or copying publishes no fork
            // (copied timeline + journal roll back); after
            // the claim the unit settles whole instead of
            // orphaning a journaled half-copy.
            let detached_core = ctx.core.clone();
            let detached_id = agent_id.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .fork_agent_gated(&detached_id, title, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "agent.fork task failed".to_string(),
                ))
            });
            match outcome {
                Ok(forked) => send(
                    out,
                    rpc_response(
                        "agent.fork",
                        request_id,
                        json!({
                            "agentId": forked.id,
                            "sourceAgentId": agent_id,
                            // Same wire projection as every other
                            // agent surface: the raw record leaked
                            // config.systemPrompt/mcpServers and
                            // persistence.nativeHandle to
                            // workspace.write callers and broke
                            // routed-vs-local shape parity.
                            "agent": agents_core::agent_record_wire_json(&forked),
                        }),
                    ),
                ),
                Err(e @ agents_core::AgentsError::ForkUnsupported { .. }) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(ref e @ agents_core::AgentsError::AgentNotFound(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no agent '{}'", echo_id_capped(id)),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_fork_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.logs.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let Some(agent_id) =
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES).filter(|v| !v.is_empty())
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.logs requires 'agentId'",
                );
                return;
            };
            // Fetch options (docs/timeline-sync.md): `direction`
            // tail/after/before + `cursor` {epoch, seq,
            // retirementCount?} + `wholeTurns`. Legacy callers send
            // only `afterSeq` (0 = tail page).
            let direction = match body.get("direction") {
                None | Some(Value::Null) => None,
                Some(Value::String(d)) if ["tail", "after", "before"].contains(&d.as_str()) => {
                    Some(d.clone())
                }
                _ => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "agent.logs 'direction' must be tail, after, or before",
                    );
                    return;
                }
            };
            let cursor = match body.get("cursor") {
                None | Some(Value::Null) => None,
                Some(Value::Object(obj)) => {
                    let seq_ok = obj
                        .get("seq")
                        .and_then(Value::as_i64)
                        .is_some_and(|s| s >= 0);
                    let epoch_ok = match obj.get("epoch") {
                        None | Some(Value::Null) => true,
                        Some(Value::String(e)) => !e.is_empty() && e.len() <= 256,
                        _ => false,
                    };
                    let retirement_ok = match obj.get("retirementCount") {
                        None | Some(Value::Null) => true,
                        Some(v) => v.as_i64().is_some_and(|n| n >= 0),
                    };
                    if !seq_ok || !epoch_ok || !retirement_ok {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            "agent.logs 'cursor' requires integer seq >= 0, optional epoch/retirementCount",
                        );
                        return;
                    }
                    Some(project_agent_logs_cursor(obj))
                }
                _ => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "agent.logs 'cursor' must be an object",
                    );
                    return;
                }
            };
            let whole_turns = match body.get("wholeTurns") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                _ => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "agent.logs 'wholeTurns' must be a boolean",
                    );
                    return;
                }
            };
            // Projected child fetch (docs/timeline-sync.md,
            // loop 59 unit 7): `subagentId` selects the child
            // scope's page and requires the
            // `projected_subagent_timeline` hello capability;
            // sessions without it get the upgrade refusal and
            // no child rows. Absent = root fetch, unchanged.
            let subagent_id = match body.get("subagentId") {
                None | Some(Value::Null) => None,
                Some(Value::String(id)) if !id.is_empty() && id.len() <= 256 => Some(id.clone()),
                _ => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "agent.logs 'subagentId' must be a non-empty string of at most 256 bytes",
                    );
                    return;
                }
            };
            if subagent_id.is_some()
                && !session
                    .lock()
                    .await
                    .has_capability("projected_subagent_timeline")
            {
                err(
                    out,
                    request_id,
                    "capability_required",
                    "agent.logs 'subagentId' requires the projected_subagent_timeline capability; update the client to view subagent history",
                );
                return;
            }
            let Some(limit) =
                opt_u64_or_err(body, "limit", DEFAULT_FETCH_PAGE as u64, out, request_id)
            else {
                return;
            };
            // Same bound as `agents logs --limit`: reject
            // outside 1..=1000, never clamp silently (a caller
            // asking for 5000 must not read a 1000-row page as
            // the whole answer).
            if limit == 0 || limit > MAX_FETCH_PAGE as u64 {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    &format!("agent.logs 'limit' must be between 1 and {MAX_FETCH_PAGE}"),
                );
                return;
            }
            let limit = limit as usize;
            if ctx.core.snapshot_async(&agent_id).await.is_none() {
                err(
                    out,
                    request_id,
                    "agent_not_found",
                    &format!("no agent '{}'", echo_id_capped(&agent_id)),
                );
                return;
            }
            let Some(after_seq) = opt_u64_or_err(body, "afterSeq", 0, out, request_id) else {
                return;
            };
            let (direction, cursor) = match (direction, cursor) {
                (Some(d), c) => (d, c),
                (None, Some(c)) => ("after".to_string(), Some(c)),
                (None, None) if after_seq > 0 => {
                    ("after".to_string(), Some(json!({ "seq": after_seq })))
                }
                (None, None) => ("tail".to_string(), None),
            };
            let mut options = json!({
                "direction": direction,
                "limit": limit,
                "wholeTurns": whole_turns,
            });
            if let Some(cursor) = cursor {
                options["cursor"] = cursor;
            }
            let mut page = ctx
                .core
                .fetch_timeline_wire_scoped(&agent_id, subagent_id.as_deref(), options)
                .await;
            // Additive payload: legacy `items`/`retirements` stay;
            // the fetch-page fields ride alongside when the store
            // produced them (epoch/retirementCount absent on the
            // JSONL fallback).
            let mut payload = json!({ "agentId": agent_id });
            if let Some(subagent_id) = &subagent_id {
                payload["subagentId"] = json!(subagent_id);
            }
            let obj = payload.as_object_mut().expect("payload object");
            // Move page fields instead of cloning them: a
            // full page (items+rows duplicating each other)
            // was copied whole before capped serialization.
            let mut page_obj = page.as_object_mut();
            for key in [
                "items",
                "rows",
                "retirements",
                "epoch",
                "direction",
                "reset",
                "staleCursor",
                "gap",
                "window",
                "hasOlder",
                "hasNewer",
                "startSeq",
                "endSeq",
                "retirementCount",
            ] {
                if let Some(value) = page_obj.as_mut().and_then(|o| o.remove(key)) {
                    obj.insert(key.to_string(), value);
                }
            }
            obj.entry("items".to_string()).or_insert_with(|| json!([]));
            obj.entry("retirements".to_string())
                .or_insert_with(|| json!([]));
            let response = rpc_response("agent.logs", request_id, payload);
            // Non-wholeTurns page ceiling (see
            // MAX_AGENT_LOGS_PAGE_BYTES): refuse retryable
            // instead of overflow-closing the connection in
            // send's capped writer. Checked before the
            // retained charge so an over-ceiling page neither
            // consumes shared budget nor masks as a budget
            // refusal. wholeTurns is unchanged.
            if agent_logs_page_over_ceiling(&response, whole_turns, MAX_AGENT_LOGS_PAGE_BYTES) {
                err(
                    out,
                    request_id,
                    "resource_limit",
                    &format!(
                        "agent.logs page exceeds {MAX_AGENT_LOGS_PAGE_BYTES} byte ceiling; \
                         retry with a smaller limit"
                    ),
                );
                return;
            }
            // Charge the page's retained size against the
            // shared budget while it serializes, so parallel
            // agent.logs pages are bounded in aggregate.
            let Some(_guard) = charge_retained(&ctx.global_inbound, &response) else {
                err(
                    out,
                    request_id,
                    "resource_limit",
                    "daemon inbound budget exceeded; retry",
                );
                return;
            };
            send(out, response);
        }
        "agent.stop.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let Some(agent_id) = req_str_capped(body, "agentId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.stop requires 'agentId'",
                );
                return;
            };
            match ctx.core.interrupt_agent(&agent_id).await {
                Ok(interrupted) => send(
                    out,
                    rpc_response(
                        "agent.stop",
                        request_id,
                        json!({ "agentId": agent_id, "interrupted": interrupted }),
                    ),
                ),
                Err(e) => {
                    let code = core_error_code(&e, "agent_stop_failed");
                    err(out, request_id, code, &e.to_string())
                }
            }
        }
        "agent.metadata.update.request" => {
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(agent_id) = req_str_capped(body, "agentId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.metadata.update requires 'agentId'",
                );
                return;
            };
            let Some(metadata) = req_metadata(body) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.metadata.update requires 'metadata' as an object within 64 KiB",
                );
                return;
            };
            // Detached gated unit: the guard claims inside
            // the per-record flock, so eviction/abort while
            // queued replaces nothing; after the claim the
            // persist + publish complete together.
            let detached_core = ctx.core.clone();
            let detached_id = agent_id.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .set_agent_metadata_gated(&detached_id, metadata, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "agent.metadata.update task failed".to_string(),
                ))
            });
            match outcome {
                Ok(record) => {
                    let payload = match ctx.core.snapshot_async(&agent_id).await {
                        Some(s) => json!({ "agent": agent_json(&s) }),
                        None => json!({ "agentId": record.id, "metadata": record.metadata }),
                    };
                    send(
                        out,
                        rpc_response("agent.metadata.update", request_id, payload),
                    );
                }
                Err(ref e @ agents_core::AgentsError::AgentNotFound(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no agent '{}'", echo_id_capped(id)),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_metadata_update_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.detach.request"
        | "agent.attention.acknowledge.request"
        | "agent.mode.set.request"
        | "agent.model.set.request" => {
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let rpc = msg_type.trim_end_matches(".request").to_string();
            let Some(agent_id) = req_str_capped(body, "agentId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    &format!("{rpc} requires 'agentId'"),
                );
                return;
            };
            // Parse the mode/model argument before the
            // detached unit so a malformed request never
            // reaches the commit gate.
            enum AgentSetting {
                Detach,
                Acknowledge,
                Mode(String),
                Model(Option<String>),
            }
            let setting = match rpc.as_str() {
                "agent.detach" => AgentSetting::Detach,
                "agent.attention.acknowledge" => AgentSetting::Acknowledge,
                "agent.mode.set" => {
                    match req_str_capped(body, "modeId", agents_core::MAX_PROVIDER_ID_BYTES) {
                        Some(mode) => AgentSetting::Mode(mode),
                        None => {
                            err(
                                out,
                                request_id,
                                "invalid_request",
                                "agent.mode.set requires 'modeId'",
                            );
                            return;
                        }
                    }
                }
                _ => {
                    // modelId absent/null clears the model override;
                    // a non-string modelId is invalid, not a clear.
                    match body.get("modelId") {
                        None | Some(Value::Null) => AgentSetting::Model(None),
                        Some(Value::String(model)) if !model.trim().is_empty() => {
                            AgentSetting::Model(Some(model.clone()))
                        }
                        Some(_) => {
                            err(
                                out,
                                request_id,
                                "invalid_request",
                                "agent.model.set 'modelId' must be a non-empty string or null",
                            );
                            return;
                        }
                    }
                }
            };
            // Detached gated unit: detach/acknowledge claim
            // inside the per-record flock; mode/model claim
            // before the provider apply. Eviction/abort
            // before the claim changes nothing live or
            // persisted; after it, apply + persist (or the
            // record save + publish) complete together
            // instead of diverging.
            let detached_core = ctx.core.clone();
            let detached_id = agent_id.clone();
            let result = run_detached_gated(epoch, move |guard| async move {
                match setting {
                    AgentSetting::Detach => {
                        detached_core
                            .detach_agent_gated(&detached_id, Some(guard))
                            .await
                    }
                    AgentSetting::Acknowledge => {
                        detached_core
                            .acknowledge_attention_gated(&detached_id, Some(guard))
                            .await
                    }
                    AgentSetting::Mode(mode) => {
                        detached_core
                            .set_mode_gated(&detached_id, &mode, Some(guard))
                            .await
                    }
                    AgentSetting::Model(model) => {
                        detached_core
                            .set_model_gated(&detached_id, model.as_deref(), Some(guard))
                            .await
                    }
                }
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "agent setting task failed".to_string(),
                ))
            });
            match result {
                Ok(()) => {
                    let payload = match ctx.core.snapshot_async(&agent_id).await {
                        Some(s) => json!({ "agent": agent_json(&s) }),
                        None => json!({ "agentId": agent_id }),
                    };
                    send(out, rpc_response(&rpc, request_id, payload));
                }
                Err(ref e @ agents_core::AgentsError::AgentNotFound(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no agent '{}'", echo_id_capped(id)),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_lifecycle_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.archive.request" => {
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(agent_id) = req_str_capped(body, "agentId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.archive requires 'agentId'",
                );
                return;
            };
            // Detached gated unit: the guard claims after
            // the operation lock, before cascade/session
            // teardown, so eviction/abort while queued
            // tears nothing down; after the claim the whole
            // teardown completes instead of stranding a
            // half-archived agent.
            let detached_core = ctx.core.clone();
            let detached_id = agent_id.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .archive_agent_gated(&detached_id, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "agent.archive task failed".to_string(),
                ))
            });
            match outcome {
                Ok(record) => {
                    let snapshot = ctx.core.snapshot_async(&agent_id).await;
                    let payload = match snapshot {
                        Some(s) => json!({ "agent": agent_json(&s) }),
                        None => json!({ "agentId": record.id }),
                    };
                    send(out, rpc_response("agent.archive", request_id, payload));
                }
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_archive_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.delete.request" => {
            // workspace.write only — hub.execute does not delete.
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_WORKSPACE_WRITE]).await
            else {
                return;
            };
            let Some(agent_id) = req_str_capped(body, "agentId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "agent.delete requires 'agentId'",
                );
                return;
            };
            // Detached gated unit: the guard claims inside
            // the per-record flock before the record is
            // unlinked, so eviction/abort while queued on
            // the operation lock/flock deletes nothing; after
            // the claim the session/queue/timeline teardown
            // completes instead of stranding residue.
            let detached_core = ctx.core.clone();
            let detached_id = agent_id.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .delete_agent_gated(&detached_id, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "agent.delete task failed".to_string(),
                ))
            });
            match outcome {
                Ok(record) => send(
                    out,
                    rpc_response("agent.delete", request_id, json!({ "agentId": record.id })),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_delete_failed"),
                    &e.to_string(),
                ),
            }
        }
        "agent.subscribe.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            // Absent/null subscribes to all agents; a
            // wrong-typed agentId must not widen into that.
            let Some(agent_id) = opt_str_capped_or_err(body, "agentId", 256, out, request_id)
            else {
                return;
            };
            {
                let mut s = session.lock().await;
                if !s.subscriptions.contains(&agent_id) && s.subscriptions.len() >= 1024 {
                    drop(s);
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "too many subscriptions on this connection",
                    );
                    return;
                }
                s.subscriptions.insert(agent_id.clone());
            }
            send(
                out,
                rpc_response(
                    "agent.subscribe",
                    request_id,
                    json!({ "agentId": agent_id, "subscribed": true }),
                ),
            );
        }
        "agent.timeline.set_subscription.request" => {
            // Freshness check (docs/timeline-sync.md): same permission
            // as agent.subscribe. Validate everything first, attach
            // additively (never removes, never touches the `None`
            // all-agents subscription), then compare cursors — a row
            // committed between attach and compare arrives live or
            // makes the answer `behind`, never silently `current`.
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let subscriptions = match parse_freshness_subscriptions(body) {
                Ok(subscriptions) => subscriptions,
                Err(message) => {
                    err(out, request_id, "invalid_request", message);
                    return;
                }
            };
            {
                let mut s = session.lock().await;
                let new_count = subscriptions
                    .iter()
                    .map(|sub| Some(sub.agent_id.clone()))
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .filter(|id| !s.subscriptions.contains(id))
                    .count();
                if s.subscriptions.len() + new_count > 1024 {
                    drop(s);
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "too many subscriptions on this connection",
                    );
                    return;
                }
                for sub in &subscriptions {
                    s.subscriptions.insert(Some(sub.agent_id.clone()));
                }
            }
            if out.is_dead_or_overflowed() {
                return;
            }
            // Duplicate agentIds each keep their own result row
            // (cursors may differ), but the head/row reads
            // behind them run once per distinct agent. Rows
            // are charged as they materialize (BoundedRows):
            // 1,024 duplicates of one agent used to embed
            // 1,024 full agent rows — and the facts map held a
            // full snapshot clone per distinct agent — before
            // capped serialization refused the frame at the
            // outbound budget.
            let mut rows = BoundedRows::new(
                out,
                ctx.global_inbound.clone(),
                "agent.timeline.set_subscription",
                request_id,
                "results",
            );
            let cursor_matches =
                |head: &agents_core::TimelineHeadInfo,
                 cursor: &Option<(String, i64, Option<i64>)>| {
                    matches!(cursor, Some((epoch, seq, retirement_count))
                    if head.live_session_loaded
                        && *epoch == head.epoch
                        && *seq == head.seq
                        && retirement_count
                            .map(|count| count == head.retirement_count)
                            .unwrap_or(true))
                };
            // Per distinct agent: timeline head, plus the
            // agent wire row and its retained charge when some
            // entry for the agent could answer `current`
            // (the only case the row is sent). A `behind`
            // answer never clones the record.
            let mut facts: HashMap<String, FreshnessFact> = HashMap::new();
            // Serialized bytes of distinct agent rows held in
            // `facts`: each is embedded at least once in the
            // response, so past the row capacity the response
            // provably cannot queue.
            let mut distinct_row_bytes = 0usize;
            for sub in &subscriptions {
                if facts.contains_key(&sub.agent_id) {
                    continue;
                }
                let head = ctx.core.timeline_head(&sub.agent_id).await;
                let could_be_current = head.as_ref().is_some_and(|head| {
                    subscriptions
                        .iter()
                        .filter(|entry| entry.agent_id == sub.agent_id)
                        .any(|entry| cursor_matches(head, &entry.cursor))
                });
                let (agent_row, guard) = if could_be_current {
                    match ctx.core.agent_wire_row_async(&sub.agent_id).await {
                        Some(row) => {
                            let remaining = rows.capacity().saturating_sub(distinct_row_bytes);
                            let serialized = agents_core::serialized_len_capped(&row, remaining);
                            if serialized > remaining {
                                out.mark_overflowed();
                                return;
                            }
                            distinct_row_bytes += serialized;
                            match charge_retained(&ctx.global_inbound, &row) {
                                Some(guard) => (Some(row), Some(guard)),
                                None => {
                                    err(
                                        out,
                                        request_id,
                                        "resource_limit",
                                        "daemon inbound budget exceeded; retry",
                                    );
                                    return;
                                }
                            }
                        }
                        None => (None, None),
                    }
                } else {
                    (None, None)
                };
                facts.insert(
                    sub.agent_id.clone(),
                    FreshnessFact {
                        head,
                        agent_row,
                        _guard: guard,
                    },
                );
            }
            let mut outcome = RowPush::Accepted;
            for sub in &subscriptions {
                let FreshnessFact {
                    head, agent_row, ..
                } = facts
                    .get(&sub.agent_id)
                    .expect("facts fetched for every subscription");
                let current = agent_row.is_some()
                    && head
                        .as_ref()
                        .is_some_and(|head| cursor_matches(head, &sub.cursor));
                let mut result = json!({
                    "agentId": sub.agent_id,
                    "status": if current { "current" } else { "behind" },
                });
                let obj = result.as_object_mut().expect("result object");
                if let Some(head) = head {
                    obj.insert("epoch".to_string(), json!(head.epoch));
                    obj.insert("seq".to_string(), json!(head.seq));
                    obj.insert("retirementCount".to_string(), json!(head.retirement_count));
                }
                if current {
                    if let Some(agent_row) = agent_row {
                        obj.insert("agent".to_string(), agent_row.clone());
                    }
                }
                outcome = rows.push(result);
                if outcome != RowPush::Accepted {
                    break;
                }
            }
            settle_bounded_rows(
                rows,
                outcome,
                out,
                "agent.timeline.set_subscription",
                request_id,
                "results",
            );
        }
        "agent.unsubscribe.request" => {
            // No permission required beyond admission.
            let Some(agent_id) = opt_str_capped_or_err(body, "agentId", 256, out, request_id)
            else {
                return;
            };
            {
                let mut s = session.lock().await;
                s.subscriptions.remove(&agent_id);
            }
            send(
                out,
                rpc_response(
                    "agent.unsubscribe",
                    request_id,
                    json!({ "agentId": agent_id, "subscribed": false }),
                ),
            );
        }
        "workspace.list.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let Some(include_archived) =
                opt_bool_or_err(body, "includeArchived", false, out, request_id)
            else {
                return;
            };
            let Some(include_background) =
                opt_bool_or_err(body, "includeBackground", false, out, request_id)
            else {
                return;
            };
            // Descriptors carry the derived forgeWeb; the
            // persisted workspace record never does.
            ctx.core.refresh_external_state().await;
            if out.is_dead_or_overflowed() {
                return;
            }
            // Rows are built and charged one chunk at a time
            // (BoundedRows), like agent.list: cloning every
            // workspace plus the full descriptor response
            // first let a large registry materialize far past
            // the outbound budget before capped serialization
            // refused the frame.
            let mut rows = BoundedRows::new(
                out,
                ctx.global_inbound.clone(),
                "workspace.list",
                request_id,
                "workspaces",
            );
            let mut outcome = RowPush::Accepted;
            let complete = ctx
                .core
                .visit_workspace_descriptors_filtered(include_archived, include_background, |row| {
                    outcome = rows.push(row);
                    outcome == RowPush::Accepted
                })
                .await;
            if !complete && outcome == RowPush::Accepted {
                // The visit stopped without a row refusal
                // (a derivation chunk was lost): answer
                // retryable resource_limit instead of settling
                // a partial listing as complete.
                outcome = RowPush::OverBudget;
            }
            settle_bounded_rows(
                rows,
                outcome,
                out,
                "workspace.list",
                request_id,
                "workspaces",
            );
        }
        "workspace.metadata.update.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_WORKSPACE_MANAGE]).await
            else {
                return;
            };
            let Some(workspace_id) = req_str_capped(body, "workspaceId", 256) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.metadata.update requires 'workspaceId'",
                );
                return;
            };
            let Some(metadata) = req_metadata(body) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.metadata.update requires 'metadata' as an object within 64 KiB",
                );
                return;
            };
            // Detached gated unit: the guard claims inside
            // the workspace registry flock, so eviction/
            // abort while queued commits nothing.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .set_workspace_metadata_gated(&workspace_id, metadata, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "workspace.metadata.update task failed".to_string(),
                ))
            });
            match outcome {
                Ok(workspace) => send(
                    out,
                    rpc_response(
                        "workspace.metadata.update",
                        request_id,
                        json!({ "workspace": agents_core::workspace_wire_json(&workspace) }),
                    ),
                ),
                Err(ref e @ agents_core::AgentsError::WorkspaceNotFound(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no workspace '{}'", echo_id_capped(id)),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "workspace_metadata_update_failed"),
                    &e.to_string(),
                ),
            }
        }
        "workspace.title.set.request" => {
            // docs/hub.md: a hub.execute session may title a
            // workspace without workspace.manage; either grant
            // admits, neither widens the other.
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_MANAGE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(workspace_id) = req_str_capped(body, "workspaceId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.title.set requires 'workspaceId'",
                );
                return;
            };
            // `title: null` clears the override back to
            // displayName; a missing or blank title is a malformed
            // request, not a clear, so a typo cannot erase a title.
            let title = match body.get("title") {
                Some(Value::Null) => None,
                Some(Value::String(t)) if !t.trim().is_empty() => Some(t.clone()),
                _ => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "workspace.title.set requires 'title' as a string or null",
                    );
                    return;
                }
            };
            // Detached gated unit: the guard claims inside
            // the workspace registry flock, so eviction/
            // abort while queued commits nothing.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .set_workspace_title_gated(&workspace_id, title.as_deref(), Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "workspace.title.set task failed".to_string(),
                ))
            });
            match outcome {
                Ok(workspace) => send(
                    out,
                    rpc_response(
                        "workspace.title.set",
                        request_id,
                        json!({ "workspace": agents_core::workspace_wire_json(&workspace) }),
                    ),
                ),
                Err(ref e @ agents_core::AgentsError::WorkspaceNotFound(ref id)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    &format!("no workspace '{}'", echo_id_capped(id)),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "workspace_title_set_failed"),
                    &e.to_string(),
                ),
            }
        }
        "workspace.pin.set.request" => {
            // Pinning is workspace management: workspace.manage
            // only (no hub.execute widening, unlike title.set).
            // Gate on server_info.features.workspacePinSet.
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_WORKSPACE_MANAGE]).await
            else {
                return;
            };
            let Some(workspace_id) = req_str_capped(body, "workspaceId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.pin.set requires 'workspaceId'",
                );
                return;
            };
            let Some(pinned) = body.get("pinned").and_then(|v| v.as_bool()) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.pin.set requires 'pinned' as a boolean",
                );
                return;
            };
            // Detached gated unit: the guard claims inside
            // the workspace registry flock, so eviction/
            // abort while queued commits nothing.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .set_workspace_pinned_gated(&workspace_id, pinned, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "workspace.pin.set task failed".to_string(),
                ))
            });
            match outcome {
                Ok(workspace) => send(
                    out,
                    rpc_response(
                        "workspace.pin.set",
                        request_id,
                        json!({ "workspace": agents_core::workspace_wire_json(&workspace) }),
                    ),
                ),
                Err(e) => {
                    workspace_label_rpc_error(out, request_id, "workspace_pin_set_failed", &e)
                }
            }
        }
        "workspace.labels.list.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            // A label a secondary process (CLI/MCP) created
            // must list now, not after the next agent/workspace
            // list happens to refresh: the fingerprint covers
            // the label catalog files.
            ctx.core.refresh_external_state().await;
            let mut extra = serde_json::Map::new();
            extra.insert(
                "colors".to_string(),
                json!(agents_core::workspace_label_colors()),
            );
            let mut rows = BoundedRows::new_with_extra(
                out,
                ctx.global_inbound.clone(),
                "workspace.labels.list",
                request_id,
                "labels",
                extra,
            );
            let mut outcome = RowPush::Accepted;
            ctx.core
                .visit_workspace_labels(|label| {
                    outcome = rows.push(serde_json::to_value(label).unwrap_or(Value::Null));
                    outcome == RowPush::Accepted
                })
                .await;
            settle_bounded_rows(
                rows,
                outcome,
                out,
                "workspace.labels.list",
                request_id,
                "labels",
            );
        }
        "workspace.labels.create.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_WORKSPACE_MANAGE]).await
            else {
                return;
            };
            let (Some(name), Some(color)) = (req_str(body, "name"), req_str(body, "color")) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.labels.create requires 'name' and 'color'",
                );
                return;
            };
            // Detached gated unit: the guard claims inside
            // the workspace registry flock, so eviction/
            // abort while queued commits nothing.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .create_workspace_label_gated(&name, &color, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "workspace.labels.create task failed".to_string(),
                ))
            });
            match outcome {
                Ok(label) => {
                    send_label_mutation_response(
                        ctx,
                        out,
                        "workspace.labels.create",
                        request_id,
                        label,
                    )
                    .await
                }
                Err(e) => {
                    workspace_label_rpc_error(out, request_id, "workspace_labels_create_failed", &e)
                }
            }
        }
        "workspace.labels.update.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_WORKSPACE_MANAGE]).await
            else {
                return;
            };
            let Some(name) = req_str(body, "name") else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.labels.update requires 'name'",
                );
                return;
            };
            // `newName`/`color` are independently optional, but a
            // present non-string is malformed, and at least one
            // must be present (the core refuses an empty edit).
            let mut fields = Vec::new();
            for field in ["newName", "color"] {
                match body.get(field) {
                    None | Some(Value::Null) => fields.push(None),
                    Some(Value::String(v)) => fields.push(Some(v.clone())),
                    Some(_) => {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            &format!("workspace.labels.update '{field}' must be a string"),
                        );
                        return;
                    }
                }
            }
            // Detached gated unit: the guard claims inside
            // the workspace registry flock, so eviction/
            // abort while queued commits nothing.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                let (new_name, new_color) = (fields[0].clone(), fields[1].clone());
                detached_core
                    .update_workspace_label_gated(
                        &name,
                        new_name.as_deref(),
                        new_color.as_deref(),
                        Some(guard),
                    )
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "workspace.labels.update task failed".to_string(),
                ))
            });
            match outcome {
                Ok(label) => {
                    send_label_mutation_response(
                        ctx,
                        out,
                        "workspace.labels.update",
                        request_id,
                        label,
                    )
                    .await
                }
                Err(e) => {
                    workspace_label_rpc_error(out, request_id, "workspace_labels_update_failed", &e)
                }
            }
        }
        "workspace.labels.delete.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_WORKSPACE_MANAGE]).await
            else {
                return;
            };
            let Some(name) = req_str(body, "name") else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.labels.delete requires 'name'",
                );
                return;
            };
            // Detached gated unit: the guard claims inside
            // the workspace registry flock, so eviction/
            // abort while queued commits nothing.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .delete_workspace_label_gated(&name, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "workspace.labels.delete task failed".to_string(),
                ))
            });
            match outcome {
                Ok(label) => {
                    send_label_mutation_response(
                        ctx,
                        out,
                        "workspace.labels.delete",
                        request_id,
                        label,
                    )
                    .await
                }
                Err(e) => {
                    workspace_label_rpc_error(out, request_id, "workspace_labels_delete_failed", &e)
                }
            }
        }
        "workspace.labels.set.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_WORKSPACE_MANAGE]).await
            else {
                return;
            };
            let Some(workspace_id) = req_str_capped(body, "workspaceId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.labels.set requires 'workspaceId'",
                );
                return;
            };
            let Some(raw) = body.get("labels").and_then(|v| v.as_array()) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.labels.set requires 'labels' as an array of strings",
                );
                return;
            };
            // Cap before cloning or catalog lookup; exact
            // duplicates collapse here (core collapses the
            // normalized forms), order preserved.
            if raw.len() > MAX_WORKSPACE_LABELS_SET_ENTRIES {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.labels.set 'labels' must contain at most 1024 entries",
                );
                return;
            }
            // HashSet dedupe: the entry cap is 1024 and each
            // name is frame-sized until the core normalizes
            // it, so the linear scan compared every pair of
            // long names (quadratic in bytes, not just count).
            // Borrowed keys, first occurrence wins, request
            // order and the non-string error position are
            // unchanged.
            let mut seen: std::collections::HashSet<&str> =
                std::collections::HashSet::with_capacity(raw.len());
            let mut names: Vec<String> = Vec::new();
            for entry in raw {
                let Some(name) = entry.as_str() else {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "workspace.labels.set requires 'labels' as an array of strings",
                    );
                    return;
                };
                if seen.insert(name) {
                    names.push(name.to_string());
                }
            }
            // Detached gated unit: the guard claims inside
            // the workspace registry flock, so eviction/
            // abort while queued commits nothing.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                detached_core
                    .set_workspace_labels_gated(&workspace_id, &names, Some(guard))
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "workspace.labels.set task failed".to_string(),
                ))
            });
            match outcome {
                Ok(workspace) => send(
                    out,
                    rpc_response(
                        "workspace.labels.set",
                        request_id,
                        json!({ "workspace": agents_core::workspace_wire_json(&workspace) }),
                    ),
                ),
                Err(e) => {
                    workspace_label_rpc_error(out, request_id, "workspace_labels_set_failed", &e)
                }
            }
        }
        "workspace.git.status.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_READ, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            // workspaceId selects a record on this daemon; cwd is
            // the shape a routed caller from another host sends.
            // Strict types: a wrong-typed workspaceId must not
            // fall through to the cwd scope (or vice versa).
            let Some(workspace_id) = opt_str_or_err(body, "workspaceId", out, request_id) else {
                return;
            };
            let Some(cwd_field) = opt_str_or_err(body, "cwd", out, request_id) else {
                return;
            };
            let result = if let Some(workspace_id) = workspace_id {
                ctx.core.workspace_git_status(&workspace_id).await
            } else if let Some(cwd) = cwd_field {
                tokio::task::spawn_blocking(move || agents_core::workspace_git_status(&cwd))
                    .await
                    .unwrap_or_else(|e| {
                        Err(agents_core::AgentsError::Other(format!(
                            "workspace git status task: {e}"
                        )))
                    })
            } else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.git.status requires 'workspaceId' or 'cwd'",
                );
                return;
            };
            match result {
                Ok(status) => send(
                    out,
                    rpc_response(
                        "workspace.git.status",
                        request_id,
                        json!({ "status": status }),
                    ),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "workspace_git_status_failed"),
                    &e.to_string(),
                ),
            }
        }
        "workspace.script.run.request" => {
            // Arbitrary code execution in the workspace
            // directory: workspace.write only, no hub.execute
            // alternative (agent.delete parity). Gate on
            // server_info.features.workspaceScriptRun. Long
            // RPC: the script settles under the core 120s
            // bound on a blocking thread, and eviction/abort
            // drops the handler future, which cancels the
            // script's process group (core CancelOnDrop).
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_WRITE]).await {
                return;
            }
            let Some(workspace_id) = req_str_capped(body, "workspaceId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.script.run requires 'workspaceId'",
                );
                return;
            };
            let Some(script) = req_str_capped(body, "script", 256) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.script.run requires 'script'",
                );
                return;
            };
            // Bound both echoed/looked-up fields before any
            // execution: a blank or oversize name is a
            // malformed request, never a manifest lookup.
            for (field, value) in [("workspaceId", &workspace_id), ("script", &script)] {
                if value.trim().is_empty()
                    || value.len() > 256
                    || value.chars().any(|c| c.is_control())
                {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        &format!(
                            "workspace.script.run '{field}' must be 1..=256 bytes without control characters"
                        ),
                    );
                    return;
                }
            }
            match ctx.core.run_workspace_script(&workspace_id, &script).await {
                Ok(result) => {
                    let mut payload = serde_json::to_value(&result).unwrap_or_else(|_| json!({}));
                    payload["workspaceId"] = json!(workspace_id);
                    send(
                        out,
                        rpc_response("workspace.script.run", request_id, payload),
                    );
                }
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "workspace_script_run_failed"),
                    &e.to_string(),
                ),
            }
        }
        "workspace.archive.request"
        | "workspace.unarchive.request"
        | "workspace.recovery.restore.request"
        | "workspace.recovery.inspect.request" => {
            let inspect = msg_type == "workspace.recovery.inspect.request";
            let allowed: &[&str] = if inspect {
                &[PERM_WORKSPACE_READ, PERM_WORKSPACE_MANAGE, PERM_HUB_EXECUTE]
            } else {
                &[PERM_WORKSPACE_MANAGE, PERM_HUB_EXECUTE]
            };
            // Archive/unarchive/restore are multi-commit
            // mutations (agent cascade, workspace record,
            // worktree removal/recreation): capture the epoch
            // atomically with the grant check and run them
            // as detached gated units, so eviction/abort
            // while queued on the lane or a flock commits
            // nothing, eviction between commit points rolls
            // back, and abort after the first claim completes
            // instead of stranding a half-archive/restore.
            // Inspect is a read and stays inline.
            let epoch = if inspect {
                if !require_any(session, out, request_id, allowed).await {
                    return;
                }
                None
            } else {
                match capture_epoch_snapshot(session, out, request_id, allowed).await {
                    Some(epoch) => Some(epoch),
                    None => return,
                }
            };
            let Some(workspace_id) = req_str_capped(body, "workspaceId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace archive/recovery requires 'workspaceId'",
                );
                return;
            };
            let rpc_name = msg_type.trim_end_matches(".request").to_string();
            let result = if inspect {
                ctx.core.workspace_recovery_inspect(&workspace_id).await
            } else {
                let epoch = epoch.expect("mutation epoch captured above");
                let detached_ctx = ctx.clone();
                let archive = msg_type == "workspace.archive.request";
                run_detached_gated(epoch, move |guard| async move {
                    let workspace = if archive {
                        detached_ctx
                            .core
                            .archive_workspace_gated(&workspace_id, Some(guard))
                            .await?
                    } else {
                        detached_ctx
                            .core
                            .restore_workspace_gated(&workspace_id, Some(guard))
                            .await?
                    };
                    Ok(json!({
                        "workspace": agents_core::workspace_wire_json(&workspace)
                    }))
                })
                .await
                .unwrap_or_else(|_| {
                    Err(agents_core::AgentsError::Other(
                        "workspace archive/restore task failed".to_string(),
                    ))
                })
            };
            match result {
                Ok(payload) => send(out, rpc_response(&rpc_name, request_id, payload)),
                Err(e) => {
                    let code = core_error_code(&e, "workspace_recovery_failed");
                    err(out, request_id, code, &e.to_string())
                }
            }
        }
        "workspace.create.request" => {
            // Epoch captured atomically with the grant check;
            // the committing half runs as a detached gated
            // unit below (the plugin path's additional
            // `daemon.manage` gate is checked during
            // validation, and any attenuation after this
            // capture bumps the epoch the commit points
            // recheck).
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(cwd) = req_str(body, "cwd") else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.create requires 'cwd'",
                );
                return;
            };
            if cwd.trim().is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.create 'cwd' must be 1..=4096 bytes",
                );
                return;
            }
            let background = match body.get("background") {
                None | Some(Value::Null) => None,
                Some(Value::Bool(b)) => Some(*b),
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "workspace.create 'background' must be a boolean",
                    );
                    return;
                }
            };
            // Optional `idempotencyKey` (docs/hub.md), separate
            // namespace from agent creation keys.
            let idempotency_key = match body.get("idempotencyKey") {
                None | Some(Value::Null) => None,
                Some(Value::String(key)) if !key.is_empty() && key.len() <= 256 => {
                    Some(key.clone())
                }
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "workspace.create 'idempotencyKey' must be a string of 1..=256 bytes",
                    );
                    return;
                }
            };
            // Strict optional types, before any side effect: a
            // wrong-typed `kind` must not default to
            // localCheckout, a wrong-typed
            // `worktreeManagerPluginId` must not skip the
            // daemon.manage gate into plain creation, and a
            // wrong-typed `projectId` must not find-or-create a
            // different project.
            let Some(kind_field) = opt_str_or_err(body, "kind", out, request_id) else {
                return;
            };
            let Some(plugin_id_field) =
                opt_str_or_err(body, "worktreeManagerPluginId", out, request_id)
            else {
                return;
            };
            let Some(slug_field) = opt_str_or_err(body, "worktreeSlug", out, request_id) else {
                return;
            };
            let Some(ref_name_field) = opt_str_or_err(body, "refName", out, request_id) else {
                return;
            };
            let Some(project_id_field) = opt_str_or_err(body, "projectId", out, request_id) else {
                return;
            };
            let Some(action_field) = opt_str_or_err(body, "action", out, request_id) else {
                return;
            };
            // Bound every echoed/forwarded field before any
            // side effect (project find-or-create, plugin or
            // git worktree): oversize ids/slugs/refs refuse
            // here, never after a project record persists.
            for (field, value, max) in [
                ("kind", &kind_field, 64usize),
                ("worktreeManagerPluginId", &plugin_id_field, 256),
                ("worktreeSlug", &slug_field, 256),
                ("refName", &ref_name_field, 1024),
                ("projectId", &project_id_field, 256),
                ("action", &action_field, 64),
            ] {
                if let Some(value) = value {
                    if value.is_empty()
                        || value.len() > max
                        || value.chars().any(|c| c.is_control())
                    {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            &format!(
                                "workspace.create '{field}' must be 1..={max} bytes without control characters"
                            ),
                        );
                        return;
                    }
                }
            }
            if idempotency_key.is_some() && plugin_id_field.as_deref().is_some() {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.create 'idempotencyKey' is not supported with 'worktreeManagerPluginId'",
                );
                return;
            }
            // Validate everything before any side effect:
            // create_project below persists a project record, so
            // an invalid kind / unauthorized worktree-manager
            // request must not leave one behind.
            let kind = match kind_field.as_deref() {
                Some("worktree") => agents_core::WorkspaceKind::Worktree,
                Some("directory") => agents_core::WorkspaceKind::Directory,
                None | Some("localCheckout") | Some("local_checkout") => {
                    agents_core::WorkspaceKind::LocalCheckout
                }
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "unknown workspace kind (worktree|directory|localCheckout)",
                    );
                    return;
                }
            };
            if let Some(plugin_id) = &plugin_id_field {
                if kind != agents_core::WorkspaceKind::Worktree {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "worktreeManagerPluginId requires kind 'worktree'",
                    );
                    return;
                }
                if !require_any(session, out, request_id, &[PERM_DAEMON_MANAGE]).await {
                    return;
                }
                if let Some(request) = body.get("worktreeRequest") {
                    if !request.is_null()
                        && (!request.is_object()
                            || over_clone_caps(
                                request,
                                agents_plugins::MAX_PLUGIN_WORKTREE_REQUEST_BYTES,
                                1024 * 1024,
                            ))
                    {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            "worktreeRequest must be an object of at most 64 KiB",
                        );
                        return;
                    }
                }
                // Top-level fields the plugin request also
                // carries (cwd/worktreeSlug/refName are merged
                // into it below): a conflicting duplicate was
                // silently resolved nested-wins, and a blank
                // slug/ref was forwarded to the manager.
                // Refuse both before any side effect; an equal
                // duplicate is the same request spelled twice.
                let request = body.get("worktreeRequest").filter(|v| v.is_object());
                for (field, top) in [
                    ("cwd", Some(cwd.as_str())),
                    ("worktreeSlug", slug_field.as_deref()),
                    ("refName", ref_name_field.as_deref()),
                ] {
                    let nested = request.and_then(|r| r.get(field)).filter(|v| !v.is_null());
                    if matches!(field, "worktreeSlug" | "refName") {
                        let blank = top.is_some_and(|v| v.trim().is_empty())
                            || nested
                                .and_then(|v| v.as_str())
                                .is_some_and(|v| v.trim().is_empty());
                        if blank {
                            err(
                                out,
                                request_id,
                                "invalid_request",
                                &format!(
                                    "workspace.create '{field}' must be non-empty (top-level and worktreeRequest alike)"
                                ),
                            );
                            return;
                        }
                    }
                    if let (Some(top), Some(nested)) = (top, nested) {
                        if nested.as_str() != Some(top) {
                            err(
                                out,
                                request_id,
                                "invalid_request",
                                &format!(
                                    "workspace.create '{field}' conflicts with 'worktreeRequest.{field}'; provide it in exactly one place"
                                ),
                            );
                            return;
                        }
                    }
                }
                let _ = plugin_id;
            } else if body
                .get("worktreeRequest")
                .is_some_and(|request| !request.is_null())
            {
                // Nothing would consume it: refuse instead of
                // silently dropping the caller's request.
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "workspace.create 'worktreeRequest' requires 'worktreeManagerPluginId'",
                );
                return;
            }
            // Native-worktree fields with nothing to act on are
            // invalid, not silently dropped (CLI parity: an
            // explicit --action without worktree+slug is exit
            // 2 local and routed). Validated before
            // create_project persists anything.
            {
                let slug = slug_field.as_deref().filter(|slug| !slug.trim().is_empty());
                let action = body.get("action").filter(|v| !v.is_null());
                if action.is_some()
                    && (kind != agents_core::WorkspaceKind::Worktree
                        || slug.is_none()
                        || plugin_id_field.is_some())
                {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "workspace.create 'action' requires kind 'worktree' with 'worktreeSlug' (native worktree, no worktreeManagerPluginId)",
                    );
                    return;
                }
                if let Some(action) = action {
                    if !matches!(
                        action.as_str(),
                        Some("branch-off") | Some("checkout") | Some("checkout-branch")
                    ) {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            "workspace.create 'action' must be 'branch-off' or 'checkout'",
                        );
                        return;
                    }
                }
                if kind != agents_core::WorkspaceKind::Worktree
                    && (slug_field.is_some() || ref_name_field.is_some())
                {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "workspace.create 'worktreeSlug'/'refName' require kind 'worktree'",
                    );
                    return;
                }
                if plugin_id_field.is_none() && kind == agents_core::WorkspaceKind::Worktree {
                    match &slug_field {
                        Some(slug) => {
                            // Native path: validate slug/action/
                            // ref now, before create_project
                            // persists a project for a creation
                            // that cannot proceed.
                            let action = action_field.as_deref().unwrap_or("branch-off");
                            let action = if action == "checkout-branch" {
                                "checkout"
                            } else {
                                action
                            };
                            if let Err(e) = agents_core::AgentsCore::validate_native_worktree_create(
                                slug,
                                ref_name_field.as_deref(),
                                action,
                            ) {
                                err(out, request_id, "invalid_request", &e.to_string());
                                return;
                            }
                        }
                        None if ref_name_field.is_some() => {
                            err(
                                out,
                                request_id,
                                "invalid_request",
                                "workspace.create 'refName' requires 'worktreeSlug' (native worktree)",
                            );
                            return;
                        }
                        None => {}
                    }
                }
            }
            // Preflight before ANY side effect: a supplied
            // projectId must exist and the registry must be
            // writable/not frozen — checked before the plugin
            // cuts a worktree (previously the project check
            // ran inside the record write, after the plugin
            // worktree existed, orphaning it) and before
            // find-or-create persists a project.
            if let Err(e) = ctx
                .core
                .preflight_workspace_create(project_id_field.as_deref())
                .await
            {
                err(
                    out,
                    request_id,
                    core_error_code(&e, "workspace_create_failed"),
                    &e.to_string(),
                );
                return;
            }
            // The worktree manager must exist and be
            // authorized before a project is persisted for it.
            if let Some(plugin_id) = &plugin_id_field {
                let caller: HashSet<String> = session.lock().await.permissions.clone();
                if let Err(e) = ctx
                    .plugins
                    .validate_worktree_create_gated(plugin_id, &caller, Some(epoch.clone()))
                    .await
                {
                    plugin_rpc_error(out, request_id, "workspace_create_failed", &e);
                    return;
                }
            }
            // Everything that commits (project find-or-create,
            // receipt journal, plugin/native worktree,
            // workspace record) runs as one detached gated
            // unit: aborting the handler after the first
            // claim completes the create instead of stranding
            // a project/worktree with no workspace, and
            // eviction between commit points rolls back.
            let caller: HashSet<String> = session.lock().await.permissions.clone();
            // Only the capped worktreeRequest object is
            // cloned into the commit (validated above when a
            // manager is named; refused otherwise).
            let worktree_request = if plugin_id_field.is_some() {
                body.get("worktreeRequest")
                    .filter(|v| v.is_object())
                    .cloned()
            } else {
                None
            };
            let commit = WorkspaceCreateCommit {
                cwd,
                background,
                idempotency_key,
                kind,
                plugin_id: plugin_id_field,
                slug: slug_field,
                ref_name: ref_name_field,
                project_id: project_id_field,
                action: action_field,
                worktree_request,
                caller,
            };
            let detached_ctx = ctx.clone();
            let created = run_detached_gated(epoch, move |guard| {
                workspace_create_commit(detached_ctx, commit, guard)
            })
            .await
            .unwrap_or_else(|_| {
                Err((
                    "workspace_create_failed",
                    "workspace.create task failed".to_string(),
                ))
            });
            match created {
                Ok(payload) => send(out, rpc_response("workspace.create", request_id, payload)),
                Err((code, message)) => err(out, request_id, code, &message),
            }
        }
        "agent.skills.get_status.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_READ]).await {
                return;
            }
            skills_rpc(ctx, out, request_id, "agent.skills.get_status", |c| {
                c.status()
            })
            .await;
        }
        "agent.skills.reconcile.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let Some(confirm) = opt_bool_or_err(body, "confirm", false, out, request_id) else {
                return;
            };
            skills_rpc_gated(
                ctx,
                out,
                request_id,
                "agent.skills.reconcile",
                epoch,
                move |c, guard| c.reconcile_gated(confirm, guard),
            )
            .await;
        }
        "agent.skills.uninstall.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            skills_rpc_gated(
                ctx,
                out,
                request_id,
                "agent.skills.uninstall",
                epoch,
                |c, guard| c.uninstall_gated(guard),
            )
            .await;
        }
        "agent.skills.save_selection.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let selection = match agents_core::skills::parse_skill_selection_strict(
                body.get("selection").unwrap_or(&Value::Null),
            ) {
                Ok(selection) => selection,
                Err(message) => {
                    err(out, request_id, "invalid_request", &message);
                    return;
                }
            };
            let Some(confirm) = opt_bool_or_err(body, "confirm", false, out, request_id) else {
                return;
            };
            skills_rpc_gated(
                ctx,
                out,
                request_id,
                "agent.skills.save_selection",
                epoch,
                move |c, guard| c.save_selection_gated(selection, confirm, guard),
            )
            .await;
        }
        "agent.skills.import_legacy_selection.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            // Import + status snapshot as one detached gated
            // unit: abort after the import claim cannot strand
            // the patch without its response snapshot, and
            // eviction/abort during the flock wait patches
            // nothing.
            skills_rpc_gated(
                ctx,
                out,
                request_id,
                "agent.skills.import_legacy_selection",
                epoch,
                |c, guard| {
                    c.import_legacy_selection_gated(guard)?;
                    c.status()
                },
            )
            .await;
        }
        "agent.permission.respond.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[PERM_WORKSPACE_WRITE, PERM_HUB_EXECUTE],
            )
            .await
            {
                return;
            }
            let (Some(agent_id), Some(request_id_value), Some(response)) = (
                req_str_capped(body, "agentId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "permissionRequestId", MAX_RPC_ID_BYTES),
                body.get("response")
                    .and_then(agents_core::parse_permission_response),
            ) else {
                err(out, request_id, "invalid_request", "agent.permission.respond requires 'agentId', 'permissionRequestId' and 'response' with behavior 'allow'|'deny'");
                return;
            };
            match ctx
                .core
                .respond_to_permission(&agent_id, &request_id_value, response)
                .await
            {
                Ok(follow_up) => send(
                    out,
                    rpc_response(
                        "agent.permission.respond",
                        request_id,
                        json!({ "agentId": agent_id, "permissionRequestId": request_id_value, "responded": true, "followUp": follow_up }),
                    ),
                ),
                Err(e @ agents_core::AgentsError::AgentNotFound(_)) => {
                    err(out, request_id, e.wire_code(), "agent not found")
                }
                Err(e @ agents_core::AgentsError::PermissionRequestNotFound(_)) => err(
                    out,
                    request_id,
                    e.wire_code(),
                    "permission request not found",
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "agent_permission_respond_failed"),
                    &e.to_string(),
                ),
            }
        }
        "schedule.list.request" => {
            if !require_any(
                session,
                out,
                request_id,
                &[
                    PERM_WORKSPACE_READ,
                    PERM_AUTOMATION_MANAGE,
                    PERM_HUB_EXECUTE,
                ],
            )
            .await
            {
                return;
            }
            // Same for schedules: a secondary create/edit/
            // delete lists now instead of at the next tick's
            // fingerprint reload (up to a tick interval stale).
            ctx.core.refresh_external_schedules().await;
            if out.is_dead_or_overflowed() {
                return;
            }
            // Rows are built and charged one at a time
            // (BoundedRows), like agent.list: cloning every
            // schedule plus the full response first let a
            // large schedule set materialize GiB before
            // capped serialization refused the frame.
            let mut rows = BoundedRows::new(
                out,
                ctx.global_inbound.clone(),
                "schedule.list",
                request_id,
                "schedules",
            );
            let mut outcome = RowPush::Accepted;
            ctx.core
                .visit_schedule_wire_rows(|row| {
                    outcome = rows.push(row);
                    outcome == RowPush::Accepted
                })
                .await;
            settle_bounded_rows(rows, outcome, out, "schedule.list", request_id, "schedules");
        }
        "schedule.create.request" => {
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_AUTOMATION_MANAGE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            // Parse failures name the malformed field (a strict
            // target parse rejects unknown config keys by name);
            // only a genuinely absent field gets the requires
            // message.
            // Borrowed admission caps before cloning
            // cadence/target out of the body: either subtree
            // alone over the record limit is refused with
            // the admission error, not copied first. The
            // nested target config caps are checked borrowed
            // too, with the core messages.
            for field in ["cadence", "target"] {
                if let Some(value) = body.get(field) {
                    if schedule_subtree_over_admission(value) {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            &schedule_admission_cap_message(),
                        );
                        return;
                    }
                }
            }
            if let Some(target) = body.get("target") {
                let config = target.get("config").unwrap_or(target);
                for field in ["featureValues", "providerOptions", "mcpServers"] {
                    if let Some(value) = config.get(field) {
                        if !value.is_null() {
                            if let Some(message) = agent_config_field_cap_error(field, value) {
                                err(out, request_id, "invalid_request", &message);
                                return;
                            }
                        }
                    }
                }
            }
            let (Some(prompt), Some(cadence_raw), Some(target_raw)) = (
                req_str(body, "prompt"),
                body.get("cadence").cloned(),
                body.get("target").cloned(),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "schedule.create requires 'prompt', 'cadence' and 'target'",
                );
                return;
            };
            let cadence: agents_core::ScheduleCadence = match serde_json::from_value(cadence_raw) {
                Ok(cadence) => cadence,
                Err(e) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        &format!("schedule.create 'cadence' is malformed: {e}"),
                    );
                    return;
                }
            };
            let target: agents_core::ScheduleTarget = match serde_json::from_value(target_raw) {
                Ok(target) => target,
                Err(e) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        &format!("schedule.create 'target' is malformed: {e}"),
                    );
                    return;
                }
            };
            // Optional name/maxRuns persist in the same write;
            // wrong types are invalid_request, never dropped.
            let name = match body.get("name") {
                None | Some(Value::Null) => None,
                Some(Value::String(name)) => Some(name.clone()),
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "schedule.create 'name' must be a string",
                    );
                    return;
                }
            };
            let max_runs = match body.get("maxRuns") {
                None | Some(Value::Null) => None,
                Some(value) => match value.as_u64().and_then(|n| u32::try_from(n).ok()) {
                    Some(n) => Some(n),
                    None => {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            "schedule.create 'maxRuns' must be a non-negative integer",
                        );
                        return;
                    }
                },
            };
            // Detached unit (persist + map insert) behind the
            // commit gate: aborting/evicting while the create
            // queues on the schedule flock commits nothing;
            // aborting after the claim inside the flock leaves
            // the insert to land with the persist instead of
            // stranding a firing schedule the map cannot see.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_commit(move |gate| async move {
                detached_core
                    .create_schedule_detailed_gated(
                        prompt,
                        cadence,
                        target,
                        name,
                        max_runs,
                        Some(agents_core::CommitGuard::new(gate, epoch)),
                    )
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "schedule.create task failed".to_string(),
                ))
            });
            match outcome {
                Ok(schedule) => send(
                    out,
                    rpc_response(
                        "schedule.create",
                        request_id,
                        json!({ "schedule": agents_core::schedule_wire_json(&schedule) }),
                    ),
                ),
                Err(e) => err(out, request_id, schedule_error_code(&e), &e.to_string()),
            }
        }
        "schedule.pause.request" | "schedule.resume.request" | "schedule.delete.request" => {
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_AUTOMATION_MANAGE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(id) = req_str_capped(body, "scheduleId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "schedule operation requires 'scheduleId'",
                );
                return;
            };
            let name = msg_type.trim_end_matches(".request").to_string();
            // Detached unit (persist/remove + map
            // insert/remove) behind the commit gate, as in
            // schedule.create: eviction/abort during the
            // flock wait pauses/resumes/deletes nothing.
            let detached_core = ctx.core.clone();
            let detached_name = name.clone();
            let detached_id = id.clone();
            let result = run_detached_commit(move |gate| async move {
                let guard = Some(agents_core::CommitGuard::new(gate, epoch));
                match detached_name.as_str() {
                    "schedule.pause" => detached_core
                        .pause_schedule_gated(&detached_id, guard)
                        .await
                        .map(|s| json!({ "schedule": agents_core::schedule_wire_json(&s) })),
                    "schedule.resume" => detached_core
                        .resume_schedule_gated(&detached_id, guard)
                        .await
                        .map(|s| json!({ "schedule": agents_core::schedule_wire_json(&s) })),
                    _ => detached_core
                        .delete_schedule_gated(&detached_id, guard)
                        .await
                        .map(|()| json!({ "scheduleId": detached_id })),
                }
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "schedule operation task failed".to_string(),
                ))
            });
            match result {
                Ok(payload) => send(out, rpc_response(&name, request_id, payload)),
                Err(e) => err(out, request_id, schedule_error_code(&e), &e.to_string()),
            }
        }
        "schedule.update.request" => {
            let Some(epoch) = capture_epoch_snapshot(
                session,
                out,
                request_id,
                &[PERM_AUTOMATION_MANAGE, PERM_HUB_EXECUTE],
            )
            .await
            else {
                return;
            };
            let Some(id) = req_str_capped(body, "scheduleId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "schedule.update requires 'scheduleId'",
                );
                return;
            };
            let update = match parse_schedule_update(body) {
                Ok(update) => update,
                Err(message) => {
                    err(out, request_id, "invalid_request", &message);
                    return;
                }
            };
            // Detached gated unit, as in schedule.create.
            let detached_core = ctx.core.clone();
            let outcome = run_detached_commit(move |gate| async move {
                detached_core
                    .update_schedule_gated(
                        &id,
                        update,
                        Some(agents_core::CommitGuard::new(gate, epoch)),
                    )
                    .await
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "schedule.update task failed".to_string(),
                ))
            });
            match outcome {
                Ok(schedule) => send(
                    out,
                    rpc_response(
                        "schedule.update",
                        request_id,
                        json!({ "schedule": agents_core::schedule_wire_json(&schedule) }),
                    ),
                ),
                Err(e) => err(out, request_id, schedule_error_code(&e), &e.to_string()),
            }
        }
        "host.list.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_READ]).await {
                return;
            }
            match ctx.hosts.list_async().await {
                Ok(hosts) => {
                    let mut extra = serde_json::Map::new();
                    extra.insert("selfServerId".to_string(), json!(ctx.server_id));
                    let mut rows = BoundedRows::new_with_extra(
                        out,
                        ctx.global_inbound.clone(),
                        "host.list",
                        request_id,
                        "hosts",
                        extra,
                    );
                    let mut outcome = RowPush::Accepted;
                    for host in hosts {
                        outcome = rows.push(serde_json::to_value(host).unwrap_or(Value::Null));
                        if outcome != RowPush::Accepted {
                            break;
                        }
                    }
                    settle_bounded_rows(rows, outcome, out, "host.list", request_id, "hosts");
                }
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "host_error"),
                    &e.to_string(),
                ),
            }
        }
        "host.add.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_TUNNEL_MANAGE]).await
            else {
                return;
            };
            let (Some(source_key), Some(url)) = (
                req_str_capped(body, "sourceKey", 256),
                req_str_capped(body, "url", 2048),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "host.add requires 'sourceKey' and 'url'",
                );
                return;
            };
            // Routed sessions register under their qualified
            // producer, never the link principal: a direct consumer
            // of B cannot claim a routed producer's source key by
            // repeating it (docs/connected-hosts.md).
            let producer = {
                let s = session.lock().await;
                s.source_id
                    .clone()
                    .or_else(|| s.principal_id.clone())
                    .unwrap_or_else(|| "local".to_string())
            };
            // Strict optionals: a wrong-typed `credential`/
            // `authKind`/`kind` must not register a
            // credential-less or differently-authed host.
            let Some(kind) = opt_str_capped_or_err(body, "kind", 64, out, request_id) else {
                return;
            };
            let Some(credential) = opt_str_capped_or_err(body, "credential", 4096, out, request_id)
            else {
                return;
            };
            let Some(auth_kind) = opt_str_capped_or_err(body, "authKind", 64, out, request_id)
            else {
                return;
            };
            let Some(label) = opt_str_capped_or_err(body, "label", 256, out, request_id) else {
                return;
            };
            let Some(update) = opt_bool_or_err(body, "update", false, out, request_id) else {
                return;
            };
            let target = agents_core::HostTarget {
                kind: kind.unwrap_or_else(|| "direct".to_string()),
                url,
                credential,
                auth_kind,
                extra: Default::default(),
            };
            // Registry commit + link invalidate as one
            // detached unit behind a commit gate + epoch
            // snapshot claimed inside the hosts flock:
            // eviction/attenuation/abort during the flock wait
            // registers nothing, while aborting after the
            // claim still invalidates instead of leaving the
            // old link riding a retargeted registration.
            let detached_ctx = ctx.clone();
            let outcome = run_detached_commit(move |gate| async move {
                let guard = Some(agents_core::CommitGuard::new(gate, epoch));
                let host = detached_ctx
                    .hosts
                    .add_gated_async(producer, source_key, label, target, update, guard)
                    .await?;
                // An update may have retargeted the
                // registration: never ride the old link.
                detached_ctx
                    .host_links
                    .invalidate(&host.registration_id)
                    .await;
                Ok(host)
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "host.add task failed".to_string(),
                ))
            });
            match outcome {
                Ok(host) => send(
                    out,
                    rpc_response("host.add", request_id, json!({ "host": host })),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "host_error"),
                    &e.to_string(),
                ),
            }
        }
        "host.update.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_TUNNEL_MANAGE]).await
            else {
                return;
            };
            let Some(registration_id) = req_str_capped(body, "registrationId", 256) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "host.update requires 'registrationId'",
                );
                return;
            };
            // Absent label keeps, null clears, string sets; a
            // wrong type must not read as a clear. Same for
            // `enabled`: wrong type is not "leave as-is" while
            // replaceIdentity still applies.
            let label = match body.get("label") {
                None => None,
                Some(Value::Null) => Some(None),
                Some(Value::String(value)) if value.len() <= 256 => Some(Some(value.clone())),
                Some(Value::String(_)) => {
                    err(out, request_id, "invalid_request", "label too long");
                    return;
                }
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "host.update 'label' must be a string or null",
                    );
                    return;
                }
            };
            let Some(enabled) = opt_bool_option_or_err(body, "enabled", out, request_id) else {
                return;
            };
            let replace_identity = match body.get("replaceIdentity") {
                None => false,
                Some(v) => match v.as_bool() {
                    Some(b) => b,
                    None => {
                        err(
                            out,
                            request_id,
                            "invalid_request",
                            "host.update 'replaceIdentity' must be a boolean",
                        );
                        return;
                    }
                },
            };
            // Registry commit + invalidate detached, gate +
            // epoch claimed inside the hosts flock (see
            // host.add): eviction/abort during the wait changes
            // nothing; abort after the claim still invalidates.
            let detached_ctx = ctx.clone();
            let detached_id = registration_id.clone();
            let outcome = run_detached_commit(move |gate| async move {
                let guard = Some(agents_core::CommitGuard::new(gate, epoch));
                let host = detached_ctx
                    .hosts
                    .update_gated_async(
                        detached_id.clone(),
                        label,
                        enabled,
                        replace_identity,
                        guard,
                    )
                    .await?;
                // Update/disable invalidates the cached link;
                // the next call reconnects (or refuses when
                // disabled) from the saved registration.
                detached_ctx.host_links.invalidate(&detached_id).await;
                Ok(host)
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "host.update task failed".to_string(),
                ))
            });
            match outcome {
                Ok(host) => send(
                    out,
                    rpc_response("host.update", request_id, json!({ "host": host })),
                ),
                // Not-found keeps its own wire code so routed
                // CLI callers map it to exit 3 (`host_not_found`),
                // matching the secondary/local path.
                Err(e @ agents_core::AgentsError::HostNotFound(_)) => {
                    err(out, request_id, e.wire_code(), &e.to_string())
                }
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "host_error"),
                    &e.to_string(),
                ),
            }
        }
        "host.remove.request" => {
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_TUNNEL_MANAGE]).await
            else {
                return;
            };
            let Some(registration_id) = req_str_capped(body, "registrationId", MAX_RPC_ID_BYTES)
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "host.remove requires 'registrationId'",
                );
                return;
            };
            // Registry commit + invalidate detached, gate +
            // epoch claimed inside the hosts flock (see
            // host.add): eviction/abort during the wait removes
            // nothing; abort after the claim still invalidates.
            let detached_ctx = ctx.clone();
            let detached_id = registration_id.clone();
            let outcome = run_detached_commit(move |gate| async move {
                let guard = Some(agents_core::CommitGuard::new(gate, epoch));
                let removed = detached_ctx
                    .hosts
                    .remove_gated_async(detached_id.clone(), guard)
                    .await?;
                detached_ctx.host_links.invalidate(&detached_id).await;
                Ok(removed)
            })
            .await
            .unwrap_or_else(|_| {
                Err(agents_core::AgentsError::Other(
                    "host.remove task failed".to_string(),
                ))
            });
            match outcome {
                Ok(removed) => send(
                    out,
                    rpc_response(
                        "host.remove",
                        request_id,
                        json!({ "registrationId": registration_id, "removed": removed }),
                    ),
                ),
                Err(e) => err(
                    out,
                    request_id,
                    core_error_code(&e, "host_error"),
                    &e.to_string(),
                ),
            }
        }
        "host.probe.request" => {
            if !require_any(session, out, request_id, &[PERM_TUNNEL_MANAGE]).await {
                return;
            }
            let Some(registration_id) = req_str_capped(body, "registrationId", MAX_RPC_ID_BYTES)
            else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "host.probe requires 'registrationId'",
                );
                return;
            };
            match ctx.host_links.probe(&registration_id).await {
                Ok(payload) => send(out, rpc_response("host.probe", request_id, payload)),
                Err(e) => err(out, request_id, host_string_error_code(&e), &e),
            }
        }
        "host.call.request" => {
            // Grants + producer + epoch atomically; the epoch
            // is rechecked in `call_gated` before serialize
            // and before `try_send`, so an eviction landing
            // in the connect wait (or after the last await)
            // queues no forwarded mutation.
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_TUNNEL_MANAGE]).await
            else {
                return;
            };
            let (Some(registration_id), Some(rpc)) = (
                req_str_capped(body, "registrationId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "rpc", MAX_RPC_ID_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "host.call requires 'registrationId' and 'rpc'",
                );
                return;
            };
            // `params` absent/null means no params; a present
            // non-object is malformed, never silently dropped
            // with the bare RPC forwarded (host-link re-checks
            // for non-daemon callers). The params clone is
            // charged against both inbound budgets before it
            // is made (see `try_charge_clone`): the spawned
            // body already pays for one copy of this
            // client-controlled payload, and the clone sat
            // beside it uncharged through the connect wait
            // and the forwarded call, per concurrent handler.
            // The guards hold across `call_gated` — the clone
            // is consumed building the forwarded frame
            // inside it, and releasing earlier would need a
            // completion signal the call does not expose.
            let (params, _params_guards) = match body.get("params") {
                None | Some(Value::Null) => (Value::Null, None),
                Some(params @ Value::Object(_)) => {
                    match try_charge_clone(&ctx.global_inbound, session, params).await {
                        Ok(guards) => (params.clone(), Some(guards)),
                        Err(message) => {
                            err(out, request_id, "resource_limit", message);
                            return;
                        }
                    }
                }
                Some(_) => {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "host.call 'params' must be an object",
                    );
                    return;
                }
            };
            match ctx
                .host_links
                .call_gated(
                    &registration_id,
                    &rpc,
                    params,
                    &caller.permissions,
                    &caller.producer,
                    Some(caller.epoch),
                )
                .await
            {
                Ok(reply) => {
                    // Hold the retained-reply charge across
                    // serialize+queue: `send` consumes the
                    // tree synchronously, and the queued text
                    // is then bounded by the outbound budget.
                    // Releasing at `call_gated` return would
                    // let concurrent handlers retain reply
                    // trees past the budget while serializing.
                    let (result, retained) = reply.into_parts();
                    send(
                        out,
                        rpc_response(
                            "host.call",
                            request_id,
                            json!({ "registrationId": registration_id, "rpc": rpc, "result": result }),
                        ),
                    );
                    drop(retained);
                }
                Err(e) if e.starts_with("permission_denied") => {
                    err(out, request_id, "permission_denied", &e)
                }
                Err(e) => err(out, request_id, host_string_error_code(&e), &e),
            }
        }
        "forge.github.pull_request.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_READ]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.github.pull_request requires 'repo' and 'number'",
                );
                return;
            };
            // Shared with the CLI `forge pr view`: a failed
            // checks read is `checksError: "<msg>"` with
            // `checks: []`, success is `checksError: null`.
            forge_rpc(
                session,
                out,
                request_id,
                "forge.github.pull_request",
                req_str_capped(body, "host", agents_core::forge::MAX_FORGE_HOST_BYTES),
                move |c| c.pull_request_view(&repo, number),
            )
            .await;
        }
        "forge.github.pull_request.facts.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_READ]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.github.pull_request.facts requires 'repo' and 'number'",
                );
                return;
            };
            forge_rpc(
                session,
                out,
                request_id,
                "forge.github.pull_request.facts",
                req_str_capped(body, "host", agents_core::forge::MAX_FORGE_HOST_BYTES),
                move |c| Ok(json!({ "forgeSpecific": c.pull_request_facts(&repo, number)? })),
            )
            .await;
        }
        "forge.github.pull_request.poll.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_READ]).await {
                return;
            }
            let Some(raw_targets) = body.get("targets").and_then(|v| v.as_array()) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.github.pull_request.poll requires 'targets' array",
                );
                return;
            };
            let mut targets = Vec::new();
            for raw in raw_targets {
                let (Some(repo), Some(number)) = (
                    raw.get("repo").and_then(|v| v.as_str()),
                    raw.get("number").and_then(|v| v.as_u64()),
                ) else {
                    err(
                        out,
                        request_id,
                        "invalid_request",
                        "forge.github.pull_request.poll targets need 'repo' and 'number'",
                    );
                    return;
                };
                targets.push(agents_core::forge_github::PollTarget {
                    repo: repo.to_string(),
                    number,
                });
            }
            let budget = ctx.forge_poll_budget.clone();
            forge_rpc(
                session,
                out,
                request_id,
                "forge.github.pull_request.poll",
                req_str_capped(body, "host", agents_core::forge::MAX_FORGE_HOST_BYTES),
                move |c| {
                    let now_unix = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(0);
                    // Snapshot the budget, poll without holding
                    // the mutex across the `gh` subprocess (a
                    // slow poll blocked every other wave and
                    // pinned forge slots waiting on the lock),
                    // then merge the observed rate limit back.
                    // Concurrent waves can each spend one
                    // GraphQL request past a stale snapshot;
                    // the forge concurrency caps bound that to
                    // a handful against the reserve.
                    let snapshot = budget.lock().unwrap_or_else(|e| e.into_inner()).clone();
                    let mut local = snapshot.clone();
                    let result = c.poll_pull_requests(&targets, &mut local, now_unix);
                    // Merge observed only: an errored,
                    // budget-exhausted, or partial-observation
                    // wave leaves `local` equal to the snapshot,
                    // and merging that stale snapshot back must
                    // not touch the shared budget another wave
                    // has since advanced. A complete observation
                    // merges by `PollBudget::record`'s window
                    // rules (same reset: min remaining; newer
                    // replaces; older ignored).
                    if local != snapshot {
                        budget
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .record(local.remaining, local.reset_at_unix);
                    }
                    result
                },
            )
            .await;
        }
        "forge.github.issue.create.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_WRITE]).await {
                return;
            }
            let (Some(repo), Some(title)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                req_str_capped(body, "title", agents_core::forge::MAX_FORGE_TITLE_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.github.issue.create requires 'repo' and 'title'",
                );
                return;
            };
            let text = req_str_capped(body, "body", agents_core::forge::MAX_FORGE_BODY_BYTES)
                .unwrap_or_default();
            forge_rpc(
                session,
                out,
                request_id,
                "forge.github.issue.create",
                req_str_capped(body, "host", agents_core::forge::MAX_FORGE_HOST_BYTES),
                move |c| Ok(json!({ "url": c.create_issue(&repo, &title, &text)? })),
            )
            .await;
        }
        "forge.github.issue.close.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_WRITE]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.github.issue.close requires 'repo' and 'number'",
                );
                return;
            };
            let comment = req_str_capped(body, "comment", agents_core::forge::MAX_FORGE_BODY_BYTES);
            forge_rpc(
                session,
                out,
                request_id,
                "forge.github.issue.close",
                req_str_capped(body, "host", agents_core::forge::MAX_FORGE_HOST_BYTES),
                move |c| {
                    c.close_issue(&repo, number, comment.as_deref())?;
                    Ok(json!({ "closed": true, "number": number }))
                },
            )
            .await;
        }
        "forge.github.pull_request.merge.request" => {
            // Merging is a daemon-management action, not a workspace write.
            if !require_any(session, out, request_id, &[PERM_DAEMON_MANAGE]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.github.pull_request.merge requires 'repo' and 'number'",
                );
                return;
            };
            let method = req_str_capped(body, "method", agents_core::forge::MAX_FORGE_ENUM_BYTES)
                .unwrap_or_else(|| "merge".to_string());
            let Some(delete_branch) = opt_bool_or_err(body, "deleteBranch", false, out, request_id)
            else {
                return;
            };
            forge_rpc(
                session,
                out,
                request_id,
                "forge.github.pull_request.merge",
                req_str_capped(body, "host", agents_core::forge::MAX_FORGE_HOST_BYTES),
                move |c| {
                    c.merge_pull_request(&repo, number, &method, delete_branch)?;
                    Ok(json!({ "merged": true, "number": number }))
                },
            )
            .await;
        }
        "forge.github.pull_request.checkout.request" => {
            // Checking out mutates a working tree: daemon-management.
            if !require_any(session, out, request_id, &[PERM_DAEMON_MANAGE]).await {
                return;
            }
            let (Some(repo), Some(number), Some(cwd)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
                req_str_capped(
                    body,
                    "cwd",
                    agents_core::forge::MAX_FORGE_CHECKOUT_CWD_BYTES,
                ),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.github.pull_request.checkout requires 'repo', 'number' and 'cwd'",
                );
                return;
            };
            forge_rpc(
                session,
                out,
                request_id,
                "forge.github.pull_request.checkout",
                req_str_capped(body, "host", agents_core::forge::MAX_FORGE_HOST_BYTES),
                move |c| {
                    c.checkout_pull_request(&repo, number, std::path::Path::new(&cwd))?;
                    Ok(json!({ "checkedOut": true, "number": number, "cwd": cwd }))
                },
            )
            .await;
        }
        "forge.gitlab.merge_request.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_READ]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitlab.merge_request requires 'repo' and 'number'",
                );
                return;
            };
            gitlab_rpc(
                session,
                out,
                request_id,
                "forge.gitlab.merge_request",
                move |c| {
                    let mr = c.merge_request(&repo, number)?;
                    Ok(json!({
                        "number": mr.iid, "title": mr.title, "state": mr.state,
                        "url": mr.web_url, "sourceBranch": mr.source_branch,
                        "targetBranch": mr.target_branch,
                    }))
                },
            )
            .await;
        }
        "forge.gitlab.merge_request.facts.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_READ]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitlab.merge_request.facts requires 'repo' and 'number'",
                );
                return;
            };
            gitlab_rpc(
                session,
                out,
                request_id,
                "forge.gitlab.merge_request.facts",
                move |c| Ok(json!({ "forgeSpecific": c.merge_request_facts(&repo, number)? })),
            )
            .await;
        }
        "forge.gitlab.issue.create.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_WRITE]).await {
                return;
            }
            let (Some(repo), Some(title)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                req_str_capped(body, "title", agents_core::forge::MAX_FORGE_TITLE_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitlab.issue.create requires 'repo' and 'title'",
                );
                return;
            };
            let text = req_str_capped(body, "body", agents_core::forge::MAX_FORGE_BODY_BYTES)
                .unwrap_or_default();
            gitlab_rpc(
                session,
                out,
                request_id,
                "forge.gitlab.issue.create",
                move |c| Ok(json!({ "url": c.create_issue(&repo, &title, &text)? })),
            )
            .await;
        }
        "forge.gitlab.merge_request.merge.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_MANAGE]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitlab.merge_request.merge requires 'repo' and 'number'",
                );
                return;
            };
            let Some(squash) = opt_bool_or_err(body, "squash", false, out, request_id) else {
                return;
            };
            let Some(delete_branch) = opt_bool_or_err(body, "deleteBranch", false, out, request_id)
            else {
                return;
            };
            gitlab_rpc(
                session,
                out,
                request_id,
                "forge.gitlab.merge_request.merge",
                move |c| {
                    c.merge_merge_request(&repo, number, squash, delete_branch)?;
                    Ok(json!({ "merged": true, "number": number }))
                },
            )
            .await;
        }
        "forge.gitlab.merge_request.checkout.request" => {
            // Checking out mutates a working tree: daemon-management.
            if !require_any(session, out, request_id, &[PERM_DAEMON_MANAGE]).await {
                return;
            }
            let (Some(repo), Some(number), Some(cwd)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
                req_str_capped(
                    body,
                    "cwd",
                    agents_core::forge::MAX_FORGE_CHECKOUT_CWD_BYTES,
                ),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitlab.merge_request.checkout requires 'repo', 'number' and 'cwd'",
                );
                return;
            };
            gitlab_rpc(
                session,
                out,
                request_id,
                "forge.gitlab.merge_request.checkout",
                move |c| {
                    c.checkout_merge_request(&repo, number, std::path::Path::new(&cwd))?;
                    Ok(json!({ "checkedOut": true, "number": number, "cwd": cwd }))
                },
            )
            .await;
        }
        "forge.gitea.pull_request.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_READ]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitea.pull_request requires 'repo' and 'number'",
                );
                return;
            };
            gitea_rpc(
                session,
                out,
                request_id,
                "forge.gitea.pull_request",
                move |c| {
                    let pr = c.pull_request(&repo, number)?;
                    Ok(json!({
                        "number": pr.index, "title": pr.title, "state": pr.state,
                        "url": pr.html_url, "headRefName": pr.head.name,
                        "baseRefName": pr.base.name,
                    }))
                },
            )
            .await;
        }
        "forge.gitea.pull_request.facts.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_READ]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitea.pull_request.facts requires 'repo' and 'number'",
                );
                return;
            };
            gitea_rpc(
                session,
                out,
                request_id,
                "forge.gitea.pull_request.facts",
                move |c| Ok(json!({ "forgeSpecific": c.pull_request_facts(&repo, number)? })),
            )
            .await;
        }
        "forge.gitea.issue.create.request" => {
            if !require_any(session, out, request_id, &[PERM_WORKSPACE_WRITE]).await {
                return;
            }
            let (Some(repo), Some(title)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                req_str_capped(body, "title", agents_core::forge::MAX_FORGE_TITLE_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitea.issue.create requires 'repo' and 'title'",
                );
                return;
            };
            let text = req_str_capped(body, "body", agents_core::forge::MAX_FORGE_BODY_BYTES)
                .unwrap_or_default();
            gitea_rpc(
                session,
                out,
                request_id,
                "forge.gitea.issue.create",
                move |c| Ok(json!({ "url": c.create_issue(&repo, &title, &text)? })),
            )
            .await;
        }
        "forge.gitea.pull_request.merge.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_MANAGE]).await {
                return;
            }
            let (Some(repo), Some(number)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitea.pull_request.merge requires 'repo' and 'number'",
                );
                return;
            };
            let style = req_str_capped(body, "method", agents_core::forge::MAX_FORGE_ENUM_BYTES)
                .unwrap_or_else(|| "merge".to_string());
            let Some(delete_branch) = opt_bool_or_err(body, "deleteBranch", false, out, request_id)
            else {
                return;
            };
            gitea_rpc(
                session,
                out,
                request_id,
                "forge.gitea.pull_request.merge",
                move |c| {
                    c.merge_pull_request(&repo, number, &style, delete_branch)?;
                    Ok(json!({ "merged": true, "number": number }))
                },
            )
            .await;
        }
        "forge.gitea.pull_request.checkout.request" => {
            // Checking out mutates a working tree: daemon-management.
            if !require_any(session, out, request_id, &[PERM_DAEMON_MANAGE]).await {
                return;
            }
            let (Some(repo), Some(number), Some(cwd)) = (
                req_str_capped(body, "repo", agents_core::forge::MAX_FORGE_REPO_BYTES),
                body.get("number").and_then(|v| v.as_u64()),
                req_str_capped(
                    body,
                    "cwd",
                    agents_core::forge::MAX_FORGE_CHECKOUT_CWD_BYTES,
                ),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "forge.gitea.pull_request.checkout requires 'repo', 'number' and 'cwd'",
                );
                return;
            };
            gitea_rpc(
                session,
                out,
                request_id,
                "forge.gitea.pull_request.checkout",
                move |c| {
                    c.checkout_pull_request(&repo, number, std::path::Path::new(&cwd))?;
                    Ok(json!({ "checkedOut": true, "number": number, "cwd": cwd }))
                },
            )
            .await;
        }
        "plugin.list.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_READ]).await {
                return;
            }
            // Rows charged one at a time (BoundedRows) over
            // borrowed info views: each view is measured
            // against the remaining budget before any
            // PluginInfo/Value materialization, so parallel
            // daemon.read callers cannot clone all
            // declarations uncharged or build a tree for a
            // row that cannot fit.
            let mut rows = BoundedRows::new(
                out,
                ctx.global_inbound.clone(),
                "plugin.list",
                request_id,
                "plugins",
            );
            let mut outcome = RowPush::Accepted;
            ctx.plugins
                .visit_info_views(|view| {
                    outcome = rows.push_serialized(view);
                    outcome == RowPush::Accepted
                })
                .await;
            settle_bounded_rows(rows, outcome, out, "plugin.list", request_id, "plugins");
        }
        "plugin.logs.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_READ]).await {
                return;
            }
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.logs requires 'pluginId'",
                );
                return;
            };
            match ctx.plugins.logs(&plugin_id).await {
                Ok(lines) => send(
                    out,
                    rpc_response(
                        "plugin.logs",
                        request_id,
                        json!({ "pluginId": plugin_id, "lines": lines }),
                    ),
                ),
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.tool.call.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let (Some(plugin_id), Some(tool)) = (
                req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "tool", MAX_RPC_ID_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.tool.call requires 'pluginId' and 'tool'",
                );
                return;
            };
            // Borrowed cap check before cloning arguments
            // out of the body (same errors the plugin layer
            // produces): object, 256 KiB serialized, and a
            // retained bound so a node-dense value under the
            // serialized cap cannot pin many times it.
            let arguments_ref = body.get("arguments").unwrap_or(&Value::Null);
            if !arguments_ref.is_object() {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "tool arguments must be a JSON object",
                );
                return;
            }
            if over_clone_caps(
                arguments_ref,
                agents_plugins::MAX_PLUGIN_TOOL_ARGUMENTS_BYTES,
                4 * 1024 * 1024,
            ) {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "tool arguments must be an object of at most 256 KiB",
                );
                return;
            }
            let arguments = arguments_ref.clone();
            match ctx
                .plugins
                .call_tool_gated(
                    &plugin_id,
                    &tool,
                    arguments,
                    &caller.permissions,
                    Some(caller.epoch),
                )
                .await
            {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "plugin.tool.call",
                        request_id,
                        json!({ "pluginId": plugin_id, "tool": tool, "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.settings.get.request" => {
            // Settings may hold operator secrets (docs/plugins.md);
            // viewer/daemon.read must not read them.
            if !require_any(session, out, request_id, &[PERM_DAEMON_MANAGE]).await {
                return;
            }
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.settings.get requires 'pluginId'",
                );
                return;
            };
            match ctx.plugins.settings(&plugin_id).await {
                Ok(settings) => send(
                    out,
                    rpc_response(
                        "plugin.settings.get",
                        request_id,
                        json!({ "pluginId": plugin_id, "settings": settings }),
                    ),
                ),
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.settings.set.request" => {
            // Epoch captured atomically with the grant check
            // and rechecked inside the settings write
            // closure: eviction/attenuation while the write
            // queues on the blocking pool replaces nothing.
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.settings.set requires 'pluginId'",
                );
                return;
            };
            let settings_ref = body.get("settings").unwrap_or(&Value::Null);
            if !settings_ref.is_object() {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "settings must be a JSON object",
                );
                return;
            }
            if over_clone_caps(
                settings_ref,
                agents_plugins::MAX_PLUGIN_SETTINGS_BYTES,
                1024 * 1024,
            ) {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    &format!(
                        "settings exceed {} byte limit",
                        agents_plugins::MAX_PLUGIN_SETTINGS_BYTES
                    ),
                );
                return;
            }
            let settings = settings_ref.clone();
            match ctx
                .plugins
                .set_settings_gated(&plugin_id, settings, Some(epoch))
                .await
            {
                Ok(settings) => send(
                    out,
                    rpc_response(
                        "plugin.settings.set",
                        request_id,
                        json!({ "pluginId": plugin_id, "settings": settings }),
                    ),
                ),
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.usage.check.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_READ]).await
            else {
                return;
            };
            let (Some(plugin_id), Some(source_id)) = (
                req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "sourceId", MAX_RPC_ID_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.usage.check requires 'pluginId' and 'sourceId'",
                );
                return;
            };
            match ctx
                .plugins
                .check_usage_gated(
                    &plugin_id,
                    &source_id,
                    &caller.permissions,
                    Some(caller.epoch),
                )
                .await
            {
                Ok(report) => send(
                    out,
                    rpc_response(
                        "plugin.usage.check",
                        request_id,
                        json!({ "report": report }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "usage.list_reports.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_READ]).await
            else {
                return;
            };
            // Finite stream (docs/rpc-namespacing.md): one
            // `.update` per settled report, then a terminal
            // `.response` with `error: null`. An empty successful
            // stream is an empty list; per-source failures arrive
            // as error entries inside their update.
            for report in ctx
                .plugins
                .list_usage_reports_gated(&caller.permissions, Some(caller.epoch))
                .await
            {
                send(
                    out,
                    json!({
                        "type": "usage.list_reports.update",
                        "requestId": request_id,
                        "payload": { "report": report, "requestId": request_id },
                    }),
                );
            }
            send(
                out,
                rpc_response(
                    "usage.list_reports",
                    request_id,
                    json!({ "error": Value::Null }),
                ),
            );
        }
        "plugin.tunnel.status.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_READ]).await
            else {
                return;
            };
            let (Some(plugin_id), Some(provider_id)) = (
                req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "providerId", MAX_RPC_ID_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.tunnel.status requires 'pluginId' and 'providerId'",
                );
                return;
            };
            match ctx
                .plugins
                .tunnel_status_gated(
                    &plugin_id,
                    &provider_id,
                    &caller.permissions,
                    Some(caller.epoch),
                )
                .await
            {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "plugin.tunnel.status",
                        request_id,
                        json!({ "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.tunnel.open.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let (Some(plugin_id), Some(provider_id)) = (
                req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "providerId", MAX_RPC_ID_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.tunnel.open requires 'pluginId', 'providerId' and 'target'",
                );
                return;
            };
            // Validate/sanitize on the borrowed target:
            // a huge extra field is refused with the same
            // error without being cloned; only the small
            // sanitized target is owned from here.
            let target = match agents_plugins::PluginManager::validate_tunnel_target(
                &plugin_id,
                body.get("target").unwrap_or(&Value::Null),
            ) {
                Ok(target) => target,
                Err(e) => {
                    plugin_rpc_error(out, request_id, "plugin_error", &e);
                    return;
                }
            };
            match ctx
                .plugins
                .tunnel_open_gated(
                    &plugin_id,
                    &provider_id,
                    target,
                    &caller.permissions,
                    Some(caller.epoch),
                )
                .await
            {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "plugin.tunnel.open",
                        request_id,
                        json!({ "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.tunnel.close.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let (Some(plugin_id), Some(provider_id), Some(exposure_id)) = (
                req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "providerId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "exposureId", MAX_RPC_ID_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.tunnel.close requires 'pluginId', 'providerId' and 'exposureId'",
                );
                return;
            };
            match ctx
                .plugins
                .tunnel_close_gated(
                    &plugin_id,
                    &provider_id,
                    &exposure_id,
                    &caller.permissions,
                    Some(caller.epoch),
                )
                .await
            {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "plugin.tunnel.close",
                        request_id,
                        json!({ "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.provider.status.request" | "plugin.provider.catalog.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_READ]).await
            else {
                return;
            };
            let is_status = msg_type == "plugin.provider.status.request";
            let (Some(plugin_id), Some(provider_id)) = (
                req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "providerId", MAX_RPC_ID_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.provider status/catalog requires 'pluginId' and 'providerId'",
                );
                return;
            };
            let result = if is_status {
                ctx.plugins
                    .provider_status_gated(
                        &plugin_id,
                        &provider_id,
                        &caller.permissions,
                        Some(caller.epoch),
                    )
                    .await
            } else {
                ctx.plugins
                    .provider_catalog_gated(
                        &plugin_id,
                        &provider_id,
                        &caller.permissions,
                        Some(caller.epoch),
                    )
                    .await
            };
            match result {
                Ok(result) => send(
                    out,
                    rpc_response(
                        if is_status {
                            "plugin.provider.status"
                        } else {
                            "plugin.provider.catalog"
                        },
                        request_id,
                        json!({ "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.provider.session.run.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let (Some(plugin_id), Some(provider_id)) = (
                req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES),
                req_str_capped(body, "providerId", MAX_RPC_ID_BYTES),
            ) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.provider.session.run requires 'pluginId', 'providerId' and 'request'",
                );
                return;
            };
            let request_ref = body.get("request").unwrap_or(&Value::Null);
            if let Err(e) = agents_plugins::PluginManager::validate_provider_session_request(
                &plugin_id,
                request_ref,
            ) {
                plugin_rpc_error(out, request_id, "plugin_error", &e);
                return;
            }
            if over_clone_caps(
                request_ref,
                agents_plugins::MAX_PLUGIN_PROVIDER_SESSION_REQUEST_BYTES,
                4 * 1024 * 1024,
            ) {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "provider session request must be an object of at most 256 KiB",
                );
                return;
            }
            let request = request_ref.clone();
            match ctx
                .plugins
                .provider_session_run_gated(
                    &plugin_id,
                    &provider_id,
                    request,
                    &caller.permissions,
                    Some(caller.epoch),
                )
                .await
            {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "plugin.provider.session.run",
                        request_id,
                        json!({ "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.worktree.create.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.worktree.create requires 'pluginId' and 'request'",
                );
                return;
            };
            let request_ref = body.get("request").unwrap_or(&Value::Null);
            if !request_ref.is_object()
                || over_clone_caps(
                    request_ref,
                    agents_plugins::MAX_PLUGIN_WORKTREE_REQUEST_BYTES,
                    1024 * 1024,
                )
            {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "worktree request must be an object of at most 64 KiB",
                );
                return;
            }
            let request = request_ref.clone();
            match ctx
                .plugins
                .worktree_create_gated(&plugin_id, request, &caller.permissions, Some(caller.epoch))
                .await
            {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "plugin.worktree.create",
                        request_id,
                        json!({ "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.worktree.remove.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.worktree.remove requires 'pluginId' and 'request'",
                );
                return;
            };
            let request_ref = body.get("request").unwrap_or(&Value::Null);
            if !request_ref.is_object()
                || over_clone_caps(
                    request_ref,
                    agents_plugins::MAX_PLUGIN_WORKTREE_REQUEST_BYTES,
                    1024 * 1024,
                )
            {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "worktree request must be an object of at most 64 KiB",
                );
                return;
            }
            let request = request_ref.clone();
            match ctx
                .plugins
                .worktree_remove_gated(&plugin_id, request, &caller.permissions, Some(caller.epoch))
                .await
            {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "plugin.worktree.remove",
                        request_id,
                        json!({ "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.worktree.restore.request" => {
            let Some(caller) =
                capture_caller_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.worktree.restore requires 'pluginId' and 'request'",
                );
                return;
            };
            let request_ref = body.get("request").unwrap_or(&Value::Null);
            if !request_ref.is_object()
                || over_clone_caps(
                    request_ref,
                    agents_plugins::MAX_PLUGIN_WORKTREE_REQUEST_BYTES,
                    1024 * 1024,
                )
            {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "worktree request must be an object of at most 64 KiB",
                );
                return;
            }
            let request = request_ref.clone();
            match ctx
                .plugins
                .worktree_restore_gated(
                    &plugin_id,
                    request,
                    &caller.permissions,
                    Some(caller.epoch),
                )
                .await
            {
                Ok(result) => send(
                    out,
                    rpc_response(
                        "plugin.worktree.restore",
                        request_id,
                        json!({ "result": result }),
                    ),
                ),
                Err(agents_plugins::PluginError::PermissionDenied { message, .. }) => {
                    err(out, request_id, "permission_denied", &message)
                }
                Err(e) => plugin_rpc_error(out, request_id, "plugin_error", &e),
            }
        }
        "plugin.stop.request" => {
            // Epoch snapshot captured atomically with the
            // daemon.manage grant check, like
            // `plugin.restart`: the stop queues on the
            // plugin's lifecycle lock, so eviction/attenuation
            // landing in that window must refuse the stop
            // instead of stopping the plugin under revoked
            // authority.
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.stop requires 'pluginId'",
                );
                return;
            };
            // Detached gated unit: aborting this handler
            // before the stop claims (still queued on the
            // lifecycle lock) cancels it with the generation
            // untouched; aborting after the claim lets the
            // terminal stop finish instead of stranding the
            // plugin terminal yet still running with a live
            // child (the shutdown stores `terminal` before
            // awaiting the `inner` lock).
            let stop_ctx = ctx.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                stop_ctx.plugins.stop_gated(&plugin_id, Some(guard)).await
            })
            .await;
            match outcome {
                Ok(Ok(info)) => send(
                    out,
                    rpc_response(
                        "plugin.stop",
                        request_id,
                        json!({ "plugin": serde_json::to_value(info).unwrap_or_default() }),
                    ),
                ),
                Ok(Err(e)) => plugin_rpc_error(out, request_id, "plugin_error", &e),
                Err(join_error) => err(
                    out,
                    request_id,
                    "plugin_error",
                    &format!("plugin.stop task failed: {join_error}"),
                ),
            }
        }
        "plugin.restart.request" => {
            // Epoch snapshot captured atomically with the
            // daemon.manage grant check, like `plugin.reload`:
            // the restart queues on the plugin's lifecycle
            // lock and its initialize can take the plugin's
            // full startup time, so eviction/attenuation
            // landing in either window must refuse the spawn
            // instead of completing under revoked authority.
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.restart requires 'pluginId'",
                );
                return;
            };
            // Detached gated unit: aborting this handler
            // before the restart claims (still queued on the
            // lifecycle lock) cancels it with the old
            // generation untouched; aborting after the claim
            // lets it finish or roll back at the next epoch
            // recheck instead of stranding a half-restarted
            // plugin.
            let restart_ctx = ctx.clone();
            let outcome = run_detached_gated(epoch, move |guard| async move {
                restart_ctx
                    .plugins
                    .restart_gated(&plugin_id, Some(guard))
                    .await
            })
            .await;
            match outcome {
                Ok(Ok(info)) => send(
                    out,
                    rpc_response(
                        "plugin.restart",
                        request_id,
                        json!({ "plugin": serde_json::to_value(info).unwrap_or_default() }),
                    ),
                ),
                Ok(Err(e)) => plugin_rpc_error(out, request_id, "plugin_error", &e),
                Err(join_error) => err(
                    out,
                    request_id,
                    "plugin_error",
                    &format!("plugin.restart task failed: {join_error}"),
                ),
            }
        }

        "plugin.reload.request" => {
            // Epoch snapshot captured atomically with the
            // daemon.manage grant check: the resolve can spend
            // minutes in git clone/fetch and the replace queues
            // per plugin, so eviction/attenuation landing in
            // either window must refuse the spawn instead of
            // completing under revoked authority.
            let Some(epoch) =
                capture_epoch_snapshot(session, out, request_id, &[PERM_DAEMON_MANAGE]).await
            else {
                return;
            };
            let Some(plugin_id) = req_str_capped(body, "pluginId", MAX_RPC_ID_BYTES) else {
                err(
                    out,
                    request_id,
                    "invalid_request",
                    "plugin.reload requires 'pluginId'",
                );
                return;
            };
            // Reload-one: re-read config, refuse disabled /
            // missing / pluginsEnabled=false / typo'd entries,
            // resolve the source off-executor (git clone/fetch),
            // re-read config and require the entry unchanged,
            // then replace the registration preserving logs.
            // The resolve + replace run as one detached gated
            // unit (`plugin_reload_gated`): aborting this
            // handler before the replace claim cancels the git
            // resolve (group-kill) and the gate refuses the
            // replace; aborting after the claim lets the unit
            // finish or roll back at the next epoch recheck.
            let mut config = match ctx.core.load_daemon_config_async().await {
                Ok(config) => config,
                Err(e) => {
                    err(
                        out,
                        request_id,
                        core_error_code(&e, "plugin_error"),
                        &e.to_string(),
                    );
                    return;
                }
            };
            let entry = match validate_plugin_reload_config(&mut config, &plugin_id, None) {
                Ok(entry) => entry,
                Err((code, message)) => {
                    err(out, request_id, code, &message);
                    return;
                }
            };
            let Some(permits) = plugin_reload_slots(session).await else {
                err(
                    out,
                    request_id,
                    "resource_limit",
                    "too many concurrent plugin reloads",
                );
                return;
            };
            // Handler-side cancel guard: dropping this future
            // (disconnect, eviction, attenuation abort) cancels
            // the token the blocking resolve captured, so the
            // git process group is killed and reaped instead
            // of running detached to its 300s budget. Disarmed
            // once the detached unit settles normally.
            let cancel = agents_core::subprocess::CancelToken::new();
            let mut cancel_guard = agents_core::subprocess::CancelOnDrop::new(cancel.clone());
            let reload_ctx = ctx.clone();
            let outcome = run_detached_gated(epoch, move |guard| {
                plugin_reload_gated(reload_ctx, plugin_id, entry, guard, cancel, permits)
            })
            .await;
            cancel_guard.disarm();
            match outcome {
                Ok(Ok(info)) => send(
                    out,
                    rpc_response(
                        "plugin.reload",
                        request_id,
                        json!({ "plugin": serde_json::to_value(info).unwrap_or_default() }),
                    ),
                ),
                Ok(Err((code, message))) => err(out, request_id, code, &message),
                Err(join_error) => err(
                    out,
                    request_id,
                    "plugin_error",
                    &format!("plugin.reload task failed: {join_error}"),
                ),
            }
        }
        "server.info.request" => {
            if !require_any(session, out, request_id, &[PERM_DAEMON_READ]).await {
                return;
            }
            let password_configured = ctx.auth.password_configured();
            let payload = {
                let s = session.lock().await;
                session_server_info(ctx, &s, password_configured)
            };
            send(out, rpc_response("server.info", request_id, payload));
        }
        other => {
            err(
                out,
                request_id,
                "unknown_rpc",
                &format!("unknown message type '{}'", echo_id_capped(other)),
            );
        }
    }
}

#[cfg(test)]
mod bounds_tests {
    use super::*;

    #[test]
    fn req_metadata_serialized_cap_boundary() {
        // `{"k":""}` is 8 serialized bytes: exactly 64 KiB
        // passes, one byte over refuses, huge refuses.
        let at_cap = json!({ "metadata": { "k": "x".repeat(64 * 1024 - 8) } });
        let metadata = req_metadata(&at_cap).expect("at-cap metadata passes");
        assert_eq!(metadata["k"].as_str().unwrap().len(), 64 * 1024 - 8);
        let over_cap = json!({ "metadata": { "k": "x".repeat(64 * 1024 - 7) } });
        assert!(req_metadata(&over_cap).is_none(), "over-cap refused");
        let huge = json!({ "metadata": { "k": "x".repeat(8 * 1024 * 1024) } });
        assert!(req_metadata(&huge).is_none(), "huge refused");
        assert!(req_metadata(&json!({})).is_none(), "missing refused");
        assert!(
            req_metadata(&json!({ "metadata": "nope" })).is_none(),
            "non-object refused"
        );
        assert_eq!(
            req_metadata(&json!({ "metadata": {} })).unwrap().len(),
            0,
            "empty object passes"
        );
    }

    #[test]
    fn session_state_debug_redacts_pending_bearer() {
        // Planted assembled fake: the value must not appear in
        // Debug output, including through a nested virtual
        // channel's session.
        let fake = ["fake", "bearer", "value", "12345"].join("-");
        let channel = Out::channel(1 << 20);
        let mut session = SessionState {
            pending_bearer: Some(fake.clone()),
            ..Default::default()
        };
        session.channels.insert(
            "chan-1".to_string(),
            VirtualChannel {
                session: Arc::new(Mutex::new(SessionState {
                    pending_bearer: Some(fake.clone()),
                    ..Default::default()
                })),
                registry_id: Uuid::new_v4(),
                out: channel.out,
            },
        );
        let debug = format!("{session:?}");
        assert!(
            !debug.contains(&fake),
            "pending_bearer leaked into Debug: {debug}"
        );
        assert!(
            debug.contains("<redacted>"),
            "redaction marker missing: {debug}"
        );
    }

    #[test]
    fn bearer_credential_step_only_invalid_credential_falls_back() {
        use crate::auth::AuthError;
        assert!(matches!(
            bearer_credential_step(Some(Ok(owner_identity("credential")))),
            BearerCredentialStep::Admit(_)
        ));
        assert!(matches!(
            bearer_credential_step(Some(Err(AuthError::InvalidCredential))),
            BearerCredentialStep::PasswordFallback
        ));
        // Store/join (Io) and any other auth error reject:
        // no password fallback, so no password-limiter record.
        for err in [
            AuthError::Io(std::io::Error::other("store boom")),
            AuthError::Io(std::io::Error::other("credential auth task failed")),
            AuthError::InvitationUsed,
            AuthError::NotFound,
        ] {
            assert!(
                matches!(
                    bearer_credential_step(Some(Err(err))),
                    BearerCredentialStep::Reject
                ),
                "non-invalid-credential error must reject"
            );
        }
        assert!(matches!(
            bearer_credential_step(None),
            BearerCredentialStep::Throttled
        ));
    }

    #[tokio::test]
    async fn bearer_fallback_only_on_invalid_credential_end_to_end() {
        fn make_ctx(home: &std::path::Path, auth: Arc<AuthManager>) -> RpcContext {
            let hosts = Arc::new(agents_core::HostRegistry::new(home));
            RpcContext {
                core: AgentsCore::new(agents_core::CoreConfig::new(home.to_path_buf())),
                server_id: "srv-test".to_string(),
                hostname: "host-test".to_string(),
                auth,
                auth_required: true,
                registry: Arc::new(Mutex::new(HashMap::new())),
                plugins: Arc::new(agents_plugins::PluginManager::new(
                    None,
                    Some(home.to_path_buf()),
                )),
                skills: Arc::new(agents_core::SkillsController::new(
                    home.to_path_buf(),
                    home,
                    &home.join("skills-source"),
                )),
                host_links: Arc::new(crate::host_link::HostLinkManager::new(
                    hosts.clone(),
                    "srv-test".to_string(),
                )),
                hosts,
                forge_poll_budget: Arc::new(std::sync::Mutex::new(
                    agents_core::forge_github::PollBudget::default(),
                )),
                config_update_lock: Arc::new(Mutex::new(())),
                eviction_lock: Arc::new(Mutex::new(())),
                global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
                global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
                global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
                #[cfg(test)]
                commit_counters: Default::default(),
            }
        }
        // Assembled fake, shaped `id.secret` so the credential
        // attempt reaches the store, and also the env
        // password: any erroneous password fallback admits
        // and records a success (clearing seeded failures).
        let token = format!(
            "{}.{}",
            ["fake", "id"].join("-"),
            ["fake", "secret"].join("-")
        );
        async fn bearer_hello(
            ctx: &RpcContext,
            token: &str,
        ) -> (Arc<Mutex<SessionState>>, OutChannel) {
            let session = Arc::new(Mutex::new(SessionState {
                pending_bearer: Some(token.to_string()),
                ..Default::default()
            }));
            let channel = Out::channel(1 << 20);
            handle_inbound(
                ctx,
                &session,
                &channel.out,
                &json!({ "type": "hello", "clientId": "bearer" }).to_string(),
            )
            .await;
            (session, channel)
        }
        fn queued_close(channel: &mut OutChannel) -> Option<u16> {
            let mut close = None;
            while let Ok(frame) = channel.rx.try_recv() {
                if let Outbound::Close(code, _) = frame {
                    close = Some(code);
                }
            }
            close
        }

        // InvalidCredential: falls back to the password and
        // admits, recording the password success.
        {
            let home = tempfile::tempdir().unwrap();
            let auth = Arc::new(AuthManager::new(
                home.path().to_path_buf(),
                Some(token.clone()),
            ));
            auth.password_limiter.record_failure();
            let ctx = make_ctx(home.path(), auth.clone());
            let (session, _channel) = bearer_hello(&ctx, &token).await;
            let s = session.lock().await;
            assert!(s.authenticated, "bearer password fallback admits");
            assert_eq!(s.auth_kind.as_deref(), Some("password"));
            drop(s);
            assert_eq!(auth.password_limiter.consecutive_failures(), 0);
        }

        // Throttled credential attempt (no slot): THROTTLED
        // close, no admission, no password record — the
        // seeded failure survives untouched.
        {
            let home = tempfile::tempdir().unwrap();
            let auth = Arc::new(AuthManager::new(
                home.path().to_path_buf(),
                Some(token.clone()),
            ));
            auth.password_limiter.record_failure();
            let ctx = make_ctx(home.path(), auth.clone());
            let mut permits = Vec::new();
            while let Ok(permit) = auth.credential_slots.clone().try_acquire_owned() {
                permits.push(permit);
            }
            assert!(!permits.is_empty());
            let (session, mut channel) = bearer_hello(&ctx, &token).await;
            assert!(
                !session.lock().await.authenticated,
                "throttled bearer must not fall back to password"
            );
            assert_eq!(queued_close(&mut channel), Some(close_code::THROTTLED));
            assert_eq!(
                auth.password_limiter.consecutive_failures(),
                1,
                "no password attempt recorded"
            );
            drop(permits);
        }

        // Store error (corrupt auth store): rejects, no
        // admission, no password record.
        {
            let home = tempfile::tempdir().unwrap();
            let auth = Arc::new(AuthManager::new(
                home.path().to_path_buf(),
                Some(token.clone()),
            ));
            std::fs::write(auth.store_path(), "{not json").unwrap();
            auth.password_limiter.record_failure();
            let ctx = make_ctx(home.path(), auth.clone());
            let (session, mut channel) = bearer_hello(&ctx, &token).await;
            assert!(
                !session.lock().await.authenticated,
                "store-error bearer must not fall back to password"
            );
            assert_eq!(queued_close(&mut channel), Some(close_code::AUTH_FAILED));
            assert_eq!(
                auth.password_limiter.consecutive_failures(),
                1,
                "no password attempt recorded"
            );
        }
    }

    #[test]
    fn req_str_capped_id_and_provider_boundaries() {
        // Id fields cap borrowed at 256 bytes: at-cap
        // clones, over-cap reads as missing (the caller's
        // requires-error), wrong type/missing stay missing.
        for field in [
            "agentId",
            "workspaceId",
            "scheduleId",
            "registrationId",
            "messageId",
            "pluginId",
        ] {
            let at_cap = json!({ field: "x".repeat(MAX_RPC_ID_BYTES) });
            assert_eq!(
                req_str_capped(&at_cap, field, MAX_RPC_ID_BYTES).map(|v| v.len()),
                Some(MAX_RPC_ID_BYTES),
                "{field} at cap"
            );
            let over = json!({ field: "x".repeat(MAX_RPC_ID_BYTES + 1) });
            assert_eq!(
                req_str_capped(&over, field, MAX_RPC_ID_BYTES),
                None,
                "{field} over cap"
            );
        }
        assert_eq!(MAX_RPC_ID_BYTES, 256);
        // Provider ids keep the core 8 KiB bound.
        let cap = agents_core::MAX_PROVIDER_ID_BYTES;
        assert_eq!(cap, 8 * 1024);
        let at_cap = json!({ "provider": "x".repeat(cap) });
        assert_eq!(
            req_str_capped(&at_cap, "provider", cap).map(|v| v.len()),
            Some(cap)
        );
        let over = json!({ "provider": "x".repeat(cap + 1) });
        assert_eq!(req_str_capped(&over, "provider", cap), None);
        assert_eq!(
            req_str_capped(&json!({ "agentId": 42 }), "agentId", 256),
            None
        );
        assert_eq!(req_str_capped(&json!({}), "agentId", 256), None);
    }

    #[test]
    fn forge_checkout_cwd_gate_all_providers() {
        let providers = [
            "forge.github.pull_request.checkout.request",
            "forge.gitlab.merge_request.checkout.request",
            "forge.gitea.pull_request.checkout.request",
        ];
        for msg_type in providers {
            // Valid, at-cap, and missing (handler's
            // requires-error) pass the gate.
            assert!(
                forge_checkout_cwd_gate(msg_type, &json!({ "cwd": "/tmp/checkout" })).is_ok(),
                "{msg_type}"
            );
            assert!(
                forge_checkout_cwd_gate(msg_type, &json!({ "cwd": "x".repeat(4096) })).is_ok(),
                "{msg_type}"
            );
            assert!(
                forge_checkout_cwd_gate(msg_type, &json!({})).is_ok(),
                "{msg_type}"
            );
            // Wrong type, empty, over cap, and NUL refuse,
            // without echoing the value.
            for cwd in [
                json!(123),
                json!(null),
                json!(["/tmp"]),
                json!(""),
                json!("x".repeat(4097)),
                json!("/tmp/a\0b"),
            ] {
                let err = forge_checkout_cwd_gate(msg_type, &json!({ "cwd": cwd })).unwrap_err();
                assert!(err.contains("cwd"), "{msg_type}: {err}");
                assert!(err.len() < 160, "{msg_type}: error unbounded: {err}");
                assert!(
                    !err.contains(&"x".repeat(100)),
                    "{msg_type}: cwd echoed: {err}"
                );
            }
        }
        // Non-checkout forge RPCs do not consume `cwd`: it
        // stays an ignored extra field there.
        assert!(forge_checkout_cwd_gate(
            "forge.github.pull_request.request",
            &json!({ "cwd": 123 })
        )
        .is_ok());
    }

    #[test]
    fn forge_rpc_gate_borrowed_caps_and_precedence() {
        // Oversize values refuse at the gate with the
        // field's cap error and no echo; validation order
        // is unchanged (title/body caps before repo/host).
        let msg = "forge.github.issue.create.request";
        let over_title = "t".repeat(agents_core::forge::MAX_FORGE_TITLE_BYTES + 1);
        let err = forge_rpc_gate(msg, &json!({ "repo": "not a repo!", "title": over_title }))
            .unwrap_err();
        assert!(err.contains("title"), "{err}");
        assert!(!err.contains(&"t".repeat(100)), "title echoed: {err}");
        let at_cap = "t".repeat(agents_core::forge::MAX_FORGE_TITLE_BYTES);
        assert!(forge_rpc_gate(msg, &json!({ "repo": "owner/repo", "title": at_cap })).is_ok());
        let over_body = "b".repeat(agents_core::forge::MAX_FORGE_BODY_BYTES + 1);
        let err = forge_rpc_gate(
            msg,
            &json!({ "repo": "owner/repo", "title": "ok", "body": over_body }),
        )
        .unwrap_err();
        assert!(err.contains("body"), "{err}");
        let over_host = "h".repeat(agents_core::forge::MAX_FORGE_HOST_BYTES + 1);
        let err = forge_rpc_gate(
            "forge.github.pull_request.request",
            &json!({ "repo": "owner/repo", "number": 1, "host": over_host }),
        )
        .unwrap_err();
        assert!(err.contains("host"), "{err}");
        assert!(!err.contains(&"h".repeat(100)), "host echoed: {err}");
        let over_method = "m".repeat(agents_core::forge::MAX_FORGE_ENUM_BYTES + 1);
        let err = forge_rpc_gate(
            "forge.github.pull_request.merge.request",
            &json!({ "repo": "owner/repo", "number": 1, "method": over_method }),
        )
        .unwrap_err();
        assert!(err.contains("method"), "{err}");
    }

    #[test]
    fn forge_rpc_gate_null_optional_fields_are_absent() {
        // Every optional forge field as explicit null passes
        // the gate exactly as if omitted (handlers then apply
        // their absent defaults / requires-errors), on each
        // provider surface that consumes it.
        for msg_type in [
            "forge.github.pull_request.merge.request",
            "forge.gitlab.merge_request.merge.request",
            "forge.gitea.pull_request.merge.request",
            "forge.github.issue.create.request",
            "forge.github.issue.close.request",
        ] {
            assert!(
                forge_rpc_gate(
                    msg_type,
                    &json!({
                        "repo": "owner/repo",
                        "number": 1,
                        "state": null,
                        "host": null,
                        "method": null,
                        "title": null,
                        "body": null,
                        "comment": null,
                        "deleteBranch": null,
                        "squash": null,
                    }),
                )
                .is_ok(),
                "{msg_type}"
            );
        }
        // Wrong-typed (non-null) optionals still refuse, a
        // supplied `state` still refuses, and required `repo`
        // stays strict.
        for (field, value) in [
            ("host", json!(123)),
            ("method", json!(123)),
            ("title", json!(123)),
            ("body", json!(123)),
            ("comment", json!(123)),
            ("deleteBranch", json!("yes")),
            ("squash", json!(1)),
            ("state", json!("open")),
            ("repo", json!(null)),
        ] {
            let mut body = json!({ "repo": "owner/repo", "number": 1 });
            body[field] = value;
            let err = forge_rpc_gate("forge.github.pull_request.merge.request", &body).unwrap_err();
            assert!(err.contains(field), "{field}: {err}");
        }
        // Non-forge RPCs are untouched by the gate.
        assert!(forge_rpc_gate("ping", &json!({ "host": 123 })).is_ok());
    }

    #[test]
    fn plugin_error_code_keeps_timeout_taxonomy() {
        use agents_plugins::PluginError;
        // A plugin deadline is the typed `timeout` code on
        // every plugin RPC — including the worktree-manager
        // path whose generic fallback is
        // `workspace_create_failed` — so a routed CLI call
        // exits 124 like the local one, never `plugin_error`/1.
        for fallback in ["plugin_error", "workspace_create_failed"] {
            assert_eq!(
                plugin_error_code(
                    &PluginError::Timeout {
                        plugin: "p".into(),
                        millis: 30_000,
                    },
                    fallback,
                ),
                "timeout",
                "{fallback}"
            );
        }
        assert_eq!(
            plugin_error_code(&PluginError::NotFound("p".into()), "plugin_error"),
            "plugin_not_found"
        );
        assert_eq!(
            plugin_error_code(&PluginError::Disabled("p".into()), "plugin_error"),
            "plugins_disabled"
        );
        assert_eq!(
            plugin_error_code(
                &PluginError::PermissionDenied {
                    plugin: "p".into(),
                    message: "no".into(),
                },
                "plugin_error",
            ),
            "permission_denied"
        );
        assert_eq!(
            plugin_error_code(
                &PluginError::Rpc {
                    plugin: "p".into(),
                    code: -32602,
                    message: "bad params".into(),
                },
                "plugin_error",
            ),
            "invalid_request"
        );
        assert_eq!(
            plugin_error_code(
                &PluginError::Io {
                    plugin: "p".into(),
                    message: "boom".into(),
                },
                "plugin_error",
            ),
            "plugin_error"
        );
    }

    #[test]
    fn strict_optional_getters_reject_wrong_types() {
        // Absent/null = not provided; wrong type = error sent,
        // never a silent default that widens/changes behavior.
        let channel = Out::channel(1 << 20);
        let out = channel.out;
        assert_eq!(
            opt_str_or_err(&json!({}), "agentId", &out, None),
            Some(None)
        );
        assert_eq!(
            opt_str_or_err(&json!({ "agentId": null }), "agentId", &out, None),
            Some(None)
        );
        assert_eq!(
            opt_str_or_err(&json!({ "agentId": "a1" }), "agentId", &out, None),
            Some(Some("a1".to_string()))
        );
        // The subscribe-to-all widening: numeric agentId errors.
        assert_eq!(
            opt_str_or_err(&json!({ "agentId": 123 }), "agentId", &out, None),
            None
        );
        assert_eq!(
            opt_bool_or_err(&json!({ "confirm": "yes" }), "confirm", false, &out, None),
            None
        );
        assert_eq!(
            opt_bool_or_err(&json!({ "confirm": true }), "confirm", false, &out, None),
            Some(true)
        );
        assert_eq!(
            opt_bool_option_or_err(&json!({ "enabled": 1 }), "enabled", &out, None),
            None
        );
        assert_eq!(
            opt_u64_or_err(&json!({ "limit": "10" }), "limit", 50, &out, None),
            None
        );
        assert_eq!(
            opt_u64_or_err(&json!({ "limit": -1 }), "limit", 50, &out, None),
            None
        );
        assert_eq!(
            opt_u64_or_err(&json!({ "limit": 10 }), "limit", 50, &out, None),
            Some(10)
        );
    }

    #[test]
    fn send_bounds_serialization_by_remaining_budget() {
        // A reply larger than the remaining budget trips
        // overflow without queueing (and without the writer
        // ever holding more than the capacity); a reply that
        // fits queues normally.
        let mut channel = Out::channel(1024);
        send(&channel.out, json!({ "ok": true }));
        match channel.rx.try_recv() {
            Ok(Outbound::Text(text)) => assert_eq!(&*text, "{\"ok\":true}"),
            other => panic!("expected queued text, got {other:?}"),
        }
        channel.out.release(MIN_OUTBOUND_FRAME_BYTES);
        send(&channel.out, json!({ "blob": "x".repeat(64 * 1024) }));
        assert!(
            channel.rx.try_recv().is_err(),
            "oversize reply must not queue"
        );
        assert_eq!(channel.out.queued_bytes(), 0);
        assert!(
            *channel.overflow_rx.borrow(),
            "oversize reply trips overflow like an over-budget send"
        );
        // Once overflowed, later sends refuse without work.
        send(&channel.out, json!({ "ok": true }));
        assert!(channel.rx.try_recv().is_err());
        // The writer itself never buffers past its cap.
        let mut writer = CappedWriter {
            buf: Vec::new(),
            cap: 1024,
            exceeded: false,
        };
        assert!(
            serde_json::to_writer(&mut writer, &json!({ "blob": "x".repeat(64 * 1024) })).is_err()
        );
        assert!(writer.exceeded);
        assert!(writer.buf.len() <= 1024, "{}", writer.buf.len());
    }

    #[test]
    fn bounded_rows_stop_at_capacity_and_charge_budget() {
        // Regression: agent.list / schedule.list /
        // set_subscription materialized the full response
        // (GiB worst case) before capped serialization
        // refused it. Rows now stop at the remaining
        // outbound capacity and charge retained bytes
        // against the shared budget while held.
        let channel = Out::channel(4096);
        let budget = GlobalInbound::new(1 << 20);
        let mut rows = BoundedRows::new(
            &channel.out,
            budget.clone(),
            "agent.list",
            Some("req-1"),
            "agents",
        );
        let row = json!({ "blob": "x".repeat(1024) });
        let mut accepted = 0usize;
        loop {
            match rows.push(row.clone()) {
                RowPush::Accepted => accepted += 1,
                RowPush::OverCapacity => break,
                RowPush::OverBudget => panic!("roomy budget must not refuse"),
            }
            assert!(accepted < 16, "capacity must stop the build");
        }
        assert!((1..4).contains(&accepted), "accepted={accepted}");
        assert_eq!(rows.rows.len(), accepted);
        assert!(
            rows.serialized_used <= rows.capacity(),
            "serialized rows fit the envelope-adjusted capacity"
        );
        // Retained charges are held while rows are held and
        // released with the builder.
        assert!(budget.used_bytes() > 0);
        drop(rows);
        assert_eq!(budget.used_bytes(), 0);

        // A busy shared budget refuses with OverBudget (the
        // handler answers retryable resource_limit) and
        // charges nothing for the refused row; duplicate
        // rows each pay their own charge.
        let channel = Out::channel(1 << 20);
        let budget = GlobalInbound::new(8192);
        let mut rows = BoundedRows::new(
            &channel.out,
            budget.clone(),
            "agent.timeline.set_subscription",
            Some("req-2"),
            "results",
        );
        let duplicate = json!({ "agentId": "a", "agent": { "blob": "x".repeat(2048) } });
        assert_eq!(rows.push(duplicate.clone()), RowPush::Accepted);
        let charged_after_one = budget.used_bytes();
        assert!(charged_after_one > 2048);
        let mut outcome = RowPush::Accepted;
        for _ in 0..8 {
            outcome = rows.push(duplicate.clone());
            if outcome != RowPush::Accepted {
                break;
            }
        }
        assert_eq!(outcome, RowPush::OverBudget);
        assert!(budget.used_bytes() <= 8192);
        drop(rows);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn workspace_list_bounded_rows_overflow_settles_as_overflow() {
        // workspace.list rows settle through BoundedRows like
        // agent.list: a descriptor that cannot fit the
        // remaining outbound capacity trips overflow (the
        // pre-existing oversize-list outcome) instead of
        // queueing a partial listing, and a busy shared
        // budget answers OverBudget (retryable
        // resource_limit at settle).
        let channel = Out::channel(4096);
        let budget = GlobalInbound::new(1 << 20);
        let mut rows = BoundedRows::new(
            &channel.out,
            budget.clone(),
            "workspace.list",
            Some("req-ws"),
            "workspaces",
        );
        let outcome = rows.push(json!({ "blob": "x".repeat(8192) }));
        assert_eq!(outcome, RowPush::OverCapacity);
        settle_bounded_rows(
            rows,
            outcome,
            &channel.out,
            "workspace.list",
            Some("req-ws"),
            "workspaces",
        );
        assert!(channel.out.is_dead_or_overflowed());

        let channel = Out::channel(1 << 20);
        let budget = GlobalInbound::new(1024);
        let mut rows = BoundedRows::new(
            &channel.out,
            budget,
            "workspace.list",
            Some("req-ws2"),
            "workspaces",
        );
        assert_eq!(
            rows.push(json!({ "blob": "x".repeat(4096) })),
            RowPush::OverBudget
        );
    }

    #[test]
    fn clone_before_cap_borrowed_checks_match_downstream_errors() {
        // Agent-config fields: same messages core admission
        // produces, decided on the borrowed subtree.
        let big = json!({ "k": "x".repeat(300 * 1024) });
        assert_eq!(
            agent_config_field_cap_error("providerOptions", &big).as_deref(),
            Some("'providerOptions' is over the 262144 byte limit serialized")
        );
        let dense = json!({ "k": vec![0; 20_000] });
        assert_eq!(
            agent_config_field_cap_error("featureValues", &dense).as_deref(),
            Some("'featureValues' retained size is over the 1048576 byte limit")
        );
        let many: serde_json::Map<String, Value> =
            (0..65).map(|i| (format!("k{i}"), json!(i))).collect();
        assert_eq!(
            agent_config_field_cap_error("providerOptions", &Value::Object(many)).as_deref(),
            Some("'providerOptions' has 65 entries, over the 64 entry limit")
        );
        let mcp = json!({ "s": { "command": "x", "args": vec!["a"; 65] } });
        assert_eq!(
            agent_config_field_cap_error("mcpServers", &mcp).as_deref(),
            Some("'mcpServers' server 'args' has 65 entries, over the 64 entry limit")
        );
        assert_eq!(
            agent_config_field_cap_error("providerOptions", &json!({"a": 1})),
            None
        );
        // Wrong-typed values skip the cap pass and fail the
        // existing shape check after a bounded clone.
        assert_eq!(
            agent_config_field_cap_error("providerOptions", &json!([1])),
            None
        );

        // Schedule cadence/target: admission limit borrowed.
        let huge = json!({ "type": "cron", "expression": "x".repeat(4 * 1024 * 1024) });
        assert!(schedule_subtree_over_admission(&huge));
        assert!(!schedule_subtree_over_admission(
            &json!({ "type": "every", "everyMs": 60_000 })
        ));
        assert!(schedule_admission_cap_message().contains("byte admission limit serialized"));

        // Plugin clone caps: serialized and retained.
        assert!(over_clone_caps(&big, 256 * 1024, 4 * 1024 * 1024));
        assert!(over_clone_caps(
            &json!({ "k": vec![0; 100_000] }),
            256 * 1024,
            4 * 1024 * 1024
        ));
        assert!(!over_clone_caps(
            &json!({ "k": "v" }),
            256 * 1024,
            4 * 1024 * 1024
        ));
    }

    #[test]
    fn agent_logs_cursor_projection_drops_unknown_subtrees() {
        let cursor = json!({
            "seq": 42,
            "epoch": "e1",
            "retirementCount": 3,
            "junk": "x".repeat(1024 * 1024),
            "nested": { "a": [1, 2, 3] }
        });
        let projected = project_agent_logs_cursor(cursor.as_object().unwrap());
        assert_eq!(
            projected,
            json!({ "seq": 42, "epoch": "e1", "retirementCount": 3 })
        );
        // Explicit nulls keep their presence; absent stays absent.
        let cursor = json!({ "seq": 0, "epoch": null });
        assert_eq!(
            project_agent_logs_cursor(cursor.as_object().unwrap()),
            json!({ "seq": 0, "epoch": null })
        );
    }

    #[test]
    fn agent_logs_page_ceiling_refuses_non_whole_turns_only() {
        assert_eq!(MAX_AGENT_LOGS_PAGE_BYTES, 64 * 1024 * 1024);
        // `{"items":["..."]}`: 14 bytes of framing.
        let ceiling = 1024;
        let at_cap = json!({ "items": ["x".repeat(ceiling - 14)] });
        assert_eq!(
            agents_core::serialized_len_capped(&at_cap, ceiling),
            ceiling
        );
        assert!(!agent_logs_page_over_ceiling(&at_cap, false, ceiling));
        let over = json!({ "items": ["x".repeat(ceiling - 13)] });
        assert!(agent_logs_page_over_ceiling(&over, false, ceiling));
        // wholeTurns unchanged: the store sheds whole turns
        // at its own ceiling and a single oversize turn
        // returns alone, so the daemon ceiling never trips.
        assert!(!agent_logs_page_over_ceiling(&over, true, ceiling));
        let huge = json!({ "items": ["x".repeat(8 * 1024 * 1024)] });
        assert!(agent_logs_page_over_ceiling(&huge, false, ceiling));
        assert!(!agent_logs_page_over_ceiling(&huge, true, ceiling));
    }

    #[test]
    fn echo_id_capped_bounds_agent_workspace_id_echoes() {
        assert_eq!(echo_id_capped("agent-1"), "agent-1");
        let hostile = "a".repeat(100_000);
        assert_eq!(echo_id_capped(&hostile).len(), 256);
        let hostile = "é".repeat(100_000);
        let capped = echo_id_capped(&hostile);
        assert!(capped.len() <= 256);
        assert!(hostile.starts_with(capped));
    }

    #[tokio::test]
    async fn rehello_attenuation_intersects_never_widens() {
        let mut session = SessionState {
            authenticated: true,
            permissions: ["daemon.read".to_string(), "workspace.write".to_string()]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let generation = session.admission_generation;
        let closed = session
            .attenuate(&["daemon.read".to_string(), "daemon.manage".to_string()])
            .await;
        assert!(closed.is_empty());
        assert_eq!(
            session.permissions,
            ["daemon.read".to_string()].into_iter().collect()
        );
        assert_ne!(session.admission_generation, generation);
        assert!(session.authenticated);
    }

    #[tokio::test]
    async fn rehello_attenuation_closes_channels_outside_new_grants() {
        // A channel admitted under the wider set must not keep
        // exercising grants the physical session attenuated
        // away: it is removed and evicted (long RPC aborted),
        // while a channel already within the new set stays.
        let channel_session = |permissions: &[&str]| {
            Arc::new(Mutex::new(SessionState {
                authenticated: true,
                virtual_channel: true,
                permissions: permissions.iter().map(|p| p.to_string()).collect(),
                ..Default::default()
            }))
        };
        let wide = channel_session(&["workspace.read", "workspace.write"]);
        let narrow = channel_session(&["workspace.read"]);
        let mut session = SessionState {
            authenticated: true,
            permissions: [
                "daemon.read".to_string(),
                "workspace.read".to_string(),
                "workspace.write".to_string(),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        for (channel_id, channel) in [("wide", &wide), ("narrow", &narrow)] {
            session.channels.insert(
                channel_id.to_string(),
                VirtualChannel {
                    session: channel.clone(),
                    registry_id: Uuid::new_v4(),
                    out: Out::channel(1 << 20).out,
                },
            );
        }
        // In-flight long RPC on the wide channel.
        let mutated = Arc::new(AtomicBool::new(false));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let handle = {
            let mutated = mutated.clone();
            let started = started.clone();
            let release = release.clone();
            spawn_long_rpc(&wide, async move {
                started.notify_one();
                release.notified().await;
                mutated.store(true, Ordering::SeqCst);
            })
            .await
        };
        started.notified().await;

        let closed = session
            .attenuate(&["daemon.read".to_string(), "workspace.read".to_string()])
            .await;
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].0, "wide");
        assert!(!session.channels.contains_key("wide"));
        assert!(session.channels.contains_key("narrow"));
        // Evicted: authority gone, long RPC aborted.
        assert!(!wide.lock().await.authenticated);
        assert!(wide.lock().await.permissions.is_empty());
        release.notify_one();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(30), handle)
            .await
            .expect("aborted task settles");
        assert!(outcome.is_err(), "task was aborted, not completed");
        assert!(!mutated.load(Ordering::SeqCst), "mutation never ran");
        // Subset channel untouched.
        assert!(narrow.lock().await.authenticated);
        assert_eq!(
            narrow.lock().await.permissions,
            ["workspace.read".to_string()].into_iter().collect()
        );
    }

    #[tokio::test]
    async fn admit_revalidates_credential_revoked_after_proof() {
        // The hello race: the credential proof verifies on a
        // blocking thread, then revocation lands before
        // admission. The not-yet-admitted session is invisible
        // to revoke eviction and the revalidation tick, so
        // admission itself must recheck the live store and
        // refuse — not admit on the stale proof until the
        // next tick.
        let home = tempfile::tempdir().unwrap();
        let auth = Arc::new(AuthManager::new(home.path().to_path_buf(), None));
        let owner = owner_permissions();
        let created = auth.create_invitation(&owner, None, 600, None).unwrap();
        let redeemed = auth.redeem_invitation(&created.code).unwrap();
        let who = auth.authenticate_credential(&redeemed.token).unwrap();
        assert!(auth.revoke_credential(&redeemed.credential_id).unwrap());

        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let ctx = RpcContext {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: auth.clone(),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        let session = Arc::new(Mutex::new(SessionState::default()));
        let out = Out::channel(1 << 20).out;
        let outcome = admit_and_greet(&ctx, &session, &out, who, None).await;
        assert_eq!(outcome, AdmitOutcome::Rejected);
        assert!(
            !session.lock().await.authenticated,
            "revoked credential must not admit"
        );

        // A live credential still admits through the same path,
        // but only with the grants the store still shows: a
        // proof carrying grants the principal no longer holds
        // (grant change mid-hello) rejects instead of admitting
        // on stale authority.
        let created = auth.create_invitation(&owner, None, 600, None).unwrap();
        let redeemed = auth.redeem_invitation(&created.code).unwrap();
        let who = auth.authenticate_credential(&redeemed.token).unwrap();
        let mut stale = who.clone();
        stale.permissions.push(PERM_DAEMON_MANAGE.to_string());
        let outcome = admit_and_greet(&ctx, &session, &out, stale, None).await;
        assert_eq!(outcome, AdmitOutcome::Rejected);
        assert!(!session.lock().await.authenticated);
        let outcome = admit_and_greet(&ctx, &session, &out, who, None).await;
        assert_eq!(outcome, AdmitOutcome::Admitted);
        assert!(session.lock().await.authenticated);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn server_info_and_hello_rejection_do_not_block_behind_external_flock() {
        // An external process holds the auth-store flock while
        // an internal password mutation queues on it holding
        // the store lock (flock wait up to 10s). `server.info`
        // and hello rejection read the password-configured
        // fact inline on the async worker (the former under
        // the session lock): they must answer from the facts
        // cache within a bound, not queue behind the mutation.
        let home = tempfile::tempdir().unwrap();
        let auth = Arc::new(AuthManager::new(home.path().to_path_buf(), None));
        auth.set_password_hash(Some(format!("$2b$04${}", "f".repeat(53))))
            .unwrap();
        assert!(auth.password_configured());
        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let ctx = RpcContext {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: auth.clone(),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        let lock_path = agents_fs::file_lock::lock_path_for(&auth.store_path());
        let held = agents_fs::file_lock::FileLock::try_acquire(&lock_path)
            .unwrap()
            .expect("flock free");
        let baseline = auth.gated_store_entries();
        let mutating = {
            let auth = auth.clone();
            std::thread::spawn(move || auth.set_password_hash(None))
        };
        // Condition-wait for the mutation to queue on the
        // flock (gated entry landed + store_lock held via
        // failed try_lock) instead of a fixed sleep.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !(auth.gated_store_entries() > baseline && auth.store_lock_held()) {
            assert!(
                std::time::Instant::now() < deadline,
                "mutation never queued on the flock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(!mutating.is_finished(), "mutation queued on the flock");

        // server.info for an admitted session.
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: [PERM_DAEMON_READ.to_string()].into_iter().collect(),
            ..Default::default()
        }));
        let mut channel = Out::channel(1 << 20);
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            dispatch_admitted(
                &ctx,
                &session,
                &channel.out,
                "server.info.request",
                Some("si-flock"),
                &json!({}),
            ),
        )
        .await
        .expect("server.info must not block behind the flock");
        let frame = channel.rx.try_recv().expect("server.info frame queued");
        let Outbound::Text(text) = frame else {
            panic!("expected text frame, got {frame:?}");
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["payload"]["passwordConfigured"], true, "{value}");

        // Hello rejection for an unauthenticated peer.
        let session = Arc::new(Mutex::new(SessionState::default()));
        let mut channel = Out::channel(1 << 20);
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            handle_inbound(
                &ctx,
                &session,
                &channel.out,
                &json!({
                    "type": "hello",
                    "clientId": "anon",
                    "capabilities": ["evolvable_hello_rejection"],
                })
                .to_string(),
            ),
        )
        .await
        .expect("hello rejection must not block behind the flock");
        let frame = channel.rx.try_recv().expect("hello.rejected frame queued");
        let Outbound::Text(text) = frame else {
            panic!("expected text frame, got {frame:?}");
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["type"], "hello.rejected", "{value}");
        assert_eq!(value["reason"], "password_required", "{value}");
        assert!(
            value["accepts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|a| a == "password"),
            "{value}"
        );

        drop(held);
        mutating.join().unwrap().unwrap();
        assert!(!auth.password_configured());
    }

    #[tokio::test]
    async fn evicted_session_pipelined_hello_cannot_readmit_off_registry() {
        // External eviction while the reader is idle and the
        // writer is blocked behind a slow consumer: the close
        // frame queues FIFO behind undrained frames and the
        // registry entry is already gone. A valid hello
        // pipelined on the dying socket must not re-admit —
        // the re-admitted session would be absent from the
        // registry, so a later revocation could never find
        // or kill it. Closed is terminal; reconnect instead.
        let home = tempfile::tempdir().unwrap();
        let auth = Arc::new(AuthManager::new(home.path().to_path_buf(), None));
        let owner = owner_permissions();
        let redeem = |auth: &AuthManager| {
            let created = auth.create_invitation(&owner, None, 600, None).unwrap();
            auth.redeem_invitation(&created.code).unwrap()
        };
        let cred_a = redeem(&auth);
        let cred_b = redeem(&auth);
        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let ctx = RpcContext {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: auth.clone(),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        let conn_id = Uuid::new_v4();
        let session = Arc::new(Mutex::new(SessionState {
            conn_id: Some(conn_id),
            ..Default::default()
        }));
        // The outbound receiver is never drained: greeting,
        // the large frame below, and later the close frame
        // all stay queued, as behind a blocked writer.
        let mut channel = Out::channel(1 << 20);
        ctx.registry.lock().await.insert(
            conn_id,
            ConnHandle {
                tx: channel.out.clone(),
                session: session.clone(),
            },
        );
        let hello = |token: &str| {
            json!({
                "type": "hello",
                "clientId": "client-1",
                "auth": { "kind": "credential", "token": token },
            })
            .to_string()
        };
        handle_inbound(&ctx, &session, &channel.out, &hello(&cred_a.token)).await;
        {
            let s = session.lock().await;
            assert!(s.authenticated, "credential A admits");
            assert_eq!(
                s.credential_id.as_deref(),
                Some(cred_a.credential_id.as_str())
            );
            assert!(!s.permissions.is_empty());
        }
        // Legitimate re-hello on the live admitted session
        // still attenuates (intersection only), closed or not
        // being the only difference after eviction below.
        let kept = session
            .lock()
            .await
            .permissions
            .iter()
            .min()
            .expect("grants")
            .clone();
        let rehello = json!({
            "type": "hello",
            "clientId": "client-1",
            "sessionPermissions": [kept],
        })
        .to_string();
        handle_inbound(&ctx, &session, &channel.out, &rehello).await;
        {
            let s = session.lock().await;
            assert!(s.authenticated, "re-hello keeps the live session admitted");
            assert_eq!(s.permissions, [kept].into_iter().collect());
            assert!(!s.closed);
        }
        // Slow consumer: a large frame the writer is blocked
        // on, ahead of the close frame eviction queues next.
        channel
            .out
            .send(Outbound::Text("x".repeat(100_000).into()))
            .expect("large frame queues");

        // Revoke A externally; the revalidation tick evicts.
        assert!(auth.revoke_credential(&cred_a.credential_id).unwrap());
        assert_eq!(evict_revoked_sessions(&ctx).await, 1);
        {
            let s = session.lock().await;
            assert!(!s.authenticated);
            assert!(s.closed);
        }
        assert!(
            !ctx.registry.lock().await.contains_key(&conn_id),
            "eviction removed the registry entry"
        );

        // Pipelined valid hello (credential B, still live)
        // before the close frame flushes: no re-admission.
        handle_inbound(&ctx, &session, &channel.out, &hello(&cred_b.token)).await;
        {
            let s = session.lock().await;
            assert!(
                !s.authenticated,
                "pipelined hello re-admitted a dying socket"
            );
            assert!(s.closed, "closed stays terminal");
            assert!(s.credential_id.is_none());
            assert!(s.permissions.is_empty());
        }
        assert!(
            ctx.registry.lock().await.is_empty(),
            "registry stays consistent: no off-registry admission"
        );
        // Defense in depth: admission itself refuses even if
        // a caller bypasses the reader/inbound checks (the
        // evict-during-hello-verification race).
        let who_b = auth.authenticate_credential(&cred_b.token).unwrap();
        assert_eq!(
            admit_and_greet(&ctx, &session, &channel.out, who_b, None).await,
            AdmitOutcome::Closed
        );
        assert!(!session.lock().await.authenticated);

        // Revoking B afterwards has nothing to kill on this
        // socket — and needs nothing: it never re-admitted.
        assert!(auth.revoke_credential(&cred_b.credential_id).unwrap());
        assert_eq!(evict_revoked_sessions(&ctx).await, 0);
        let s = session.lock().await;
        assert!(!s.authenticated && s.closed);
        drop(s);

        // Exactly the pre-eviction frames plus the close:
        // no greeting for the pipelined hello queued behind it.
        let mut frames = Vec::new();
        while let Ok(frame) = channel.rx.try_recv() {
            frames.push(frame);
        }
        assert_eq!(frames.len(), 4, "greeting, re-hello status, large, close");
        match frames.last() {
            Some(Outbound::Close(code, _)) => assert_eq!(*code, close_code::AUTH_FAILED),
            other => panic!("expected queued close last, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn external_password_rotation_evicts_password_sessions_on_tick() {
        // External rotation (CLI writes the store directly)
        // must end live password sessions on the revalidation
        // tick, like an internal password-set does. The tick
        // previously skipped owner-only registries and had no
        // epoch recorded for password sessions, so they lived
        // on under the old password indefinitely.
        fn make_ctx(home: &std::path::Path, auth: Arc<AuthManager>) -> RpcContext {
            let hosts = Arc::new(agents_core::HostRegistry::new(home));
            RpcContext {
                core: AgentsCore::new(agents_core::CoreConfig::new(home.to_path_buf())),
                server_id: "srv-test".to_string(),
                hostname: "host-test".to_string(),
                auth,
                auth_required: true,
                registry: Arc::new(Mutex::new(HashMap::new())),
                plugins: Arc::new(agents_plugins::PluginManager::new(
                    None,
                    Some(home.to_path_buf()),
                )),
                skills: Arc::new(agents_core::SkillsController::new(
                    home.to_path_buf(),
                    home,
                    &home.join("skills-source"),
                )),
                host_links: Arc::new(crate::host_link::HostLinkManager::new(
                    hosts.clone(),
                    "srv-test".to_string(),
                )),
                hosts,
                forge_poll_budget: Arc::new(std::sync::Mutex::new(
                    agents_core::forge_github::PollBudget::default(),
                )),
                config_update_lock: Arc::new(Mutex::new(())),
                eviction_lock: Arc::new(Mutex::new(())),
                global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
                global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
                global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
                #[cfg(test)]
                commit_counters: Default::default(),
            }
        }
        async fn register(
            ctx: &RpcContext,
            session: &Arc<Mutex<SessionState>>,
        ) -> (Uuid, OutChannel) {
            let conn_id = Uuid::new_v4();
            session.lock().await.conn_id = Some(conn_id);
            let channel = Out::channel(1 << 20);
            ctx.registry.lock().await.insert(
                conn_id,
                ConnHandle {
                    tx: channel.out.clone(),
                    session: session.clone(),
                },
            );
            (conn_id, channel)
        }

        let home = tempfile::tempdir().unwrap();
        let auth = Arc::new(AuthManager::new(home.path().to_path_buf(), None));
        // Planted assembled fakes, never real secrets.
        let old_password = ["fake", "old", "password", "12345"].join("-");
        let new_password = ["fake", "new", "password", "67890"].join("-");
        auth.set_password_hash(Some(AuthManager::hash_password(&old_password).unwrap()))
            .unwrap();
        let local_token = auth.write_local_credential().unwrap();
        let owner = owner_permissions();
        let created = auth.create_invitation(&owner, None, 600, None).unwrap();
        let redeemed = auth.redeem_invitation(&created.code).unwrap();
        let ctx = make_ctx(home.path(), auth.clone());

        // Password hello, bearer-fallback password, local
        // credential, and paired credential sessions.
        let pw_session = Arc::new(Mutex::new(SessionState::default()));
        let (pw_id, pw_channel) = register(&ctx, &pw_session).await;
        handle_inbound(
            &ctx,
            &pw_session,
            &pw_channel.out,
            &json!({
                "type": "hello",
                "clientId": "pw",
                "auth": { "kind": "password", "password": old_password },
            })
            .to_string(),
        )
        .await;
        let bearer_session = Arc::new(Mutex::new(SessionState {
            pending_bearer: Some(old_password.clone()),
            ..Default::default()
        }));
        let (bearer_id, bearer_channel) = register(&ctx, &bearer_session).await;
        handle_inbound(
            &ctx,
            &bearer_session,
            &bearer_channel.out,
            &json!({ "type": "hello", "clientId": "bearer" }).to_string(),
        )
        .await;
        let local_session = Arc::new(Mutex::new(SessionState::default()));
        let (local_id, local_channel) = register(&ctx, &local_session).await;
        handle_inbound(
            &ctx,
            &local_session,
            &local_channel.out,
            &json!({
                "type": "hello",
                "clientId": "local",
                "auth": { "kind": "localCredential", "token": local_token },
            })
            .to_string(),
        )
        .await;
        let cred_session = Arc::new(Mutex::new(SessionState::default()));
        let (cred_id, cred_channel) = register(&ctx, &cred_session).await;
        handle_inbound(
            &ctx,
            &cred_session,
            &cred_channel.out,
            &json!({
                "type": "hello",
                "clientId": "cred",
                "auth": { "kind": "credential", "token": redeemed.token },
            })
            .to_string(),
        )
        .await;
        for (name, session) in [
            ("password", &pw_session),
            ("bearer", &bearer_session),
            ("local", &local_session),
            ("credential", &cred_session),
        ] {
            assert!(session.lock().await.authenticated, "{name} admitted");
        }
        // Password sessions carry the epoch digest, never the
        // raw epoch (which embeds the bcrypt hash).
        let epoch = auth.password_epoch().expect("epoch configured");
        for session in [&pw_session, &bearer_session] {
            let s = session.lock().await;
            assert_eq!(s.auth_kind.as_deref(), Some("password"));
            assert_eq!(s.password_epoch_digest, auth.password_epoch_digest());
            assert_ne!(s.password_epoch_digest.as_deref(), Some(epoch.as_str()));
            assert!(
                !format!("{s:?}").contains(&epoch),
                "raw epoch leaked into Debug"
            );
        }
        assert!(local_session.lock().await.password_epoch_digest.is_none());
        assert!(cred_session.lock().await.password_epoch_digest.is_none());

        // No rotation yet: the tick evicts nobody.
        assert_eq!(evict_revoked_sessions(&ctx).await, 0);

        // The tick serializes on the eviction lock the
        // detached password/revoke units hold across
        // commit + evict: while it is held (a commit in
        // flight) the tick cannot snapshot or evict, so it
        // can neither steal that unit's evictions nor act
        // on a pre-commit snapshot afterwards.
        let eviction_guard = ctx.eviction_lock.lock().await;
        let tick_ctx = ctx.clone();
        let mut tick = tokio::spawn(async move { evict_revoked_sessions(&tick_ctx).await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut tick)
                .await
                .is_err(),
            "tick ran while the eviction lock was held"
        );
        drop(eviction_guard);
        assert_eq!(tick.await.expect("tick task"), 0);

        // External rotation: a second manager on the same
        // home (the CLI) rewrites the store.
        let cli = AuthManager::new(home.path().to_path_buf(), None);
        cli.set_password_hash(Some(AuthManager::hash_password(&new_password).unwrap()))
            .unwrap();
        assert_eq!(
            evict_revoked_sessions(&ctx).await,
            2,
            "both password sessions evicted within one tick"
        );
        for (name, session) in [("password", &pw_session), ("bearer", &bearer_session)] {
            let s = session.lock().await;
            assert!(!s.authenticated && s.closed, "{name} evicted");
            assert!(s.password_epoch_digest.is_none(), "{name} digest cleared");
        }
        for (name, session) in [("local", &local_session), ("credential", &cred_session)] {
            assert!(session.lock().await.authenticated, "{name} untouched");
        }
        {
            let registry = ctx.registry.lock().await;
            assert!(!registry.contains_key(&pw_id));
            assert!(!registry.contains_key(&bearer_id));
            assert!(registry.contains_key(&local_id));
            assert!(registry.contains_key(&cred_id));
        }
        // Settled: further ticks evict nobody.
        assert_eq!(evict_revoked_sessions(&ctx).await, 0);

        // Env-managed password: the epoch is constant, so an
        // external store rewrite does not evict its sessions.
        let env_home = tempfile::tempdir().unwrap();
        let env_password = ["fake", "env", "password", "12345"].join("-");
        let env_auth = Arc::new(AuthManager::new(
            env_home.path().to_path_buf(),
            Some(env_password.clone()),
        ));
        let env_ctx = make_ctx(env_home.path(), env_auth.clone());
        let env_session = Arc::new(Mutex::new(SessionState::default()));
        let (_env_id, env_channel) = register(&env_ctx, &env_session).await;
        handle_inbound(
            &env_ctx,
            &env_session,
            &env_channel.out,
            &json!({
                "type": "hello",
                "clientId": "env",
                "auth": { "kind": "password", "password": env_password },
            })
            .to_string(),
        )
        .await;
        assert!(
            env_session.lock().await.authenticated,
            "env password admits"
        );
        let cli = AuthManager::new(env_home.path().to_path_buf(), None);
        cli.set_password_hash(Some(format!("$2b$04${}", "a".repeat(53))))
            .unwrap();
        assert_eq!(evict_revoked_sessions(&env_ctx).await, 0);
        assert!(
            env_session.lock().await.authenticated,
            "env epoch constant: store rewrite does not evict"
        );
    }

    #[tokio::test]
    async fn evicted_sessions_long_rpc_cannot_complete_mutation() {
        // A long RPC that passed its gate and is awaiting
        // (here: a notify standing in for an op lock/provider)
        // is aborted by eviction; the mutation after the
        // await never runs.
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let mutated = Arc::new(AtomicBool::new(false));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let handle = {
            let mutated = mutated.clone();
            let started = started.clone();
            let release = release.clone();
            spawn_long_rpc(&session, async move {
                started.notify_one();
                release.notified().await;
                mutated.store(true, Ordering::SeqCst);
            })
            .await
        };
        started.notified().await;
        evict_session_state(&session).await;
        release.notify_one();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(30), handle)
            .await
            .expect("aborted task settles");
        assert!(outcome.is_err(), "task was aborted, not completed");
        assert!(!mutated.load(Ordering::SeqCst), "mutation never ran");
        assert!(!session.lock().await.authenticated);
    }

    #[tokio::test]
    async fn physical_eviction_evicts_virtual_channels() {
        // Physical eviction (invalid re-hello, inbound budget,
        // revocation) must end channel authority too and hand
        // back the registry ids to unregister; clearing the
        // channel map alone orphaned authenticated channels.
        let channel_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: ["workspace.read".to_string()].into_iter().collect(),
            ..Default::default()
        }));
        let registry_id = Uuid::new_v4();
        let mut channels = HashMap::new();
        channels.insert(
            "chan-1".to_string(),
            VirtualChannel {
                session: channel_session.clone(),
                registry_id,
                out: Out::channel(1 << 20).out,
            },
        );
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            channels,
            ..Default::default()
        }));
        let ids = evict_session_state(&session).await;
        assert_eq!(ids, vec![registry_id]);
        assert!(!session.lock().await.authenticated);
        let channel = channel_session.lock().await;
        assert!(!channel.authenticated);
        assert!(channel.permissions.is_empty());
    }

    #[tokio::test]
    async fn channel_admission_rechecks_closed_physical_under_lock() {
        // Planted assembled fake for the admission window:
        // the entry `is_authenticated` check passed, then
        // eviction queued a close (closed=true) before the
        // physical lock was taken. Admission must recheck
        // under that lock and refuse — no channel in the map,
        // no registry entry, authority ended.
        let home = tempfile::tempdir().unwrap();
        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let ctx = RpcContext {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: Arc::new(AuthManager::new(home.path().to_path_buf(), None)),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            closed: true,
            permissions: ["workspace.read".to_string()].into_iter().collect(),
            ..Default::default()
        }));
        let mut out_channel = Out::channel(1 << 20);
        handle_channel_envelope(
            &ctx,
            &session,
            &out_channel.out,
            json!({ "type": "session", "channelId": "chan-1" }),
            0,
        )
        .await;
        let physical = session.lock().await;
        assert!(
            physical.channels.is_empty(),
            "closed physical admitted a channel"
        );
        assert!(!physical.authenticated, "authority must end");
        drop(physical);
        assert!(ctx.registry.lock().await.is_empty());
        // A close frame, never an admitted frame.
        match out_channel.rx.try_recv() {
            Ok(Outbound::Close(code, _)) => assert_eq!(code, close_code::INVALID_HELLO),
            other => panic!("expected close frame, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn register_virtual_channel_recheck_evicts_after_authority_moves() {
        // Planted assembled fake for the registry-commit
        // window: the channel is in the physical map, then
        // authority moves (eviction drains the map, or
        // attenuation bumps the generation) before the
        // registry insert lands. The commit recheck must
        // remove + evict instead of resurrecting an
        // authenticated channel in the registry.
        for move_authority in ["evict", "attenuate"] {
            let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
            let channel_session = Arc::new(Mutex::new(SessionState {
                authenticated: true,
                virtual_channel: true,
                permissions: ["workspace.read".to_string()].into_iter().collect(),
                ..Default::default()
            }));
            let channel = VirtualChannel {
                session: channel_session.clone(),
                registry_id: Uuid::new_v4(),
                out: Out::channel(1 << 20).out,
            };
            let session = Arc::new(Mutex::new(SessionState {
                authenticated: true,
                permissions: ["workspace.read".to_string(), "workspace.write".to_string()]
                    .into_iter()
                    .collect(),
                channels: [("chan-1".to_string(), channel.clone())]
                    .into_iter()
                    .collect(),
                ..Default::default()
            }));
            let generation = session.lock().await.admission_generation;
            if move_authority == "evict" {
                // Eviction drains the map and unregisters ids
                // not yet in the registry (a no-op remove).
                let ids = evict_session_state(&session).await;
                assert_eq!(ids, vec![channel.registry_id]);
            } else {
                // Attenuation below the channel's grants
                // closes it and bumps the generation.
                let closed = session
                    .lock()
                    .await
                    .attenuate(&["workspace.write".to_string()])
                    .await;
                assert_eq!(closed.len(), 1);
            }
            let live =
                register_virtual_channel(&registry, &session, "chan-1", &channel, generation).await;
            assert!(!live, "{move_authority}: stale channel committed live");
            assert!(
                registry.lock().await.is_empty(),
                "{move_authority}: registry resurrected the channel"
            );
            assert!(session.lock().await.channels.is_empty());
            let channel_state = channel_session.lock().await;
            assert!(!channel_state.authenticated, "{move_authority}");
            assert!(channel_state.permissions.is_empty(), "{move_authority}");
        }
        // Unmoved authority commits live.
        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
        let channel = VirtualChannel {
            session: Arc::new(Mutex::new(SessionState {
                authenticated: true,
                virtual_channel: true,
                ..Default::default()
            })),
            registry_id: Uuid::new_v4(),
            out: Out::channel(1 << 20).out,
        };
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            channels: [("chan-1".to_string(), channel.clone())]
                .into_iter()
                .collect(),
            ..Default::default()
        }));
        let generation = session.lock().await.admission_generation;
        assert!(
            register_virtual_channel(&registry, &session, "chan-1", &channel, generation).await
        );
        assert!(registry.lock().await.contains_key(&channel.registry_id));
        assert!(channel.session.lock().await.authenticated);
    }

    #[tokio::test]
    async fn stale_admission_generation_long_rpc_never_runs() {
        // Evict + re-admit before the spawned task first polls:
        // the old admission's work must not run under the new
        // authority. Simulate by bumping the generation and
        // re-authenticating before releasing the task gate —
        // here the task is spawned after the bump with the
        // pre-bump generation captured via a first spawn that
        // we then supersede: directly assert the guard by
        // spawning, evicting, and re-authenticating.
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let mutated = Arc::new(AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Notify::new());
        let handle = {
            let mutated = mutated.clone();
            let release = release.clone();
            spawn_long_rpc(&session, async move {
                release.notified().await;
                mutated.store(true, Ordering::SeqCst);
            })
            .await
        };
        evict_session_state(&session).await;
        {
            // Re-admission of the same session object.
            let mut s = session.lock().await;
            s.authenticated = true;
            s.closed = false;
            s.admission_generation = s.admission_generation.wrapping_add(1);
        }
        release.notify_one();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(30), handle).await;
        assert!(!mutated.load(Ordering::SeqCst));
    }

    #[test]
    fn mutating_inline_rpcs_are_abort_registered_reads_are_not() {
        for msg in [
            "agent.prompt.request",
            "agent.permission.respond.request",
            "agent.queue.withdraw.request",
            "agent.stop.request",
        ] {
            assert!(is_mutating_inline_rpc(msg), "{msg}");
            assert!(!is_long_rpc(msg), "{msg} stays awaited inline");
        }
        // Flock-bound mutations spawn as long RPCs instead:
        // capped and admission-generation abort-registered,
        // never awaited on the connection reader.
        for msg in [
            "daemon.auth.password.set.request",
            "daemon.auth.pairing.create.request",
            "schedule.create.request",
            "host.update.request",
            "workspace.title.set.request",
        ] {
            assert!(!is_mutating_inline_rpc(msg), "{msg}");
            assert!(is_long_rpc(msg), "{msg} must spawn");
        }
        for msg in [
            "schedule.list.request",
            "daemon.auth.principal.list.request",
            "agent.subscribe.request",
            "server.info.request",
        ] {
            assert!(!is_mutating_inline_rpc(msg), "{msg}");
        }
    }

    #[tokio::test]
    async fn capture_commit_authority_refuses_after_evict_or_attenuate() {
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            principal_id: Some("principal-1".into()),
            permissions: [PERM_ACCESS_MANAGE.to_string()].into_iter().collect(),
            ..Default::default()
        }));
        let out = Out::channel(1 << 20).out;
        let principal = Some("principal-1".to_string());
        assert!(capture_commit_authority(
            &session,
            &out,
            Some("r"),
            &principal,
            &[PERM_ACCESS_MANAGE]
        )
        .await
        .is_some());
        // Attenuation dropping the grant refuses the commit.
        session.lock().await.permissions.clear();
        assert!(capture_commit_authority(
            &session,
            &out,
            Some("r"),
            &principal,
            &[PERM_ACCESS_MANAGE]
        )
        .await
        .is_none());
        // Eviction (identity cleared) refuses even with no
        // specific grant required (self-revoke shape), and
        // bumps the epoch a snapshot captured before it
        // would be checked against at commit.
        let epoch_before = session.lock().await.authority_epoch.load(Ordering::SeqCst);
        evict_session_state(&session).await;
        assert!(
            capture_commit_authority(&session, &out, Some("r"), &principal, &[])
                .await
                .is_none()
        );
        assert_ne!(
            session.lock().await.authority_epoch.load(Ordering::SeqCst),
            epoch_before
        );
    }

    #[tokio::test]
    async fn capture_epoch_snapshot_stales_on_attenuate_and_evict() {
        // Schedule mutations capture this snapshot at their
        // gate and the core rechecks it inside the schedule
        // flock: attenuation or eviction during the flock
        // wait must stale it, and a fresh capture after
        // either must refuse.
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: [PERM_AUTOMATION_MANAGE.to_string()].into_iter().collect(),
            ..Default::default()
        }));
        let out = Out::channel(1 << 20).out;
        let snapshot = capture_epoch_snapshot(
            &session,
            &out,
            Some("r"),
            &[PERM_AUTOMATION_MANAGE, PERM_HUB_EXECUTE],
        )
        .await
        .expect("automation.manage captures");
        assert!(snapshot.is_current());
        // Attenuation dropping automation.manage bumps the
        // epoch: the captured snapshot is stale at commit.
        session.lock().await.attenuate(&[]).await;
        assert!(!snapshot.is_current());
        assert!(capture_epoch_snapshot(
            &session,
            &out,
            Some("r"),
            &[PERM_AUTOMATION_MANAGE, PERM_HUB_EXECUTE],
        )
        .await
        .is_none());
        // hub.execute alone also captures; eviction stales it.
        session
            .lock()
            .await
            .permissions
            .insert(PERM_HUB_EXECUTE.to_string());
        let snapshot = capture_epoch_snapshot(
            &session,
            &out,
            Some("r"),
            &[PERM_AUTOMATION_MANAGE, PERM_HUB_EXECUTE],
        )
        .await
        .expect("hub.execute captures");
        evict_session_state(&session).await;
        assert!(!snapshot.is_current());
        assert!(capture_epoch_snapshot(
            &session,
            &out,
            Some("r"),
            &[PERM_AUTOMATION_MANAGE, PERM_HUB_EXECUTE],
        )
        .await
        .is_none());
    }

    #[tokio::test]
    async fn capture_caller_snapshot_grants_producer_epoch_move_together() {
        // host.call / plugin contribution capture: grants,
        // producer, and epoch from one lock hold. A snapshot
        // taken before attenuation stales (the downstream
        // send predicate refuses); one taken after carries
        // the attenuated grants with the current epoch; a
        // session without the gate grant captures nothing.
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            principal_id: Some("principal-1".into()),
            permissions: [
                PERM_TUNNEL_MANAGE.to_string(),
                PERM_WORKSPACE_WRITE.to_string(),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }));
        let out = Out::channel(1 << 20).out;
        let before = capture_caller_snapshot(&session, &out, Some("r"), &[PERM_TUNNEL_MANAGE])
            .await
            .expect("tunnel.manage captures");
        assert!(before.permissions.contains(PERM_WORKSPACE_WRITE));
        assert_eq!(before.producer, "principal-1");
        assert!(before.epoch.is_current());

        session
            .lock()
            .await
            .attenuate(&[PERM_TUNNEL_MANAGE.to_string()])
            .await;
        assert!(
            !before.epoch.is_current(),
            "pre-attenuation snapshot must stale at send"
        );
        let after = capture_caller_snapshot(&session, &out, Some("r"), &[PERM_TUNNEL_MANAGE])
            .await
            .expect("attenuated session still holds tunnel.manage");
        assert!(!after.permissions.contains(PERM_WORKSPACE_WRITE));
        assert!(after.epoch.is_current());

        session.lock().await.attenuate(&[]).await;
        assert!(
            capture_caller_snapshot(&session, &out, Some("r"), &[PERM_TUNNEL_MANAGE])
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn pairing_issuer_snapshot_grants_binding_epoch_move_together() {
        // Attenuation keeping access.manage but dropping
        // daemon.manage: a snapshot taken after it must
        // carry the attenuated issuer grants (so a mint
        // requesting daemon.manage fails the subset check)
        // together with the post-attenuation epoch, and a
        // snapshot taken before it must stale. Capturing
        // grants and epoch in separate lock holds could
        // pair the old wide grants with the new epoch.
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            principal_id: Some("principal-1".into()),
            credential_id: Some("cred-1".into()),
            auth_kind: Some("credential".into()),
            principal_kind: Some(PrincipalKind::Device),
            permissions: [
                PERM_ACCESS_MANAGE.to_string(),
                PERM_DAEMON_MANAGE.to_string(),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }));
        let requested = vec![PERM_DAEMON_MANAGE.to_string()];
        let before = {
            let s = session.lock().await;
            capture_pairing_issuer_snapshot(&s, true, PrincipalKind::Device, Some(&requested))
                .expect("wide issuer captures")
        };
        assert!(before.issuer.iter().any(|p| p == PERM_DAEMON_MANAGE));
        assert_eq!(before.principal_id.as_deref(), Some("principal-1"));
        assert_eq!(before.binding.kind, "credential");
        assert_eq!(
            before.binding.issuer_credential_id.as_deref(),
            Some("cred-1")
        );
        assert!(before.authority.epoch_is_current());

        session
            .lock()
            .await
            .attenuate(&[PERM_ACCESS_MANAGE.to_string()])
            .await;
        assert!(
            !before.authority.epoch_is_current(),
            "pre-attenuation snapshot must stale at commit"
        );
        let after = {
            let s = session.lock().await;
            capture_pairing_issuer_snapshot(&s, true, PrincipalKind::Device, Some(&requested))
                .expect("attenuated issuer still holds access.manage")
        };
        assert_eq!(after.issuer, vec![PERM_ACCESS_MANAGE.to_string()]);
        assert!(
            after.authority.epoch_is_current(),
            "post-attenuation epoch pairs with attenuated grants"
        );

        // Dropping access.manage itself refuses capture.
        session.lock().await.attenuate(&[]).await;
        let s = session.lock().await;
        assert!(
            capture_pairing_issuer_snapshot(&s, true, PrincipalKind::Device, Some(&requested))
                .is_err()
        );
    }

    #[test]
    fn outbound_byte_len_charges_min_frame_overhead() {
        // Empty/small frames of every kind charge the minimum,
        // Close included; larger payloads charge their length.
        assert_eq!(
            Outbound::Pong(Vec::new()).byte_len(),
            MIN_OUTBOUND_FRAME_BYTES
        );
        assert_eq!(
            Outbound::Ping(Vec::new()).byte_len(),
            MIN_OUTBOUND_FRAME_BYTES
        );
        assert_eq!(
            Outbound::Text("".into()).byte_len(),
            MIN_OUTBOUND_FRAME_BYTES
        );
        assert_eq!(
            Outbound::Close(1013, "slow".into()).byte_len(),
            MIN_OUTBOUND_FRAME_BYTES
        );
        assert_eq!(Outbound::Text("x".repeat(200).into()).byte_len(), 200);
        assert_eq!(Outbound::Pong(vec![0; 200]).byte_len(), 200);
        // Close payload is code (2) + reason once past the floor.
        assert_eq!(Outbound::Close(1013, "x".repeat(200)).byte_len(), 202);
    }

    #[test]
    fn empty_pong_flood_trips_outbound_budget() {
        // Peer ping spam: empty pongs used to charge 0 and
        // queue without bound behind a slow consumer. Now
        // each charges the frame minimum and the budget trips.
        let channel = Out::channel(3 * MIN_OUTBOUND_FRAME_BYTES);
        let out = channel.out;
        for _ in 0..3 {
            assert!(out.send(Outbound::Pong(Vec::new())).is_ok());
        }
        assert_eq!(out.queued_bytes(), 3 * MIN_OUTBOUND_FRAME_BYTES);
        assert!(out.send(Outbound::Pong(Vec::new())).is_err());
        assert!(out.state.overflowed.load(Ordering::SeqCst));
        // Writer drains one pong: release subtracts exactly
        // what the send charged.
        out.release(Outbound::Pong(Vec::new()).byte_len());
        assert_eq!(out.queued_bytes(), 2 * MIN_OUTBOUND_FRAME_BYTES);
        // Overflow latches for data frames, but Close still
        // passes — charged, so its later release pairs and
        // does not steal a sibling frame's reservation.
        assert!(out.send(Outbound::Pong(Vec::new())).is_err());
        let close = Outbound::Close(1013, "slow".into());
        let close_len = close.byte_len();
        assert!(out.send(close).is_ok());
        assert_eq!(out.queued_bytes(), 2 * MIN_OUTBOUND_FRAME_BYTES + close_len);
        out.release(close_len);
        assert_eq!(out.queued_bytes(), 2 * MIN_OUTBOUND_FRAME_BYTES);
    }

    #[test]
    fn outbound_send_to_dead_receiver_rolls_back_exactly() {
        // Regression: the tx-failure rollback subtracted `len`
        // from the pre-reservation counters, stealing a queued
        // sibling frame's reservation on both accounts.
        let global = GlobalOutbound::new(1 << 20);
        let channel = Out::channel_with_global(1 << 20, Some(global.clone()));
        let out = channel.out.clone();
        assert!(out.send(Outbound::Text("x".repeat(500).into())).is_ok());
        assert_eq!(out.queued_bytes(), 500);
        assert_eq!(global.queued_bytes(), 500);
        drop(channel.rx);
        assert!(out.send(Outbound::Text("y".repeat(300).into())).is_err());
        assert_eq!(out.queued_bytes(), 500, "rollback must not double-subtract");
        assert_eq!(global.queued_bytes(), 500);
    }

    #[test]
    fn global_outbound_budget_caps_across_sockets() {
        // Two sockets each far under their per-socket budget
        // still trip the daemon-wide account; only the
        // tripping sender overflows, release frees global
        // headroom, and Close still passes.
        let global = GlobalOutbound::new(3 * MIN_OUTBOUND_FRAME_BYTES);
        let a = Out::channel_with_global(1 << 20, Some(global.clone()));
        let b = Out::channel_with_global(1 << 20, Some(global.clone()));
        assert!(a.out.send(Outbound::Pong(Vec::new())).is_ok());
        assert!(a.out.send(Outbound::Pong(Vec::new())).is_ok());
        assert!(b.out.send(Outbound::Pong(Vec::new())).is_ok());
        assert_eq!(global.queued_bytes(), 3 * MIN_OUTBOUND_FRAME_BYTES);
        assert!(b.out.send(Outbound::Pong(Vec::new())).is_err());
        assert!(b.out.state.overflowed.load(Ordering::SeqCst));
        assert!(!a.out.state.overflowed.load(Ordering::SeqCst));
        // Drain on A frees the global account.
        a.out.release(MIN_OUTBOUND_FRAME_BYTES);
        assert_eq!(global.queued_bytes(), 2 * MIN_OUTBOUND_FRAME_BYTES);
        assert!(a.out.send(Outbound::Pong(Vec::new())).is_ok());
        assert_eq!(global.queued_bytes(), 3 * MIN_OUTBOUND_FRAME_BYTES);
        // Close bypasses refusal even at the global cap.
        assert!(a.out.send(Outbound::Close(1013, "slow".into())).is_ok());
        assert_eq!(
            MAX_GLOBAL_OUTBOUND_QUEUED_BYTES,
            4 * MAX_OUTBOUND_QUEUED_BYTES
        );
    }

    #[test]
    fn writer_exit_drains_queued_reservations_and_refuses_later_sends() {
        // Writer exits (close flushed, write stall/error,
        // abort) with frames still queued behind the close:
        // their reservations must return to the per-socket
        // and daemon-wide accounts, and later sends — Close
        // included — must refuse instead of charging a queue
        // nobody drains.
        let global = GlobalOutbound::new(1 << 20);
        let mut physical = Out::channel_with_global(1 << 20, Some(global.clone()));
        let mut channel = physical.out.channel_sharing_budget();
        physical
            .out
            .send(Outbound::Text("x".repeat(1000).into()))
            .expect("physical frame queues");
        physical
            .out
            .send(Outbound::Close(close_code::AUTH_FAILED, "evicted".into()))
            .expect("close queues behind it");
        channel
            .out
            .send(Outbound::Text("y".repeat(500).into()))
            .expect("channel frame queues on the shared budget");
        assert_eq!(global.queued_bytes(), 1000 + MIN_OUTBOUND_FRAME_BYTES + 500);

        physical
            .out
            .writer_state()
            .close_writer_queue(&mut physical.rx);
        // Physical queue drained and released; the channel
        // frame's reservation remains until its forwarder
        // runs (below).
        assert_eq!(global.queued_bytes(), 500);
        assert_eq!(physical.out.queued_bytes(), 500);
        assert!(physical.rx.try_recv().is_err(), "queue drained");

        // Later sends refuse without charging, Close included;
        // the channel sender sharing the dead budget too.
        assert!(physical.out.send(Outbound::Text("late".into())).is_err());
        assert!(physical
            .out
            .send(Outbound::Close(close_code::AUTH_FAILED, "late".into()))
            .is_err());
        assert!(channel.out.send(Outbound::Text("late".into())).is_err());
        assert_eq!(global.queued_bytes(), 500);

        // The forwarder's replacing send into the dead
        // physical queue releases the channel reservation.
        let frame = channel.rx.try_recv().expect("channel frame queued");
        let inner_len = frame.byte_len();
        assert!(physical
            .out
            .send_replacing(
                Outbound::Text("wrapped".into()),
                inner_len,
                &channel.out.state,
            )
            .is_err());
        assert_eq!(global.queued_bytes(), 0);
        assert_eq!(physical.out.queued_bytes(), 0);
    }

    #[tokio::test]
    async fn forge_slots_cap_per_session() {
        assert_eq!(MAX_FORGE_PER_SESSION, 2);
        assert_eq!(MAX_FORGE_GLOBAL, 8);
        let session = Arc::new(Mutex::new(SessionState::default()));
        let other = Arc::new(Mutex::new(SessionState::default()));
        let _a = forge_slots(&session).await.expect("first");
        let _b = forge_slots(&session).await.expect("second");
        assert!(
            forge_slots(&session).await.is_none(),
            "third forge op on one session must refuse"
        );
        assert!(
            forge_slots(&other).await.is_some(),
            "another session keeps its own forge slots"
        );
    }

    #[test]
    fn plugin_reload_config_reread_requires_identical_enabled_entry() {
        // The post-resolve re-read: only an identical, still
        // enabled entry may spawn. Disable / removal /
        // pluginsEnabled=false keep their typed codes; any
        // source, grant, settings, or unknown-key change
        // refuses as config-changed instead of spawning the
        // stale (possibly wider) entry resolved minutes ago.
        let entry_json = json!({
            "source": "git",
            "url": "https://example.invalid/plugin.git",
            "ref": "v1",
            "subdir": "plugins/echo",
            "enabled": true,
            "permissions": ["workspace.read", "daemon.read"],
            "settings": { "level": 1 }
        });
        let config = |plugins_enabled: bool, entry: Option<Value>| {
            let plugins = match entry {
                Some(entry) => json!({ "echo": entry }),
                None => json!({}),
            };
            serde_json::from_value::<agents_core::DaemonConfig>(json!({
                "version": 1,
                "pluginsEnabled": plugins_enabled,
                "plugins": plugins,
            }))
            .unwrap()
        };
        let expected = validate_plugin_reload_config(
            &mut config(true, Some(entry_json.clone())),
            "echo",
            None,
        )
        .unwrap();
        // Identical re-read passes and returns the fresh entry.
        let fresh = validate_plugin_reload_config(
            &mut config(true, Some(entry_json.clone())),
            "echo",
            Some(&expected),
        )
        .unwrap();
        assert_eq!(fresh.permissions, expected.permissions);
        assert_eq!(fresh.settings, expected.settings);

        for (plugins_enabled, entry, code) in [
            (false, Some(entry_json.clone()), "plugins_disabled"),
            (true, None, "plugin_not_found"),
        ] {
            let (got, _) = validate_plugin_reload_config(
                &mut config(plugins_enabled, entry),
                "echo",
                Some(&expected),
            )
            .unwrap_err();
            assert_eq!(got, code);
        }
        let mut disabled = entry_json.clone();
        disabled["enabled"] = json!(false);
        let (code, _) = validate_plugin_reload_config(
            &mut config(true, Some(disabled)),
            "echo",
            Some(&expected),
        )
        .unwrap_err();
        assert_eq!(code, "plugins_disabled");

        // Every consumed field changing mid-resolve refuses.
        for mutate in [
            |e: &mut Value| e["source"] = json!("directory"),
            |e: &mut Value| e["path"] = json!("/elsewhere"),
            |e: &mut Value| e["url"] = json!("https://example.invalid/other.git"),
            |e: &mut Value| e["ref"] = json!("v2"),
            |e: &mut Value| e["subdir"] = json!("plugins/other"),
            // Narrowed grant: the stale entry is wider.
            |e: &mut Value| e["permissions"] = json!(["workspace.read"]),
            // Grant dropped entirely (would grant everything
            // the manifest requests on a fresh reload).
            |e: &mut Value| {
                e.as_object_mut().unwrap().remove("permissions");
            },
            |e: &mut Value| e["settings"] = json!({ "level": 2 }),
            |e: &mut Value| {
                e.as_object_mut().unwrap().remove("settings");
            },
            |e: &mut Value| e["futureKey"] = json!(true),
        ] {
            let mut changed = entry_json.clone();
            mutate(&mut changed);
            let (code, message) = validate_plugin_reload_config(
                &mut config(true, Some(changed)),
                "echo",
                Some(&expected),
            )
            .unwrap_err();
            assert_eq!(code, "plugin_error", "{message}");
            assert!(message.contains("config changed"), "{message}");
        }

        // First-read gate: typo'd entry refuses before resolve.
        let mut typo = entry_json.clone();
        typo["permission"] = json!([]);
        let (code, message) =
            validate_plugin_reload_config(&mut config(true, Some(typo)), "echo", None).unwrap_err();
        assert_eq!(code, "plugin_error");
        assert!(message.contains("near-miss"), "{message}");
    }

    #[tokio::test]
    async fn plugin_reload_slots_cap_and_permits_held_until_git_exits() {
        // Two reloads resolving against a git endpoint that
        // accepts and then never answers (clone stuck in
        // flight): both per-session slots stay spent while
        // the blocking git work runs, a third reload refuses,
        // and cancelling the tokens group-kills the git
        // processes so the reloads settle promptly and the
        // slots return — abort/disconnect churn cannot free
        // the permits while git is detached.
        assert_eq!(MAX_PLUGIN_RELOAD_PER_SESSION, 2);
        assert_eq!(MAX_PLUGIN_RELOAD_GLOBAL, 8);
        let home = tempfile::tempdir().unwrap();
        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let ctx = RpcContext {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: Arc::new(AuthManager::new(home.path().to_path_buf(), None)),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        // Held git endpoint: accept and keep the sockets open
        // without speaking the git protocol.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (accepted_tx, mut accepted_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let held = std::thread::spawn(move || {
            let mut sockets = Vec::new();
            for _ in 0..MAX_PLUGIN_RELOAD_PER_SESSION {
                match listener.accept() {
                    Ok((socket, _)) => {
                        sockets.push(socket);
                        let _ = accepted_tx.send(());
                    }
                    Err(_) => break,
                }
            }
            // Hold until the test process moves on; the
            // sockets close when this thread is detached at
            // test end (git is already cancelled by then).
            std::thread::sleep(std::time::Duration::from_secs(30));
            drop(sockets);
        });
        let session = Arc::new(Mutex::new(SessionState::default()));
        let epoch = Arc::new(std::sync::atomic::AtomicU64::new(1));
        let mut cancels = Vec::new();
        let mut tasks = Vec::new();
        for plugin_id in ["echo-a", "echo-b"] {
            let permits = plugin_reload_slots(&session)
                .await
                .expect("reload slot within cap");
            let entry: agents_core::PluginSourceConfig = serde_json::from_value(json!({
                "source": "git",
                "url": format!("git://127.0.0.1:{port}/plugin.git"),
                "enabled": true,
            }))
            .unwrap();
            let guard = agents_core::CommitGuard::new(
                CommitGate::new(),
                agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
            );
            let cancel = agents_core::subprocess::CancelToken::new();
            cancels.push(cancel.clone());
            let ctx = ctx.clone();
            tasks.push(tokio::spawn(async move {
                plugin_reload_gated(ctx, plugin_id.to_string(), entry, guard, cancel, permits).await
            }));
        }
        // Both git clones are in flight against the held
        // endpoint; the per-session cap is spent.
        for _ in 0..MAX_PLUGIN_RELOAD_PER_SESSION {
            tokio::time::timeout(std::time::Duration::from_secs(30), accepted_rx.recv())
                .await
                .expect("git clone connects in time")
                .expect("git clone connected");
        }
        assert!(
            plugin_reload_slots(&session).await.is_none(),
            "third reload on one session must refuse while resolves run"
        );
        // Handler abort cancels the tokens: git is killed,
        // reloads settle as cancelled promptly (not 300s),
        // and only then do the permits return.
        for cancel in &cancels {
            cancel.cancel();
        }
        for task in tasks {
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(30), task)
                .await
                .expect("cancelled reload settles promptly")
                .expect("reload task");
            let (code, message) = outcome.unwrap_err();
            assert_eq!(code, "plugin_error", "{message}");
            assert!(message.contains("cancelled"), "{message}");
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if let Some(permits) = plugin_reload_slots(&session).await {
                drop(permits);
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "reload slots never released after git exit"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(held);
    }

    #[tokio::test]
    async fn forge_permits_held_by_blocking_closure_across_abort() {
        // Disconnect/evict aborts the async forge task, but
        // abort cannot recall the started `spawn_blocking`
        // closure running the forge CLI. The permits live in
        // that closure, so the per-session cap stays spent
        // until the CLI exits — disconnect churn cannot
        // bypass the cap while CLIs pile up. All three forge
        // helpers share the shape; exercise each.
        macro_rules! check_forge {
            ($rpc:ident, $extra:expr) => {{
                let session = Arc::new(Mutex::new(SessionState::default()));
                let out = Out::channel(1 << 20).out;
                // Tokio channel: awaiting it yields the
                // current-thread test runtime so the spawned
                // forge tasks can run to their blocking
                // closures (a blocking recv would starve them).
                let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
                let mut release_txs = Vec::new();
                let mut tasks = Vec::new();
                for _ in 0..MAX_FORGE_PER_SESSION {
                    let session = session.clone();
                    let out = out.clone();
                    let started_tx = started_tx.clone();
                    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                    release_txs.push(release_tx);
                    tasks.push(tokio::spawn(async move {
                        $rpc(
                            &session,
                            &out,
                            Some("r"),
                            "forge.test",
                            $extra,
                            move |_client| {
                                let _ = started_tx.send(());
                                // Stand in for the running CLI:
                                // block until the test releases.
                                let _ = release_rx.recv();
                                Ok(json!({}))
                            },
                        )
                        .await;
                    }));
                }
                // Both operations are inside the blocking
                // closure (permits acquired, CLI "running").
                for _ in 0..MAX_FORGE_PER_SESSION {
                    tokio::time::timeout(std::time::Duration::from_secs(60), started_rx.recv())
                        .await
                        .expect("forge operation started in time")
                        .expect("forge operation started");
                }
                for task in &tasks {
                    task.abort();
                }
                for task in tasks {
                    assert!(task.await.unwrap_err().is_cancelled());
                }
                assert!(
                    forge_slots(&session).await.is_none(),
                    "aborted forge tasks must not release slots while the CLI still runs"
                );
                for release_tx in release_txs {
                    let _ = release_tx.send(());
                }
                // Slots return once the closures exit.
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
                loop {
                    if let Some(permits) = forge_slots(&session).await {
                        drop(permits);
                        break;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "forge slots never released after CLI exit"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }};
        }
        check_forge!(forge_rpc, None);
        // gitlab/gitea helpers take no host argument; the
        // macro's extra slot is unused there, so call them
        // through a shim with the same shape.
        async fn gitlab_shim<F>(
            session: &Arc<Mutex<SessionState>>,
            out: &Out,
            request_id: Option<&str>,
            rpc_name: &str,
            _host: Option<String>,
            operation: F,
        ) where
            F: FnOnce(&agents_core::forge_gitlab::GitLabClient) -> agents_core::Result<Value>
                + Send
                + 'static,
        {
            gitlab_rpc(session, out, request_id, rpc_name, operation).await
        }
        async fn gitea_shim<F>(
            session: &Arc<Mutex<SessionState>>,
            out: &Out,
            request_id: Option<&str>,
            rpc_name: &str,
            _host: Option<String>,
            operation: F,
        ) where
            F: FnOnce(&agents_core::forge_gitea::GiteaClient) -> agents_core::Result<Value>
                + Send
                + 'static,
        {
            gitea_rpc(session, out, request_id, rpc_name, operation).await
        }
        check_forge!(gitlab_shim, None);
        check_forge!(gitea_shim, None);
    }

    #[tokio::test]
    async fn global_long_rpc_cap_refuses_across_sessions() {
        // The daemon-wide semaphore is shared: sessions that
        // are each far under the per-session cap still refuse
        // once the global cap is held, and admission resumes
        // when a spawned task's permits drop.
        assert_eq!(MAX_LONG_RPCS_PER_SESSION, 16);
        assert_eq!(MAX_GLOBAL_LONG_RPCS, 64);
        let global = Arc::new(tokio::sync::Semaphore::new(2));
        let session_a = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let session_b = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let session_c = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let permits_a = try_admit_long_rpc(&session_a, &global).await.unwrap();
        let permits_b = try_admit_long_rpc(&session_b, &global).await.unwrap();
        // A third session (or a virtual channel's session)
        // is refused daemon-wide, not per-connection.
        assert_eq!(
            try_admit_long_rpc(&session_c, &global).await.err(),
            Some("too many long RPCs in flight on this daemon")
        );
        // Even a session already holding one cannot exceed it.
        assert_eq!(
            try_admit_long_rpc(&session_a, &global).await.err(),
            Some("too many long RPCs in flight on this daemon")
        );
        drop(permits_b);
        let _permits_c = try_admit_long_rpc(&session_c, &global).await.unwrap();
        drop(permits_a);
    }

    #[tokio::test]
    async fn clone_charge_refuses_before_cloning_and_releases() {
        // The `host.call` params clone (and spawned body
        // clones) pay their retained estimate against the
        // inbound budgets before the clone is made: a second
        // retained clone past the budget refuses with
        // nothing extra charged, and dropping the guards
        // releases the charge for the next clone.
        let global_inbound = GlobalInbound::new(1024 * 1024);
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let params = json!({ "blob": "x".repeat(600 * 1024) });
        let guards = try_charge_clone(&global_inbound, &session, &params)
            .await
            .expect("first clone fits");
        let charged = global_inbound.used_bytes();
        assert!(charged > 600 * 1024, "{charged}");
        let err = try_charge_clone(&global_inbound, &session, &params)
            .await
            .expect_err("second retained clone exceeds the budget");
        assert_eq!(err, "daemon inbound budget exceeded; retry");
        assert_eq!(
            global_inbound.used_bytes(),
            charged,
            "refusal charged nothing"
        );
        drop(guards);
        assert_eq!(global_inbound.used_bytes(), 0);
        let _guards = try_charge_clone(&global_inbound, &session, &params)
            .await
            .expect("clone fits again after release");
    }

    /// Context whose mock provider hangs each turn for
    /// `run_delay`, with a small daemon-wide long-RPC cap so a
    /// test can fill it with detached initial turns.
    async fn create_prompt_ctx(
        home: &std::path::Path,
        global_slots: usize,
        run_delay: std::time::Duration,
    ) -> RpcContext {
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.to_path_buf()));
        core.register_provider(Arc::new(
            agents_providers::MockClient::new().with_run_delay(run_delay),
        ))
        .await;
        core.start().await.expect("core starts");
        let hosts = Arc::new(agents_core::HostRegistry::new(home));
        RpcContext {
            core,
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: Arc::new(AuthManager::new(home.to_path_buf(), None)),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.to_path_buf(),
                home,
                &home.join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(global_slots)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        }
    }

    fn create_prompt_session() -> Arc<Mutex<SessionState>> {
        Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: [PERM_WORKSPACE_WRITE.to_string()].into_iter().collect(),
            ..Default::default()
        }))
    }

    #[tokio::test]
    async fn detached_commit_completes_after_handler_abort_post_claim() {
        // The config-update shape: claim, commit, then a
        // second step (registry reload) that must run even
        // though the requesting handler is aborted between
        // the steps.
        let steps = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let op_steps = steps.clone();
        let handler = tokio::spawn(run_detached_commit(move |gate| async move {
            assert!(gate.claim(), "first claim wins");
            op_steps.lock().unwrap().push("patched");
            let _ = ready_tx.send(());
            let _ = release_rx.await;
            op_steps.lock().unwrap().push("reloaded");
        }));
        ready_rx.await.unwrap();
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        let _ = release_tx.send(());
        // The detached task finishes the reload despite the abort.
        wait_until(
            || async { steps.lock().unwrap().len() == 2 },
            "detached reload never finished",
        )
        .await;
        assert_eq!(*steps.lock().unwrap(), vec!["patched", "reloaded"]);
    }

    #[tokio::test]
    async fn detached_commit_aborted_before_claim_commits_nothing() {
        // Queued behind a lock when its handler is aborted
        // (authority revoked): the claim must fail and nothing
        // may commit afterwards.
        let steps = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let op_steps = steps.clone();
        let handler = tokio::spawn(run_detached_commit(move |gate| async move {
            let _ = ready_tx.send(());
            let _ = release_rx.await;
            if gate.claim() {
                op_steps.lock().unwrap().push("patched");
            }
            let _ = done_tx.send(());
        }));
        ready_rx.await.unwrap();
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        let _ = release_tx.send(());
        done_rx.await.unwrap();
        assert!(
            steps.lock().unwrap().is_empty(),
            "cancelled update committed"
        );
    }

    #[tokio::test]
    async fn config_update_queued_behind_lock_cancelled_by_abort_applies_nothing() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        // Hold the config lock so the update queues pre-claim,
        // then abort its handler: the patch must never land.
        let lock_guard = ctx.config_update_lock.clone().lock_owned().await;
        let update_ctx = ctx.clone();
        let epoch = agents_core::AuthorityEpochSnapshot::capture(Arc::new(
            std::sync::atomic::AtomicU64::new(0),
        ));
        let waiters = counter(&ctx.commit_counters.waiters);
        let finished = counter(&ctx.commit_counters.finished);
        let handler = tokio::spawn(DETACHED_COUNTERS.scope(
            ctx.commit_counters.clone(),
            run_detached_commit(move |gate| {
                apply_daemon_config_update(
                    update_ctx,
                    json!({"agents": {"providers": {"claude": {"label": "Nope"}}}}),
                    gate,
                    epoch,
                )
            }),
        ));
        // The detached unit started and queues behind the
        // lock (its claim is inside the flock past it).
        wait_detached(
            &ctx.commit_counters.waiters,
            waiters,
            "config update never queued",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(lock_guard);
        // The detached unit ran to completion: its claim
        // refused, so nothing patched.
        wait_detached(
            &ctx.commit_counters.finished,
            finished,
            "config update never finished",
        )
        .await;
        let view = ctx.core.daemon_config_view_async().await.unwrap();
        assert!(
            view.config["agents"]["providers"]["claude"]["label"].is_null(),
            "aborted queued update patched config: {}",
            view.config
        );
        // A non-aborted provider patch still commits, reloads,
        // and classifies the registry path applied.
        let epoch = agents_core::AuthorityEpochSnapshot::capture(Arc::new(
            std::sync::atomic::AtomicU64::new(0),
        ));
        let result = run_detached_commit(|gate| {
            apply_daemon_config_update(
                ctx.clone(),
                json!({"agents": {"providers": {"claude": {"label": "Claude 2"}}}}),
                gate,
                epoch,
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert!(
            result
                .applied
                .contains(&"agents.providers.claude.label".to_string()),
            "applied: {:?}",
            result.applied
        );
        assert!(
            result.restart_required.is_empty(),
            "{:?}",
            result.restart_required
        );
        let view = ctx.core.daemon_config_view_async().await.unwrap();
        assert_eq!(
            view.config["agents"]["providers"]["claude"]["label"],
            json!("Claude 2")
        );
        assert!(
            view.restart_required.is_empty(),
            "{:?}",
            view.restart_required
        );
    }

    /// Dispatch one `agent.create` with an initial prompt and
    /// return its response/error frame.
    async fn dispatch_create_with_prompt(
        ctx: &RpcContext,
        session: &Arc<Mutex<SessionState>>,
        channel: &mut OutChannel,
        cwd: &std::path::Path,
        request_id: &str,
        prompt: &str,
    ) -> Value {
        dispatch_admitted(
            ctx,
            session,
            &channel.out,
            "agent.create.request",
            Some(request_id),
            &json!({
                "provider": "mock",
                "cwd": cwd.to_string_lossy(),
                "prompt": prompt,
            }),
        )
        .await;
        loop {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(60), channel.rx.recv())
                .await
                .expect("create response in time")
                .expect("outbound channel open");
            if let Outbound::Text(text) = frame {
                let value: Value = serde_json::from_str(&text).expect("JSON frame");
                if value["requestId"] == request_id {
                    return value;
                }
            }
        }
    }

    /// Poll `pred` until it holds, with a generous deadline:
    /// condition waits on observable signals replace fixed
    /// sleeps in abort-timing tests, whose fixed windows
    /// (600ms to reach a flock queue, 4s for a bcrypt commit)
    /// flaked under load and could pass vacuously when the
    /// unit under test had not reached the state being
    /// asserted about.
    async fn wait_until<F, Fut>(mut pred: F, what: &str)
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if pred().await {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "{what}");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// Condition-wait on a detached-commit counter passing
    /// `baseline` (snapshot before spawning the handler).
    async fn wait_detached(counter: &std::sync::atomic::AtomicUsize, baseline: usize, what: &str) {
        wait_until(
            || async { counter.load(std::sync::atomic::Ordering::SeqCst) > baseline },
            what,
        )
        .await;
    }

    fn counter(counter: &std::sync::atomic::AtomicUsize) -> usize {
        counter.load(std::sync::atomic::Ordering::SeqCst)
    }

    async fn wait_for_slots(ctx: &RpcContext, available: usize, inbound_used: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if ctx.global_long_rpc_slots.available_permits() == available
                && ctx.global_inbound.used_bytes() == inbound_used
            {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "slots never settled: available={} inbound_used={} \
                 (want available={available} inbound_used={inbound_used})",
                ctx.global_long_rpc_slots.available_permits(),
                ctx.global_inbound.used_bytes(),
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn mutating_inline_clone_charged_against_inbound_budgets() {
        // Regression: the mutating-inline spawn cloned the
        // body uncharged, so a dense-junk prompt duplicated
        // its `Value` tree beside the original frame's parse
        // charge past either inbound budget. The clone now
        // charges global + physical before cloning: past
        // either budget the answer is `resource_limit` and
        // the handler does not run (a run would answer
        // `agent_not_found` for this agent id, as the small
        // prompt at the end shows).
        let home = tempfile::tempdir().unwrap();
        let mut ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let session = create_prompt_session();
        let physical = GlobalInbound::new(4096);
        session.lock().await.physical_inbound = Some(physical.clone());
        let dense_prompt = json!({
            "agentId": "no-such-agent",
            "prompt": "hi",
            "junk": Value::Array(vec![Value::Array(vec![]); 1_000]),
        });
        async fn dispatch_prompt(
            ctx: &RpcContext,
            session: &Arc<Mutex<SessionState>>,
            body: &Value,
        ) -> Value {
            let mut channel = Out::channel(1 << 20);
            dispatch_admitted(
                ctx,
                session,
                &channel.out,
                "agent.prompt.request",
                Some("req-1"),
                body,
            )
            .await;
            match tokio::time::timeout(std::time::Duration::from_secs(10), channel.rx.recv()).await
            {
                Ok(Some(Outbound::Text(text))) => serde_json::from_str(&text).unwrap(),
                other => panic!("expected prompt reply, got {other:?}"),
            }
        }

        // Small physical budget: the dense clone refuses on
        // the connection account and the global charge taken
        // first is released, leaving neither account charged.
        let refused = dispatch_prompt(&ctx, &session, &dense_prompt).await;
        assert_eq!(refused["error"]["code"], "resource_limit", "{refused}");
        assert!(
            refused["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("connection inbound budget")),
            "{refused}"
        );
        assert_eq!(ctx.global_inbound.used_bytes(), 0);
        assert_eq!(physical.used_bytes(), 0);

        // Small global budget (physical roomy): the same
        // clone refuses on the daemon account instead.
        let roomy_physical = GlobalInbound::new(MAX_PHYSICAL_INBOUND_BYTES);
        session.lock().await.physical_inbound = Some(roomy_physical.clone());
        ctx.global_inbound = GlobalInbound::new(4096);
        let refused = dispatch_prompt(&ctx, &session, &dense_prompt).await;
        assert_eq!(refused["error"]["code"], "resource_limit", "{refused}");
        assert!(
            refused["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("daemon inbound budget")),
            "{refused}"
        );
        assert_eq!(ctx.global_inbound.used_bytes(), 0);
        assert_eq!(roomy_physical.used_bytes(), 0);

        // A prompt whose clone fits both budgets reaches the
        // handler (`agent_not_found`), and its clone charge
        // is released when the handler settles.
        ctx.global_inbound = GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES);
        let reply = dispatch_prompt(
            &ctx,
            &session,
            &json!({ "agentId": "no-such-agent", "prompt": "hi" }),
        )
        .await;
        assert_eq!(reply["error"]["code"], "agent_not_found", "{reply}");
        assert_eq!(ctx.global_inbound.used_bytes(), 0);
        assert_eq!(roomy_physical.used_bytes(), 0);
        let _ = ctx.core.stop().await;
    }

    #[tokio::test]
    async fn list_responses_bound_materialization_before_serialization() {
        // Regression: agent.list, schedule.list, and
        // agent.timeline.set_subscription materialized the
        // full response before `send`'s capped writer refused
        // it at the outbound budget. An oversize list now
        // trips overflow while building (no frame queued,
        // charges released), and a busy shared budget
        // answers retryable resource_limit instead.
        let home = tempfile::tempdir().unwrap();
        let mut ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: [
                PERM_WORKSPACE_READ.to_string(),
                PERM_WORKSPACE_WRITE.to_string(),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }));

        async fn dispatch_reply(
            ctx: &RpcContext,
            session: &Arc<Mutex<SessionState>>,
            channel: &mut OutChannel,
            msg_type: &str,
            body: &Value,
        ) -> Value {
            dispatch_admitted(ctx, session, &channel.out, msg_type, Some("req-1"), body).await;
            match tokio::time::timeout(std::time::Duration::from_secs(10), channel.rx.recv()).await
            {
                Ok(Some(Outbound::Text(text))) => serde_json::from_str(&text).unwrap(),
                other => panic!("expected {msg_type} reply, got {other:?}"),
            }
        }
        async fn dispatch_overflow(
            ctx: &RpcContext,
            session: &Arc<Mutex<SessionState>>,
            channel: &mut OutChannel,
            msg_type: &str,
            body: &Value,
        ) {
            dispatch_admitted(ctx, session, &channel.out, msg_type, Some("req-1"), body).await;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while !*channel.overflow_rx.borrow() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "{msg_type} never tripped overflow"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            while let Ok(frame) = channel.rx.try_recv() {
                assert!(
                    !matches!(frame, Outbound::Text(_)),
                    "oversize {msg_type} must not queue a frame: {frame:?}"
                );
            }
        }

        // Two agents with near-cap metadata and three
        // schedules with large prompts: each list response
        // is far past an 8 KiB outbound budget.
        let mut agent_id = String::new();
        for _ in 0..2 {
            let mut channel = Out::channel(1 << 20);
            let created = dispatch_reply(
                &ctx,
                &session,
                &mut channel,
                "agent.create.request",
                &json!({
                    "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                }),
            )
            .await;
            agent_id = created["payload"]["agent"]["id"]
                .as_str()
                .unwrap_or_else(|| panic!("agent created: {created}"))
                .to_string();
            let mut channel = Out::channel(1 << 20);
            let updated = dispatch_reply(
                &ctx,
                &session,
                &mut channel,
                "agent.metadata.update.request",
                &json!({
                    "agentId": agent_id,
                    "metadata": { "blob": "x".repeat(60 * 1024) },
                }),
            )
            .await;
            assert!(
                updated["payload"]["agent"]["metadata"]["blob"]
                    .as_str()
                    .is_some_and(|blob| blob.len() == 60 * 1024),
                "metadata stored: {updated}"
            );
        }
        for _ in 0..3 {
            ctx.core
                .create_schedule(
                    "x".repeat(64 * 1024),
                    agents_core::ScheduleCadence::Every { every_ms: 60_000 },
                    agents_core::ScheduleTarget::Agent {
                        agent_id: agent_id.clone(),
                    },
                )
                .await
                .unwrap();
        }

        let mut channel = Out::channel(8192);
        dispatch_overflow(
            &ctx,
            &session,
            &mut channel,
            "agent.list.request",
            &json!({}),
        )
        .await;
        let mut channel = Out::channel(8192);
        dispatch_overflow(
            &ctx,
            &session,
            &mut channel,
            "schedule.list.request",
            &json!({}),
        )
        .await;
        // Duplicate subscription entries each keep a result
        // row; 512 of them overflow an 8 KiB budget while
        // building, not after materializing all of them.
        let subscriptions: Vec<Value> = (0..512).map(|_| json!({ "agentId": agent_id })).collect();
        let mut channel = Out::channel(8192);
        dispatch_overflow(
            &ctx,
            &session,
            &mut channel,
            "agent.timeline.set_subscription.request",
            &json!({ "subscriptions": subscriptions }),
        )
        .await;

        // Roomy outbound, tiny shared budget: schedule.list
        // refuses retryable instead of closing, and the
        // refused build charges nothing.
        ctx.global_inbound = GlobalInbound::new(4096);
        let mut channel = Out::channel(1 << 20);
        let refused = dispatch_reply(
            &ctx,
            &session,
            &mut channel,
            "schedule.list.request",
            &json!({}),
        )
        .await;
        assert_eq!(refused["error"]["code"], "resource_limit", "{refused}");
        assert!(!*channel.overflow_rx.borrow());
        ctx.global_inbound = GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES);

        // The same lists still answer whole when they fit.
        let mut channel = Out::channel(1 << 20);
        let listed = dispatch_reply(
            &ctx,
            &session,
            &mut channel,
            "schedule.list.request",
            &json!({}),
        )
        .await;
        assert_eq!(
            listed["payload"]["schedules"].as_array().map(Vec::len),
            Some(3),
            "{listed}"
        );
        let mut channel = Out::channel(1 << 20);
        let listed = dispatch_reply(
            &ctx,
            &session,
            &mut channel,
            "agent.list.request",
            &json!({}),
        )
        .await;
        assert_eq!(
            listed["payload"]["agents"].as_array().map(Vec::len),
            Some(2),
            "{listed}"
        );
        let _ = ctx.core.stop().await;
    }

    #[tokio::test]
    async fn create_rejects_initial_prompt_field() {
        // `initialPrompt` is not an agent.create field (the
        // initial prompt is `prompt`; docs/hub.md once named
        // it): a non-null value rejects before creation instead
        // of silently dropping the turn, null counts as absent.
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let session = create_prompt_session();
        let mut channel = Out::channel(1 << 20);
        for (request_id, initial, expect_error) in [
            ("r-initial", json!("do it"), true),
            ("r-initial-null", json!(null), false),
        ] {
            dispatch_admitted(
                &ctx,
                &session,
                &channel.out,
                "agent.create.request",
                Some(request_id),
                &json!({
                    "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                    "initialPrompt": initial,
                }),
            )
            .await;
            let frame = loop {
                let frame =
                    tokio::time::timeout(std::time::Duration::from_secs(10), channel.rx.recv())
                        .await
                        .expect("create response in time")
                        .expect("outbound channel open");
                if let Outbound::Text(text) = frame {
                    let value: Value = serde_json::from_str(&text).expect("JSON frame");
                    if value["requestId"] == request_id {
                        break value;
                    }
                }
            };
            if expect_error {
                assert_eq!(frame["type"], "rpc_error", "{frame}");
                assert_eq!(frame["error"]["code"], "invalid_request", "{frame}");
                assert!(
                    frame["error"]["message"]
                        .as_str()
                        .is_some_and(|m| m.contains("'initialPrompt'") && m.contains("'prompt'")),
                    "{frame}"
                );
                assert!(
                    ctx.core.list_snapshots_async(true, true).await.is_empty(),
                    "rejected create left a record behind"
                );
            } else {
                assert_eq!(frame["type"], "agent.create.response", "{frame}");
                assert_eq!(ctx.core.list_snapshots_async(true, true).await.len(), 1);
            }
        }
        let _ = ctx.core.stop().await;
    }

    #[tokio::test]
    async fn create_with_prompt_refused_when_detached_turn_slots_full() {
        // Two daemon-wide slots: the first create+prompt holds
        // both transiently (create handler + detached initial
        // turn), then the hanging turn keeps one. The second
        // create+prompt takes the last slot for its handler
        // and cannot admit its detached turn, so it refuses
        // with `resource_limit` before creating — no orphan
        // record whose prompt never runs, and no unbounded
        // detached turn past the cap.
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 2, std::time::Duration::from_secs(60)).await;
        let session = create_prompt_session();
        let mut channel = Out::channel(1 << 20);

        let created = dispatch_create_with_prompt(
            &ctx,
            &session,
            &mut channel,
            home.path(),
            "r-create-1",
            "first",
        )
        .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let agent_id = created["payload"]["agent"]["id"]
            .as_str()
            .expect("agent id")
            .to_string();
        // Handler permit + body charge released; the hanging
        // initial turn holds one slot and the prompt charge.
        wait_for_slots(&ctx, 1, "first".len() + 64).await;

        let refused = dispatch_create_with_prompt(
            &ctx,
            &session,
            &mut channel,
            home.path(),
            "r-create-2",
            "second",
        )
        .await;
        assert_eq!(refused["type"], "rpc_error", "{refused}");
        assert_eq!(refused["error"]["code"], "resource_limit", "{refused}");
        let agents = ctx.core.list_snapshots_async(true, true).await;
        assert_eq!(agents.len(), 1, "refused create left a record behind");
        assert_eq!(agents[0].record.id, agent_id);

        evict_session_state(&session).await;
        wait_for_slots(&ctx, 2, 0).await;
        let _ = ctx.core.stop().await;
    }

    #[tokio::test]
    async fn workspace_list_does_not_block_ping() {
        // `workspace.list` refreshes external state and
        // derives `forgeWeb` per workspace (a git spawn plus
        // an `ssh -G` alias resolution each here): as a long
        // RPC it runs spawned under the caps, so a ping
        // pipelined behind it answers first instead of
        // head-of-line blocking on the connection reader.
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        // Plant 16 workspaces a secondary process created,
        // each a minimal git dir whose origin is a distinct
        // SSH alias (distinct so alias caching cannot
        // collapse the derivations into one spawn).
        let mut records = Vec::new();
        for i in 0..16 {
            let ws = home.path().join(format!("ws-{i}"));
            let git_dir = ws.join(".git");
            std::fs::create_dir_all(git_dir.join("objects")).unwrap();
            std::fs::create_dir_all(git_dir.join("refs")).unwrap();
            std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/main\n").unwrap();
            std::fs::write(
                git_dir.join("config"),
                format!("[remote \"origin\"]\n\turl = git@list-ping-alias-{i}:me/repo.git\n"),
            )
            .unwrap();
            records.push(json!({
                "workspaceId": format!("ws-list-{i}"),
                "projectId": "prj-list",
                "cwd": ws.to_string_lossy(),
                "kind": "directory",
                "displayName": format!("ws-{i}"),
                "createdAt": "2026-01-01T00:00:00Z",
                "updatedAt": "2026-01-01T00:00:00Z",
            }));
        }
        let projects = home.path().join("projects");
        std::fs::create_dir_all(&projects).unwrap();
        std::fs::write(
            projects.join("workspaces.json"),
            serde_json::to_string(&records).unwrap(),
        )
        .unwrap();

        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: [
                PERM_WORKSPACE_READ.to_string(),
                PERM_DAEMON_READ.to_string(),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }));
        let mut channel = Out::channel(1 << 20);
        dispatch_admitted(
            &ctx,
            &session,
            &channel.out,
            "workspace.list.request",
            Some("r-list"),
            &json!({}),
        )
        .await;
        // The list holds one long-RPC slot while in flight.
        assert_eq!(ctx.global_long_rpc_slots.available_permits(), 63);
        dispatch_admitted(&ctx, &session, &channel.out, "ping", None, &json!({})).await;

        let mut frames = Vec::new();
        while frames.len() < 2 {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(30), channel.rx.recv())
                .await
                .expect("list and pong arrive")
                .expect("outbound channel open");
            if let Outbound::Text(text) = frame {
                frames.push(serde_json::from_str::<Value>(&text).unwrap());
            }
        }
        assert_eq!(
            frames[0]["type"], "pong",
            "ping blocked behind list: {frames:?}"
        );
        assert_eq!(frames[1]["type"], "workspace.list.response", "{frames:?}");
        assert_eq!(frames[1]["requestId"], "r-list");
        assert_eq!(
            frames[1]["payload"]["workspaces"].as_array().map(Vec::len),
            Some(16),
            "{frames:?}"
        );
        // Slot released once the list settles.
        wait_for_slots(&ctx, 64, 0).await;
        let _ = ctx.core.stop().await;
    }

    #[tokio::test]
    async fn evict_aborts_create_initial_turn_and_releases_permit() {
        // The detached initial turn is registered like any
        // long RPC: evicting the session mid-turn aborts it
        // (the core settles the agent to error instead of the
        // mock reply landing a minute later) and releases the
        // permit pair + inbound charge it held.
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 2, std::time::Duration::from_secs(60)).await;
        let session = create_prompt_session();
        let mut channel = Out::channel(1 << 20);

        let created = dispatch_create_with_prompt(
            &ctx,
            &session,
            &mut channel,
            home.path(),
            "r-create",
            "hang please",
        )
        .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let agent_id = created["payload"]["agent"]["id"]
            .as_str()
            .expect("agent id")
            .to_string();
        wait_for_slots(&ctx, 1, "hang please".len() + 64).await;
        // The turn is actually in flight before eviction.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let snapshot = ctx.core.snapshot_async(&agent_id).await.expect("agent");
            if agents_core::agent_status_wire(snapshot.record.last_status) == "running" {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "initial turn never reached running: {:?}",
                snapshot.record.last_status
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        evict_session_state(&session).await;
        wait_for_slots(&ctx, 2, 0).await;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let snapshot = ctx.core.snapshot_async(&agent_id).await.expect("agent");
            if agents_core::agent_status_wire(snapshot.record.last_status) == "error" {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "aborted initial turn never settled: {:?}",
                snapshot.record.last_status
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let _ = ctx.core.stop().await;
    }

    /// Abort host.remove while its registry commit queues on
    /// the hosts flock: the gate + epoch claim inside the
    /// flock, so the abort cancels the still-pending commit
    /// and the registration survives (claiming before the
    /// flock wait let a revoked/aborted session remove it).
    /// A later un-aborted remove still commits + invalidates.
    #[cfg(unix)]
    #[tokio::test]
    async fn host_remove_abort_during_registry_flock_hold_removes_nothing() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let host = ctx
            .hosts
            .add_async(
                "local".to_string(),
                "dest".to_string(),
                None,
                agents_core::HostTarget {
                    kind: "direct".to_string(),
                    url: "ws://127.0.0.1:9".to_string(),
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .await
            .unwrap();
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: [PERM_TUNNEL_MANAGE.to_string()].into_iter().collect(),
            ..Default::default()
        }));
        let lock_path = agents_fs::file_lock::lock_path_for(&home.path().join("hosts.json"));
        let held =
            agents_fs::file_lock::FileLock::acquire(&lock_path, std::time::Duration::from_secs(1))
                .unwrap();
        let waiters = counter(&ctx.commit_counters.waiters);
        let finished = counter(&ctx.commit_counters.finished);
        let handler = {
            let (ctx, session) = (ctx.clone(), session.clone());
            let out = Out::channel(1 << 20).out;
            let registration_id = host.registration_id.clone();
            tokio::spawn(async move {
                dispatch_admitted_inner(
                    &ctx,
                    &session,
                    &out,
                    "host.remove.request",
                    Some("r-host-remove"),
                    &json!({ "registrationId": registration_id }),
                )
                .await
            })
        };
        wait_detached(
            &ctx.commit_counters.waiters,
            waiters,
            "host.remove never queued",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        // The detached unit finished: its claim inside the
        // flock refused, so nothing removed.
        wait_detached(
            &ctx.commit_counters.finished,
            finished,
            "host.remove never finished",
        )
        .await;
        assert_eq!(
            ctx.hosts.list_async().await.unwrap().len(),
            1,
            "aborted host.remove removed the registration"
        );
        // Positive control: an un-aborted remove commits.
        let out = Out::channel(1 << 20).out;
        dispatch_admitted_inner(
            &ctx,
            &session,
            &out,
            "host.remove.request",
            Some("r-host-remove-2"),
            &json!({ "registrationId": host.registration_id }),
        )
        .await;
        assert!(
            ctx.hosts.list_async().await.unwrap().is_empty(),
            "un-aborted host.remove did not remove"
        );
        let _ = ctx.core.stop().await;
    }

    /// Abort agent.create+prompt after the agent commits:
    /// the detached create+register unit still registers the
    /// initial turn instead of losing the prompt.
    #[tokio::test]
    async fn agent_create_abort_after_commit_still_registers_initial_turn() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::from_secs(60)).await;
        let session = create_prompt_session();
        let handler = {
            let (ctx, session) = (ctx.clone(), session.clone());
            let out = Out::channel(1 << 20).out;
            let cwd = home.path().to_string_lossy().into_owned();
            tokio::spawn(async move {
                dispatch_admitted_inner(
                    &ctx,
                    &session,
                    &out,
                    "agent.create.request",
                    Some("r-create-abort"),
                    &json!({
                        "provider": "mock",
                        "cwd": cwd,
                        "prompt": "initial prompt",
                    }),
                )
                .await
            })
        };
        // Wait for the agent record to commit, then grab the
        // session lock so turn registration (spawn_long_rpc)
        // blocks if it has not happened yet, and abort.
        wait_until(
            || async { !ctx.core.list_snapshots_async(true, true).await.is_empty() },
            "agent never committed",
        )
        .await;
        let agent_id = ctx.core.list_snapshots_async(true, true).await[0]
            .record
            .id
            .clone();
        let session_guard = session.lock().await;
        handler.abort();
        let _ = handler.await;
        drop(session_guard);
        // Exactly one agent, and its initial turn reaches
        // running (the mock delay holds it there).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let snapshot = ctx.core.snapshot_async(&agent_id).await.expect("agent");
            if agents_core::agent_status_wire(snapshot.record.last_status) == "running" {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "initial turn never registered/ran after abort: {:?}",
                snapshot.record.last_status
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(ctx.core.list_snapshots_async(true, true).await.len(), 1);
        evict_session_state(&session).await;
        let _ = ctx.core.stop().await;
    }

    fn hold_auth_store_flock(ctx: &RpcContext) -> agents_fs::file_lock::FileLock {
        let lock_path = agents_fs::file_lock::lock_path_for(&ctx.auth.store_path());
        agents_fs::file_lock::FileLock::acquire(&lock_path, std::time::Duration::from_secs(1))
            .unwrap()
    }

    /// Abort password.set while its commit queues on the auth
    /// flock: nothing rotates. Abort after the commit claim
    /// (eviction blocked on a victim session lock): the
    /// detached unit still evicts.
    #[cfg(unix)]
    #[tokio::test]
    async fn password_set_abort_queued_rotates_nothing_abort_after_claim_evicts() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let caller_id = Uuid::new_v4();
        let caller = Arc::new(Mutex::new(SessionState {
            conn_id: Some(caller_id),
            authenticated: true,
            auth_kind: Some("localCredential".to_string()),
            permissions: [
                PERM_DAEMON_MANAGE.to_string(),
                PERM_ACCESS_MANAGE.to_string(),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }));
        let victim_id = Uuid::new_v4();
        let victim = Arc::new(Mutex::new(SessionState {
            conn_id: Some(victim_id),
            authenticated: true,
            auth_kind: Some("credential".to_string()),
            ..Default::default()
        }));
        let victim_channel = Out::channel(1 << 20);
        ctx.registry.lock().await.insert(
            victim_id,
            ConnHandle {
                tx: victim_channel.out.clone(),
                session: victim.clone(),
            },
        );
        let fake_password = ["fake", "password", "one"].join("-");
        let body = json!({ "password": fake_password });

        // Queued on the flock, then aborted: no rotation, no
        // eviction. Wait until the detached unit is inside
        // the gated store call (it cannot claim before the
        // flock is released), abort, then wait until it has
        // actually attempted the claim before asserting —
        // fixed sleeps here aborted before the bcrypt-bound
        // unit even spawned and could assert before the
        // claim attempt, passing vacuously.
        let entries_before = ctx.auth.gated_store_entries();
        let claims_before = ctx.auth.gate_claim_attempts();
        let held = hold_auth_store_flock(&ctx);
        let handler = {
            let (ctx, caller, body) = (ctx.clone(), caller.clone(), body.clone());
            let out = Out::channel(1 << 20).out;
            tokio::spawn(async move {
                handle_password_set(&ctx, &caller, &out, Some("r-pw"), &body).await
            })
        };
        wait_until(
            || async { ctx.auth.gated_store_entries() > entries_before },
            "detached password commit never entered the gated store call",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_until(
            || async { ctx.auth.gate_claim_attempts() > claims_before },
            "detached password commit never attempted the gate claim",
        )
        .await;
        assert!(
            !ctx.auth.password_configured(),
            "aborted queued password.set rotated the password"
        );
        assert!(victim.lock().await.authenticated, "victim evicted early");

        // Post-claim abort: hold the victim session lock so
        // eviction blocks after the commit lands, abort the
        // handler, release — the detached unit evicts anyway.
        let victim_guard = victim.lock().await;
        let handler = {
            let (ctx, caller, body) = (ctx.clone(), caller.clone(), body.clone());
            let out = Out::channel(1 << 20).out;
            tokio::spawn(async move {
                handle_password_set(&ctx, &caller, &out, Some("r-pw2"), &body).await
            })
        };
        wait_until(
            || async { ctx.auth.password_configured() },
            "password never committed",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(victim_guard);
        wait_until(
            || async { !victim.lock().await.authenticated },
            "post-claim abort lost the eviction",
        )
        .await;
        assert!(
            !ctx.registry.lock().await.contains_key(&victim_id),
            "evicted victim still registered"
        );
        let _ = ctx.core.stop().await;
    }

    /// Abort credential/principal revoke while queued on the
    /// auth flock: nothing revokes, nobody evicts. Abort
    /// after the commit claim (eviction blocked on a victim
    /// session lock): the detached unit still evicts instead
    /// of leaving revoked sessions live until the
    /// revalidation tick.
    #[cfg(unix)]
    #[tokio::test]
    async fn revoke_abort_queued_revokes_nothing_abort_after_claim_evicts() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let owner = owner_permissions();
        let mint = |ctx: &RpcContext| {
            let created = ctx.auth.create_invitation(&owner, None, 600, None).unwrap();
            ctx.auth.redeem_invitation(&created.code).unwrap()
        };
        let cred_victim = mint(&ctx);
        let principal_victim = mint(&ctx);
        let caller = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            auth_kind: Some("localCredential".to_string()),
            permissions: [PERM_ACCESS_MANAGE.to_string()].into_iter().collect(),
            ..Default::default()
        }));
        async fn register_victim(
            ctx: &RpcContext,
            credential_id: &str,
            principal_id: &str,
        ) -> (Uuid, Arc<Mutex<SessionState>>) {
            let id = Uuid::new_v4();
            let session = Arc::new(Mutex::new(SessionState {
                conn_id: Some(id),
                authenticated: true,
                auth_kind: Some("credential".to_string()),
                credential_id: Some(credential_id.to_string()),
                principal_id: Some(principal_id.to_string()),
                ..Default::default()
            }));
            let channel = Out::channel(1 << 20);
            ctx.registry.lock().await.insert(
                id,
                ConnHandle {
                    tx: channel.out.clone(),
                    session: session.clone(),
                },
            );
            (id, session)
        }
        let (cred_victim_id, cred_victim_session) =
            register_victim(&ctx, &cred_victim.credential_id, &cred_victim.principal_id).await;
        let (principal_victim_id, principal_victim_session) = register_victim(
            &ctx,
            &principal_victim.credential_id,
            &principal_victim.principal_id,
        )
        .await;

        // Queued on the flock, then aborted: no revoke, no
        // eviction. Condition waits as in the password-set
        // test: abort only once the unit is inside the
        // gated call, assert only once it attempted the
        // claim.
        let entries_before = ctx.auth.gated_store_entries();
        let claims_before = ctx.auth.gate_claim_attempts();
        let held = hold_auth_store_flock(&ctx);
        let handler = {
            let (ctx, caller) = (ctx.clone(), caller.clone());
            let out = Out::channel(1 << 20).out;
            let body = json!({ "credentialId": cred_victim.credential_id });
            tokio::spawn(async move {
                handle_credential_revoke(&ctx, &caller, &out, Some("r-cred"), &body).await
            })
        };
        wait_until(
            || async { ctx.auth.gated_store_entries() > entries_before },
            "detached revoke commit never entered the gated store call",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_until(
            || async { ctx.auth.gate_claim_attempts() > claims_before },
            "detached revoke commit never attempted the gate claim",
        )
        .await;
        assert!(
            ctx.auth.authenticate_credential(&cred_victim.token).is_ok(),
            "aborted queued credential revoke committed"
        );
        assert!(cred_victim_session.lock().await.authenticated);

        // Post-claim abort, credential: eviction blocks on
        // the victim lock after the commit lands.
        let victim_guard = cred_victim_session.lock().await;
        let handler = {
            let (ctx, caller) = (ctx.clone(), caller.clone());
            let out = Out::channel(1 << 20).out;
            let body = json!({ "credentialId": cred_victim.credential_id });
            tokio::spawn(async move {
                handle_credential_revoke(&ctx, &caller, &out, Some("r-cred2"), &body).await
            })
        };
        wait_until(
            || async {
                ctx.auth
                    .authenticate_credential(&cred_victim.token)
                    .is_err()
            },
            "credential revoke never committed",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(victim_guard);
        wait_until(
            || async { !cred_victim_session.lock().await.authenticated },
            "post-claim abort lost the credential eviction",
        )
        .await;
        assert!(!ctx.registry.lock().await.contains_key(&cred_victim_id));

        // Post-claim abort, principal: same detached eviction.
        let victim_guard = principal_victim_session.lock().await;
        let handler = {
            let (ctx, caller) = (ctx.clone(), caller.clone());
            let out = Out::channel(1 << 20).out;
            let body = json!({ "principalId": principal_victim.principal_id });
            tokio::spawn(async move {
                handle_principal_revoke(&ctx, &caller, &out, Some("r-principal"), &body).await
            })
        };
        wait_until(
            || async {
                ctx.auth
                    .authenticate_credential(&principal_victim.token)
                    .is_err()
            },
            "principal revoke never committed",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(victim_guard);
        wait_until(
            || async { !principal_victim_session.lock().await.authenticated },
            "post-claim abort lost the principal eviction",
        )
        .await;
        assert!(!ctx.registry.lock().await.contains_key(&principal_victim_id));
        let _ = ctx.core.stop().await;
    }

    /// Abort workspace/agent mutations while queued on their
    /// flock: nothing commits. Abort archive/mode/model
    /// after the claim (persist/teardown queued on the
    /// record flock): the detached unit completes, so the
    /// archive lands and live mode/model match the record.
    #[cfg(unix)]
    #[tokio::test]
    async fn workspace_agent_abort_queued_commits_nothing_post_claim_completes() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let cwd = home.path().to_string_lossy().into_owned();
        let project = ctx.core.create_project(&cwd).await.unwrap();
        let workspace = ctx
            .core
            .create_workspace(
                &project.project_id,
                cwd.clone(),
                agents_core::WorkspaceKind::Directory,
            )
            .await
            .unwrap();
        let record = ctx
            .core
            .create_agent(agents_core::AgentSessionConfig {
                provider: "mock".into(),
                cwd: cwd.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        // Locate the record file for its flock.
        let record_path = {
            let mut found = None;
            for entry in std::fs::read_dir(home.path().join("agents")).unwrap() {
                let dir = entry.unwrap().path();
                let candidate = dir.join(format!("{}.json", record.id));
                if candidate.exists() {
                    found = Some(candidate);
                }
            }
            found.expect("record file")
        };
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: [
                PERM_WORKSPACE_WRITE.to_string(),
                PERM_WORKSPACE_MANAGE.to_string(),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }));
        let spawn_rpc = |ctx: &RpcContext,
                         session: &Arc<Mutex<SessionState>>,
                         msg_type: &'static str,
                         body: Value| {
            let (ctx, session) = (ctx.clone(), session.clone());
            let out = Out::channel(1 << 20).out;
            tokio::spawn(async move {
                dispatch_admitted_inner(&ctx, &session, &out, msg_type, Some("r-gated"), &body)
                    .await
            })
        };
        let hold_workspace_flock = |home: &std::path::Path| {
            agents_fs::file_lock::FileLock::acquire(
                &home.join("projects").join("registry.lock"),
                std::time::Duration::from_secs(1),
            )
            .unwrap()
        };
        let hold_record_flock = |path: &std::path::Path| {
            agents_fs::file_lock::FileLock::acquire(
                &agents_fs::file_lock::lock_path_for(path),
                std::time::Duration::from_secs(1),
            )
            .unwrap()
        };

        // Workspace title aborted during the registry flock.
        let held = hold_workspace_flock(home.path());
        let waiters = counter(&ctx.commit_counters.waiters);
        let claims = counter(&ctx.commit_counters.claims);
        let finished = counter(&ctx.commit_counters.finished);
        let _ = (waiters, claims, finished);
        let handler = spawn_rpc(
            &ctx,
            &session,
            "workspace.title.set.request",
            json!({ "workspaceId": workspace.workspace_id, "title": "revoked" }),
        );
        wait_detached(
            &ctx.commit_counters.waiters,
            waiters,
            "detached unit queued",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_detached(
            &ctx.commit_counters.finished,
            finished,
            "detached unit finished",
        )
        .await;
        assert_eq!(ctx.core.list_workspaces(true).await[0].title, None);

        // Agent metadata aborted during the record flock.
        let held = hold_record_flock(&record_path);
        let waiters = counter(&ctx.commit_counters.waiters);
        let claims = counter(&ctx.commit_counters.claims);
        let finished = counter(&ctx.commit_counters.finished);
        let _ = (waiters, claims, finished);
        let handler = spawn_rpc(
            &ctx,
            &session,
            "agent.metadata.update.request",
            json!({ "agentId": record.id, "metadata": { "k": "v" } }),
        );
        wait_detached(
            &ctx.commit_counters.waiters,
            waiters,
            "detached unit queued",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_detached(
            &ctx.commit_counters.finished,
            finished,
            "detached unit finished",
        )
        .await;
        assert!(ctx
            .core
            .snapshot_async(&record.id)
            .await
            .unwrap()
            .record
            .metadata
            .is_empty());

        // Delete aborted during the record flock (pre-claim):
        // the agent survives.
        let held = hold_record_flock(&record_path);
        let waiters = counter(&ctx.commit_counters.waiters);
        let claims = counter(&ctx.commit_counters.claims);
        let finished = counter(&ctx.commit_counters.finished);
        let _ = (waiters, claims, finished);
        let handler = spawn_rpc(
            &ctx,
            &session,
            "agent.delete.request",
            json!({ "agentId": record.id }),
        );
        wait_detached(
            &ctx.commit_counters.waiters,
            waiters,
            "detached unit queued",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_detached(
            &ctx.commit_counters.finished,
            finished,
            "detached unit finished",
        )
        .await;
        assert!(ctx.core.snapshot_async(&record.id).await.is_some());

        // Mode post-claim abort: the claim precedes the
        // provider apply, the persist queues on the record
        // flock, and the detached unit still persists.
        let held = hold_record_flock(&record_path);
        let waiters = counter(&ctx.commit_counters.waiters);
        let claims = counter(&ctx.commit_counters.claims);
        let finished = counter(&ctx.commit_counters.finished);
        let _ = (waiters, claims, finished);
        let handler = spawn_rpc(
            &ctx,
            &session,
            "agent.mode.set.request",
            json!({ "agentId": record.id, "modeId": "plan" }),
        );
        wait_detached(
            &ctx.commit_counters.claims,
            claims,
            "detached unit never claimed",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_until(
            || async {
                ctx.core
                    .snapshot_async(&record.id)
                    .await
                    .unwrap()
                    .record
                    .last_mode_id
                    .as_deref()
                    == Some("plan")
            },
            "post-claim abort stranded the mode persist",
        )
        .await;

        // Model post-claim abort: same detached persist.
        let held = hold_record_flock(&record_path);
        let waiters = counter(&ctx.commit_counters.waiters);
        let claims = counter(&ctx.commit_counters.claims);
        let finished = counter(&ctx.commit_counters.finished);
        let _ = (waiters, claims, finished);
        let handler = spawn_rpc(
            &ctx,
            &session,
            "agent.model.set.request",
            json!({ "agentId": record.id, "modelId": "mock-9" }),
        );
        wait_detached(
            &ctx.commit_counters.claims,
            claims,
            "detached unit never claimed",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_until(
            || async {
                let snap = ctx.core.snapshot_async(&record.id).await.unwrap();
                snap.record.config.as_ref().and_then(|c| c.model.as_deref()) == Some("mock-9")
            },
            "post-claim abort stranded the model persist",
        )
        .await;

        // Archive post-claim abort: the claim precedes
        // teardown, the record save queues on the flock, and
        // the detached teardown still archives.
        let held = hold_record_flock(&record_path);
        let waiters = counter(&ctx.commit_counters.waiters);
        let claims = counter(&ctx.commit_counters.claims);
        let finished = counter(&ctx.commit_counters.finished);
        let _ = (waiters, claims, finished);
        let handler = spawn_rpc(
            &ctx,
            &session,
            "agent.archive.request",
            json!({ "agentId": record.id }),
        );
        wait_detached(
            &ctx.commit_counters.claims,
            claims,
            "detached unit never claimed",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_until(
            || async {
                ctx.core
                    .snapshot_async(&record.id)
                    .await
                    .unwrap()
                    .record
                    .archived_at
                    .is_some()
            },
            "post-claim abort stranded the archive teardown",
        )
        .await;

        // Positive controls: un-aborted title + delete commit.
        let out = Out::channel(1 << 20).out;
        dispatch_admitted_inner(
            &ctx,
            &session,
            &out,
            "workspace.title.set.request",
            Some("r-title-ok"),
            &json!({ "workspaceId": workspace.workspace_id, "title": "kept" }),
        )
        .await;
        assert_eq!(
            ctx.core.list_workspaces(true).await[0].title.as_deref(),
            Some("kept")
        );
        dispatch_admitted_inner(
            &ctx,
            &session,
            &out,
            "agent.delete.request",
            Some("r-delete-ok"),
            &json!({ "agentId": record.id }),
        )
        .await;
        assert!(ctx.core.snapshot_async(&record.id).await.is_none());
        let _ = ctx.core.stop().await;
    }

    /// Workspace create/archive/unarchive/restore as
    /// detached gated units: abort/evict while queued on
    /// the workspace flock commits nothing (or rolls the
    /// agent cascade / native worktree back), and abort
    /// after the first claim completes instead of stranding
    /// a half-create/archive.
    #[cfg(unix)]
    #[tokio::test]
    async fn workspace_create_archive_restore_abort_or_evict_during_flock_hold() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let cwd = home.path().to_string_lossy().into_owned();
        let project = ctx.core.create_project(&cwd).await.unwrap();
        let workspace = ctx
            .core
            .create_workspace(
                &project.project_id,
                cwd.clone(),
                agents_core::WorkspaceKind::Directory,
            )
            .await
            .unwrap();
        let record = ctx
            .core
            .create_agent(agents_core::AgentSessionConfig {
                provider: "mock".into(),
                cwd: cwd.clone(),
                workspace_id: Some(workspace.workspace_id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        let record_path = {
            let mut found = None;
            for entry in std::fs::read_dir(home.path().join("agents")).unwrap() {
                let candidate = entry.unwrap().path().join(format!("{}.json", record.id));
                if candidate.exists() {
                    found = Some(candidate);
                }
            }
            found.expect("record file")
        };
        let fresh_session = || {
            Arc::new(Mutex::new(SessionState {
                authenticated: true,
                permissions: [
                    PERM_WORKSPACE_WRITE.to_string(),
                    PERM_WORKSPACE_MANAGE.to_string(),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            }))
        };
        let spawn_rpc = |ctx: &RpcContext,
                         session: &Arc<Mutex<SessionState>>,
                         msg_type: &'static str,
                         body: Value| {
            let (ctx, session) = (ctx.clone(), session.clone());
            let out = Out::channel(1 << 20).out;
            tokio::spawn(async move {
                dispatch_admitted_inner(&ctx, &session, &out, msg_type, Some("r-ws-gated"), &body)
                    .await
            })
        };
        let hold_workspace_flock = |home: &std::path::Path| {
            agents_fs::file_lock::FileLock::acquire(
                &home.join("projects").join("registry.lock"),
                std::time::Duration::from_secs(1),
            )
            .unwrap()
        };
        // workspace.create aborted/evicted while the record
        // queues on the registry flock: no workspace.
        for abort in [true, false] {
            let session = fresh_session();
            let held = hold_workspace_flock(home.path());
            let waiters = counter(&ctx.commit_counters.waiters);
            let claims = counter(&ctx.commit_counters.claims);
            let finished = counter(&ctx.commit_counters.finished);
            let _ = (waiters, claims, finished);
            let handler = spawn_rpc(
                &ctx,
                &session,
                "workspace.create.request",
                json!({
                    "cwd": cwd,
                    "projectId": project.project_id,
                    "kind": "directory",
                }),
            );
            wait_detached(
                &ctx.commit_counters.waiters,
                waiters,
                "detached unit queued",
            )
            .await;
            if abort {
                handler.abort();
                assert!(handler.await.unwrap_err().is_cancelled());
                drop(held);
                wait_detached(
                    &ctx.commit_counters.finished,
                    finished,
                    "detached unit never finished",
                )
                .await;
            } else {
                evict_session_state(&session).await;
                drop(held);
                handler.await.unwrap();
            }
            assert_eq!(
                ctx.core.list_workspaces(true).await.len(),
                1,
                "workspace.create abort={abort} recorded a workspace"
            );
        }

        // workspace.archive aborted while the cascade stamp
        // queues on the agent record flock (pre-claim):
        // agent and workspace stay active.
        {
            let session = fresh_session();
            let held = agents_fs::file_lock::FileLock::acquire(
                &agents_fs::file_lock::lock_path_for(&record_path),
                std::time::Duration::from_secs(1),
            )
            .unwrap();
            let waiters = counter(&ctx.commit_counters.waiters);
            let claims = counter(&ctx.commit_counters.claims);
            let finished = counter(&ctx.commit_counters.finished);
            let _ = (waiters, claims, finished);
            let handler = spawn_rpc(
                &ctx,
                &session,
                "workspace.archive.request",
                json!({ "workspaceId": workspace.workspace_id }),
            );
            wait_detached(
                &ctx.commit_counters.waiters,
                waiters,
                "detached unit queued",
            )
            .await;
            handler.abort();
            assert!(handler.await.unwrap_err().is_cancelled());
            drop(held);
            wait_detached(
                &ctx.commit_counters.finished,
                finished,
                "detached unit never finished",
            )
            .await;
            assert!(!ctx.core.list_workspaces(true).await[0].is_archived());
            assert!(
                ctx.core
                    .snapshot_async(&record.id)
                    .await
                    .unwrap()
                    .record
                    .archived_at
                    .is_none(),
                "aborted archive cascaded into the agent"
            );
        }

        // workspace.archive evicted after the cascade, while
        // the workspace record queues on the registry
        // flock: the epoch recheck refuses the record and
        // rolls the stamped agent back.
        {
            let session = fresh_session();
            let held = hold_workspace_flock(home.path());
            let waiters = counter(&ctx.commit_counters.waiters);
            let claims = counter(&ctx.commit_counters.claims);
            let finished = counter(&ctx.commit_counters.finished);
            let _ = (waiters, claims, finished);
            let handler = spawn_rpc(
                &ctx,
                &session,
                "workspace.archive.request",
                json!({ "workspaceId": workspace.workspace_id }),
            );
            wait_detached(
                &ctx.commit_counters.claims,
                claims,
                "detached unit never claimed",
            )
            .await;
            evict_session_state(&session).await;
            drop(held);
            handler.await.unwrap();
            assert!(
                !ctx.core.list_workspaces(true).await[0].is_archived(),
                "evicted archive recorded the workspace"
            );
            assert!(
                ctx.core
                    .snapshot_async(&record.id)
                    .await
                    .unwrap()
                    .record
                    .archived_at
                    .is_none(),
                "evicted archive left the cascade agent archived"
            );
        }

        // Positive archive, then unarchive aborted and
        // restore evicted while the record queues on the
        // flock: everything stays archived.
        {
            let session = fresh_session();
            let out = Out::channel(1 << 20).out;
            dispatch_admitted_inner(
                &ctx,
                &session,
                &out,
                "workspace.archive.request",
                Some("r-archive-ok"),
                &json!({ "workspaceId": workspace.workspace_id }),
            )
            .await;
            assert!(ctx.core.list_workspaces(true).await[0].is_archived());
        }
        for (abort, msg_type) in [
            (true, "workspace.unarchive.request"),
            (false, "workspace.recovery.restore.request"),
        ] {
            let session = fresh_session();
            let held = hold_workspace_flock(home.path());
            let waiters = counter(&ctx.commit_counters.waiters);
            let claims = counter(&ctx.commit_counters.claims);
            let finished = counter(&ctx.commit_counters.finished);
            let _ = (waiters, claims, finished);
            let handler = spawn_rpc(
                &ctx,
                &session,
                msg_type,
                json!({ "workspaceId": workspace.workspace_id }),
            );
            wait_detached(
                &ctx.commit_counters.waiters,
                waiters,
                "detached unit queued",
            )
            .await;
            if abort {
                handler.abort();
                assert!(handler.await.unwrap_err().is_cancelled());
                drop(held);
                wait_detached(
                    &ctx.commit_counters.finished,
                    finished,
                    "detached unit never finished",
                )
                .await;
            } else {
                evict_session_state(&session).await;
                drop(held);
                handler.await.unwrap();
            }
            assert!(
                ctx.core.list_workspaces(true).await[0].is_archived(),
                "{msg_type} abort={abort} unarchived the workspace"
            );
            assert!(
                ctx.core
                    .snapshot_async(&record.id)
                    .await
                    .unwrap()
                    .record
                    .archived_at
                    .is_some(),
                "{msg_type} abort={abort} unarchived the agent"
            );
        }
        // Positive restore completes record + agent.
        {
            let session = fresh_session();
            let out = Out::channel(1 << 20).out;
            dispatch_admitted_inner(
                &ctx,
                &session,
                &out,
                "workspace.recovery.restore.request",
                Some("r-restore-ok"),
                &json!({ "workspaceId": workspace.workspace_id }),
            )
            .await;
            assert!(!ctx.core.list_workspaces(true).await[0].is_archived());
            assert!(ctx
                .core
                .snapshot_async(&record.id)
                .await
                .unwrap()
                .record
                .archived_at
                .is_none());
        }

        // Native workspace.create: eviction after the git
        // add, while the record queues on the flock, rolls
        // the checkout back; abort after the claim completes
        // the record instead of orphaning the checkout.
        let repo_dir = home.path().join("repo");
        std::fs::create_dir_all(&repo_dir).unwrap();
        let git = |args: &[&str]| {
            let status = std::process::Command::new("git")
                .arg("-C")
                .arg(&repo_dir)
                .args(args)
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        };
        git(&["init", "-b", "main"]);
        std::fs::write(repo_dir.join("f.txt"), "hi\n").unwrap();
        git(&["add", "."]);
        git(&[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-m",
            "init",
        ]);
        let repo = repo_dir.to_string_lossy().into_owned();
        let repo_project = ctx.core.create_project(&repo).await.unwrap();
        for abort in [false, true] {
            let slug = if abort {
                "feat-rpc-abort"
            } else {
                "feat-rpc-evict"
            };
            let root = home.path().join("worktrees").join(slug);
            let session = fresh_session();
            let held = hold_workspace_flock(home.path());
            let waiters = counter(&ctx.commit_counters.waiters);
            let claims = counter(&ctx.commit_counters.claims);
            let finished = counter(&ctx.commit_counters.finished);
            let _ = (waiters, claims, finished);
            let handler = spawn_rpc(
                &ctx,
                &session,
                "workspace.create.request",
                json!({
                    "cwd": repo,
                    "projectId": repo_project.project_id,
                    "kind": "worktree",
                    "worktreeSlug": slug,
                }),
            );
            wait_until(|| async { root.exists() }, "native worktree was not cut").await;
            if abort {
                handler.abort();
                assert!(handler.await.unwrap_err().is_cancelled());
                drop(held);
                // Detached unit records the workspace.
                wait_until(
                    || async {
                        ctx.core
                            .list_workspaces(true)
                            .await
                            .iter()
                            .any(|w| w.branch.as_deref() == Some(slug))
                    },
                    "post-claim abort stranded the native worktree",
                )
                .await;
                assert!(root.exists());
            } else {
                evict_session_state(&session).await;
                drop(held);
                handler.await.unwrap();
                assert!(
                    !root.exists(),
                    "evicted native create orphaned its worktree"
                );
                assert!(
                    ctx.core
                        .list_workspaces(true)
                        .await
                        .iter()
                        .all(|w| w.branch.as_deref() != Some(slug)),
                    "evicted native create recorded a workspace"
                );
            }
        }
        let _ = ctx.core.stop().await;
    }

    /// Abort pairing.create queued on the flock: no orphan
    /// invitation is minted.
    #[cfg(unix)]
    #[tokio::test]
    async fn pairing_create_abort_during_flock_hold_mints_nothing() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            auth_kind: Some("localCredential".to_string()),
            local_credential_hash: Some("fake-hash".to_string()),
            permissions: owner_permissions().into_iter().collect(),
            ..Default::default()
        }));
        let entries_before = ctx.auth.gated_store_entries();
        let claims_before = ctx.auth.gate_claim_attempts();
        let held = hold_auth_store_flock(&ctx);
        let handler = {
            let (ctx, session) = (ctx.clone(), session.clone());
            let out = Out::channel(1 << 20).out;
            tokio::spawn(async move {
                handle_pairing_create(&ctx, &session, &out, Some("r-pair"), &json!({})).await
            })
        };
        wait_until(
            || async { ctx.auth.gated_store_entries() > entries_before },
            "detached pairing commit never entered the gated store call",
        )
        .await;
        handler.abort();
        assert!(handler.await.unwrap_err().is_cancelled());
        drop(held);
        wait_until(
            || async { ctx.auth.gate_claim_attempts() > claims_before },
            "detached pairing commit never attempted the gate claim",
        )
        .await;
        let store = std::fs::read_to_string(ctx.auth.store_path())
            .map(|text| serde_json::from_str::<Value>(&text).unwrap())
            .unwrap_or_else(|_| json!({}));
        let invitations = store["invitations"].as_array().cloned().unwrap_or_default();
        assert!(
            invitations.is_empty(),
            "aborted queued pairing.create minted {invitations:?}"
        );
        let _ = ctx.core.stop().await;
    }

    /// Abort (or evict) pairing redeem queued on the flock:
    /// the code is not consumed and no credential is minted;
    /// it still redeems afterwards.
    #[cfg(unix)]
    #[tokio::test]
    async fn pairing_redeem_abort_or_evict_during_flock_hold_consumes_nothing() {
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 64, std::time::Duration::ZERO).await;
        let owner = owner_permissions();
        for round in 0..2 {
            let created = ctx.auth.create_invitation(&owner, None, 600, None).unwrap();
            let session = Arc::new(Mutex::new(SessionState::default()));
            let entries_before = ctx.auth.gated_store_entries();
            let claims_before = ctx.auth.gate_claim_attempts();
            let held = hold_auth_store_flock(&ctx);
            let handler = {
                let (ctx, session, code) = (ctx.clone(), session.clone(), created.code.clone());
                let out = Out::channel(1 << 20).out;
                tokio::spawn(async move {
                    handle_pairing_redeem(
                        &ctx,
                        &session,
                        &out,
                        Some("r-redeem"),
                        &json!({ "code": code }),
                    )
                    .await
                })
            };
            wait_until(
                || async { ctx.auth.gated_store_entries() > entries_before },
                "detached redeem commit never entered the gated store call",
            )
            .await;
            if round == 0 {
                handler.abort();
                assert!(handler.await.unwrap_err().is_cancelled());
                drop(held);
                wait_until(
                    || async { ctx.auth.gate_claim_attempts() > claims_before },
                    "detached redeem commit never attempted the gate claim",
                )
                .await;
            } else {
                // Eviction cannot abort the pre-admission
                // handler; the epoch check must refuse it.
                // Awaiting the handler awaits the detached
                // unit, so the assertion below is sound
                // without a settle sleep.
                evict_session_state(&session).await;
                drop(held);
                handler.await.unwrap();
            }
            let redeemed = ctx.auth.redeem_invitation(&created.code);
            assert!(
                redeemed.is_ok(),
                "round {round}: queued redeem burned the code: {redeemed:?}"
            );
        }
        let _ = ctx.core.stop().await;
    }

    #[tokio::test]
    async fn hello_and_pairing_limiter_waits_expire_at_hello_deadline() {
        // The reader loop's hello timer cannot fire while a
        // frame is being handled, so the limiter wait itself
        // is bounded by the remaining hello deadline: with a
        // 500ms failure backoff recorded and 50ms of deadline
        // left, both pre-admission paths throttle (close
        // 1013, like a full queue) at the deadline instead of
        // sleeping the backoff out past it. No elapsed upper
        // bound: the THROTTLED close itself proves the
        // deadline fired, since an ignored deadline would
        // sleep out the backoff and then fail auth (wrong
        // password / unknown code), not throttle. An upper
        // bound only flakes when load starves the process
        // between the deadline and the wake.
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 2, std::time::Duration::ZERO).await;
        for limiter in [&ctx.auth.password_limiter, &ctx.auth.pairing_limiter] {
            for _ in 0..crate::auth::FREE_FAILURES {
                limiter.record_failure();
            }
        }
        let pre_admission_session = || {
            Arc::new(Mutex::new(SessionState {
                hello_deadline: Some(
                    tokio::time::Instant::now() + std::time::Duration::from_millis(50),
                ),
                ..Default::default()
            }))
        };

        let session = pre_admission_session();
        let mut channel = Out::channel(1 << 20);
        handle_hello(
            &ctx,
            &session,
            &channel.out,
            &json!({ "auth": { "kind": "password", "password": "wrong" } }),
        )
        .await;
        match channel.rx.recv().await {
            Some(Outbound::Close(code, _)) => assert_eq!(code, close_code::THROTTLED),
            other => panic!("expected throttled close, got {other:?}"),
        }

        let session = pre_admission_session();
        let mut channel = Out::channel(1 << 20);
        handle_pairing_redeem(
            &ctx,
            &session,
            &channel.out,
            Some("r-pair"),
            &json!({ "code": "pair_nope" }),
        )
        .await;
        match channel.rx.recv().await {
            Some(Outbound::Close(code, _)) => assert_eq!(code, close_code::THROTTLED),
            other => panic!("expected throttled close, got {other:?}"),
        }

        // Authenticated sessions carry no limiter deadline:
        // the password-change path waits as before.
        let admitted = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            hello_deadline: Some(tokio::time::Instant::now()),
            ..Default::default()
        }));
        assert_eq!(session_limiter_deadline(&admitted).await, None);
        assert!(session_limiter_deadline(&pre_admission_session())
            .await
            .is_some());
        let _ = ctx.core.stop().await;
    }

    #[tokio::test]
    async fn aborted_password_verify_still_records_failure() {
        // Permit + record ride into the blocking closure:
        // aborting the handler mid-bcrypt (disconnect) must
        // not lose the failure record, or a disconnecting
        // attacker never reaches the backoff. Seed one
        // failure short of the free allowance; the aborted
        // wrong verify is the one that trips it.
        let home = tempfile::tempdir().unwrap();
        let ctx = create_prompt_ctx(home.path(), 2, std::time::Duration::ZERO).await;
        let hash = crate::auth::AuthManager::hash_password("correct horse").unwrap();
        ctx.auth.set_password_hash(Some(hash)).unwrap();
        for _ in 0..crate::auth::FREE_FAILURES - 1 {
            ctx.auth.password_limiter.record_failure();
        }
        let verify_entries_before = ctx.auth.verify_entries();
        let verify = {
            let ctx = ctx.clone();
            tokio::spawn(async move {
                verify_password_limited(&ctx, Some("wrong".to_string()), None, None).await
            })
        };
        // Abort only once the blocking closure is actually
        // verifying (a fixed 50ms sleep could abort before
        // the spawn under load, losing the record the test
        // pins); bcrypt at cost 12 runs well past the abort.
        wait_until(
            || async { ctx.auth.verify_entries() > verify_entries_before },
            "verify closure never started",
        )
        .await;
        verify.abort();
        assert!(verify.await.unwrap_err().is_cancelled());
        // The detached closure records the failure when
        // bcrypt settles: acquiring then waits out the
        // backoff instead of succeeding at once. Condition
        // wait, not a fixed poll budget: the old ~7s window
        // expired under parallel build load before the
        // starved bcrypt thread settled.
        wait_until(
            || async {
                ctx.auth
                    .password_limiter
                    .acquire_from(
                        None,
                        Some(tokio::time::Instant::now() + std::time::Duration::from_millis(20)),
                    )
                    .await
                    .is_err()
            },
            "aborted verify lost its failure record",
        )
        .await;
        let _ = ctx.core.stop().await;
    }

    #[test]
    fn freshness_subscriptions_entry_cap_precedes_parsing() {
        // At the cap: parses, duplicates included.
        let at_cap = json!({
            "subscriptions": (0..MAX_FRESHNESS_SUBSCRIPTION_ENTRIES)
                .map(|_| json!({ "agentId": "a1", "cursor": null }))
                .collect::<Vec<_>>(),
        });
        assert_eq!(
            parse_freshness_subscriptions(&at_cap).unwrap().len(),
            MAX_FRESHNESS_SUBSCRIPTION_ENTRIES
        );
        // Past the cap: rejected on count alone, even when an
        // entry is also malformed — the cap is checked before
        // any entry is parsed.
        let mut entries: Vec<Value> = (0..MAX_FRESHNESS_SUBSCRIPTION_ENTRIES)
            .map(|_| json!({ "agentId": "a1", "cursor": null }))
            .collect();
        entries.push(json!({ "agentId": 123 }));
        let over_cap = json!({ "subscriptions": entries });
        assert_eq!(
            parse_freshness_subscriptions(&over_cap).err(),
            Some("subscriptions must contain at most 1024 entries")
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::*;
    use agents_core::AgentsError as E;

    #[test]
    fn not_found_taxonomy_survives_operation_fallbacks() {
        // Every entity family's not-found keeps its own wire
        // code instead of the per-operation fallback, so the
        // routed CLI exit matches the local one (3).
        for (error, code) in [
            (E::AgentNotFound("a".into()), "agent_not_found"),
            (E::WorkspaceNotFound("w".into()), "workspace_not_found"),
            (E::ProjectNotFound("p".into()), "project_not_found"),
            (E::ScheduleNotFound("s".into()), "schedule_not_found"),
            (E::HostNotFound("h".into()), "host_not_found"),
            (E::PluginNotFound("pl".into()), "plugin_not_found"),
        ] {
            assert_eq!(core_error_code(&error, "agent_archive_failed"), code);
            assert_eq!(schedule_error_code(&error), code);
        }
        assert_eq!(
            core_error_code(&E::InvalidConfig("x".into()), "workspace_create_failed"),
            "invalid_request"
        );
        assert_eq!(
            core_error_code(&E::Other("boom".into()), "agent_delete_failed"),
            "agent_delete_failed"
        );
        // Typed codes come from AgentsError::wire_code, not a
        // daemon-local table: label-invalid keeps its specific
        // code and provider failures are not flattened.
        assert_eq!(
            core_error_code(
                &E::WorkspaceLabelInvalid("l".into()),
                "workspace_create_failed"
            ),
            "workspace_label_invalid"
        );
        assert_eq!(
            core_error_code(&E::ProviderUnavailable("mock".into()), "agent_run_failed"),
            "provider_unavailable"
        );
        assert_eq!(
            core_error_code(&E::WorkspaceLabelStorageUncertain, "workspace_label_failed"),
            "workspace_label_storage_uncertain"
        );
        // skills/forge/daemon.config.get fallbacks behave the
        // same: typed errors keep their code, only the generic
        // bucket keeps the per-operation fallback.
        assert_eq!(
            core_error_code(&E::InvalidConfig("x".into()), "skills_error"),
            "invalid_request"
        );
        assert_eq!(
            core_error_code(&E::PermissionDenied("no".into()), "forge_error"),
            "permission_denied"
        );
        assert_eq!(
            core_error_code(&E::Other("boom".into()), "daemon_config_get_failed"),
            "daemon_config_get_failed"
        );
        assert_eq!(
            host_string_error_code("no host registration 'h1'"),
            "host_not_found"
        );
        assert_eq!(
            host_string_error_code(
                "resource_limit: host reply retained-byte budget exceeded; \
                 reply discarded (outcome unknown)"
            ),
            "resource_limit"
        );
        assert_eq!(host_string_error_code("connect refused"), "host_error");
    }
}

#[cfg(test)]
mod schedule_update_tests {
    use super::*;

    #[test]
    fn schedule_update_strict_types() {
        // Absent fields keep current values; explicit null clears.
        let update = parse_schedule_update(&json!({})).unwrap();
        assert!(update.name.is_none() && update.max_runs.is_none());
        let update = parse_schedule_update(&json!({ "name": null, "maxRuns": null })).unwrap();
        assert_eq!(update.name, Some(None));
        assert_eq!(update.max_runs, Some(None));
        let update = parse_schedule_update(&json!({ "name": "nightly", "maxRuns": 5 })).unwrap();
        assert_eq!(update.name, Some(Some("nightly".to_string())));
        assert_eq!(update.max_runs, Some(Some(5)));

        // Wrong types are invalid, never a silent clear.
        for body in [
            json!({ "name": 123 }),
            json!({ "name": true }),
            json!({ "name": ["x"] }),
            json!({ "maxRuns": "5" }),
            json!({ "maxRuns": -1 }),
            json!({ "maxRuns": 1.5 }),
            json!({ "maxRuns": true }),
            // Would have truncated `as u32` to 0.
            json!({ "maxRuns": 4_294_967_296_u64 }),
            json!({ "cadence": { "type": "bogus" } }),
        ] {
            assert!(parse_schedule_update(&body).is_err(), "{body}");
        }
        // u32::MAX itself is representable and accepted.
        let update = parse_schedule_update(&json!({ "maxRuns": u32::MAX })).unwrap();
        assert_eq!(update.max_runs, Some(Some(u32::MAX)));
    }
}

#[cfg(test)]
mod hostlink_daemon_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn wrap_channel_frame_splices_inner_json() {
        // Object frames splice verbatim (no parse/re-serialize
        // of a whole queue snapshot per channel); the channel
        // id is JSON-escaped.
        let inner =
            json!({ "type": "agent.queue.changed", "payload": { "messages": [] } }).to_string();
        let wrapped = wrap_channel_frame("chan\"1", &inner);
        let value: Value = serde_json::from_str(&wrapped).unwrap();
        assert_eq!(value["type"], "session");
        assert_eq!(value["channelId"], "chan\"1");
        assert_eq!(value["message"]["type"], "agent.queue.changed");
        assert!(wrapped.ends_with(&format!("\"message\":{inner}}}")));
        // Non-object frames keep the parse-or-empty fallback.
        let wrapped = wrap_channel_frame("chan1", "not json");
        let value: Value = serde_json::from_str(&wrapped).unwrap();
        assert_eq!(value["message"], json!({}));
    }

    #[tokio::test]
    async fn virtual_channels_share_physical_long_rpc_budget() {
        // Two channels on one physical connection share the 16
        // long-RPC slots: the 17th concurrent long RPC is
        // refused even though the daemon-wide budget has room,
        // while a different physical connection still admits.
        let global = Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS));
        let physical = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let mut channel_state = SessionState {
            authenticated: true,
            virtual_channel: true,
            ..Default::default()
        };
        channel_state.inherit_physical_budgets(&mut *physical.lock().await);
        let channel = Arc::new(Mutex::new(channel_state));

        let mut permits = Vec::new();
        for i in 0..MAX_LONG_RPCS_PER_SESSION {
            let session = if i % 2 == 0 { &physical } else { &channel };
            permits.push(
                try_admit_long_rpc(session, &global)
                    .await
                    .expect("within the shared physical budget"),
            );
        }
        // 17th on either the physical session or its channel:
        // the shared budget is exhausted.
        assert!(try_admit_long_rpc(&physical, &global).await.is_err());
        assert!(try_admit_long_rpc(&channel, &global).await.is_err());
        // A different physical connection has its own budget.
        let other = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        assert!(try_admit_long_rpc(&other, &global).await.is_ok());
        // Releasing one permit re-admits on the channel.
        permits.pop();
        assert!(try_admit_long_rpc(&channel, &global).await.is_ok());
    }

    #[test]
    fn outbound_floor_protects_quiet_socket_from_borrowers() {
        // Global 1000, floor 200 per physical socket. Socket A
        // may borrow beyond its floor only while B's floor
        // stays reserved: A caps at 800, then B's floor frame
        // still fits.
        let global = GlobalOutbound::with_floor(1000, 200);
        let a = Out::channel_with_global(1000, Some(global.clone()));
        let b = Out::channel_with_global(1000, Some(global.clone()));
        assert!(a.out.send(Outbound::Text("a".repeat(800).into())).is_ok());
        // Borrowing into B's reserved floor is refused
        // (send_if_fits probes without tripping overflow).
        assert!(!a.out.send_if_fits(Outbound::Text("a".repeat(200).into())));
        // B's guaranteed floor still fits.
        assert!(b.out.send(Outbound::Text("b".repeat(200).into())).is_ok());
        assert_eq!(global.queued_bytes(), 1000);
        // B drains: its floor is free again, but while B is
        // registered A still may not borrow into the reserve.
        b.out.release(200);
        assert_eq!(global.queued_bytes(), 800);
        assert!(!a.out.send_if_fits(Outbound::Text("a".repeat(128).into())));
        // B disconnects (budget dropped): the reserve lifts
        // and A borrows the whole global budget again.
        drop(b);
        assert!(a.out.send_if_fits(Outbound::Text("a".repeat(200).into())));
        assert_eq!(global.queued_bytes(), 1000);
    }

    #[test]
    fn physical_parse_budget_aggregates_across_channels() {
        // The physical session and its channel charge one
        // 700-byte account: together they cannot pass it,
        // even though each charge alone fits.
        let mut physical = SessionState {
            authenticated: true,
            physical_inbound: Some(GlobalInbound::new(700)),
            ..Default::default()
        };
        let mut channel = SessionState {
            authenticated: true,
            virtual_channel: true,
            ..Default::default()
        };
        channel.inherit_physical_budgets(&mut physical);
        let frame = format!("{{\"k\":\"{}\"}}", "x".repeat(200));
        let _g1 = physical
            .physical_inbound_budget()
            .try_acquire_json(frame.as_bytes())
            .expect("first charge fits");
        assert!(
            channel
                .physical_inbound_budget()
                .try_acquire_json(frame.as_bytes())
                .is_none(),
            "channel charge must aggregate against the physical account"
        );
        // A different physical connection has its own account.
        let mut other = SessionState {
            authenticated: true,
            physical_inbound: Some(GlobalInbound::new(700)),
            ..Default::default()
        };
        assert!(other
            .physical_inbound_budget()
            .try_acquire_json(frame.as_bytes())
            .is_some());
    }

    #[test]
    fn preauth_limiter_caps_per_ip_and_releases_on_drop() {
        let limiter = PreAuthLimiter::new(2);
        let ip_a: std::net::IpAddr = "203.0.113.7".parse().unwrap();
        let ip_b: std::net::IpAddr = "203.0.113.8".parse().unwrap();
        let g1 = limiter.try_acquire(ip_a).expect("first slot");
        let _g2 = limiter.try_acquire(ip_a).expect("second slot");
        assert!(
            limiter.try_acquire(ip_a).is_none(),
            "third pre-auth connection from one IP is refused"
        );
        assert!(
            limiter.try_acquire(ip_b).is_some(),
            "a different IP is unaffected"
        );
        drop(g1);
        assert!(
            limiter.try_acquire(ip_a).is_some(),
            "dropping a guard frees the slot"
        );
    }

    #[test]
    fn virtual_channels_share_physical_outbound_budget() {
        // One 1000-byte budget for the socket: physical + both
        // channels reserve against the same counter, so channels
        // cannot each buffer a full budget behind one consumer.
        let physical = Out::channel(1000);
        let channel_a = physical.out.channel_sharing_budget();
        let channel_b = physical.out.channel_sharing_budget();
        assert!(physical
            .out
            .send(Outbound::Text("p".repeat(600).into()))
            .is_ok());
        assert!(channel_a
            .out
            .send(Outbound::Text("a".repeat(272).into()))
            .is_ok());
        // 600 + 272 + 200 > 1000: channel B trips the shared
        // budget and closes alone; A and the physical sender do not.
        assert!(channel_b
            .out
            .send(Outbound::Text("b".repeat(200).into()))
            .is_err());
        assert!(channel_b.out.state.overflowed.load(Ordering::SeqCst));
        assert!(!channel_a.out.state.overflowed.load(Ordering::SeqCst));
        assert!(!physical.out.state.overflowed.load(Ordering::SeqCst));
        assert!(channel_b.out.send(Outbound::Text("b".into())).is_err());
        // Remaining headroom is still usable by the survivors.
        // Exactly the 128-byte frame minimum of headroom left.
        assert!(channel_a
            .out
            .send(Outbound::Text("a".repeat(128).into()))
            .is_ok());
        assert_eq!(physical.out.queued_bytes(), 1000);
        assert_eq!(channel_a.out.queued_bytes(), 1000);
    }

    #[test]
    fn send_replacing_releases_reservation_when_physical_overflowed() {
        let physical = Out::channel(1000);
        let channel = physical.out.channel_sharing_budget();
        assert!(channel
            .out
            .send(Outbound::Text("c".repeat(1000).into()))
            .is_ok());
        // Physical send trips its own overflow.
        assert!(physical.out.send(Outbound::Text("p".into())).is_err());
        assert!(physical.out.state.overflowed.load(Ordering::SeqCst));
        // Forwarding the channel frame now refuses, but its
        // 1000-byte reservation is released, not leaked.
        assert!(physical
            .out
            .send_replacing(Outbound::Text("wrapped".into()), 1000, &channel.out.state,)
            .is_err());
        assert_eq!(physical.out.queued_bytes(), 0);
    }

    #[tokio::test]
    async fn forwarder_overflow_exit_unregisters_channel_and_releases_budget() {
        let physical = Out::channel(512);
        let physical_out = physical.out.clone();
        let mut physical_rx = physical.rx;
        let physical_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));

        // Two channels on the one physical budget, registered
        // the way admission registers them.
        let mut handles = Vec::new();
        let mut senders = Vec::new();
        let mut registry_ids = Vec::new();
        let mut virtual_sessions = Vec::new();
        for channel_id in ["chan1", "chan2"] {
            let channel = physical_out.channel_sharing_budget();
            let channel_tx = channel.out.clone();
            let registry_id = Uuid::new_v4();
            let mut virtual_state = SessionState {
                authenticated: true,
                virtual_channel: true,
                ..Default::default()
            };
            virtual_state
                .permissions
                .insert(PERM_WORKSPACE_READ.to_string());
            let virtual_session = Arc::new(Mutex::new(virtual_state));
            physical_session.lock().await.channels.insert(
                channel_id.to_string(),
                VirtualChannel {
                    session: virtual_session.clone(),
                    registry_id,
                    out: channel_tx.clone(),
                },
            );
            registry.lock().await.insert(
                registry_id,
                ConnHandle {
                    tx: channel_tx.clone(),
                    session: virtual_session.clone(),
                },
            );
            handles.push(spawn_channel_forwarder(
                channel,
                physical_out.clone(),
                physical_session.clone(),
                virtual_session.clone(),
                registry.clone(),
                channel_id.to_string(),
                registry_id,
            ));
            senders.push(channel_tx);
            registry_ids.push(registry_id);
            virtual_sessions.push(virtual_session);
        }
        let (chan1, chan2) = (&senders[0], &senders[1]);

        // First frame forwards wrapped; its reservation transfers
        // to the wrapped frame on the shared budget.
        let inner = json!({ "type": "agent.update", "pad": "x".repeat(80) }).to_string();
        assert!(chan1.send(Outbound::Text(inner.into())).is_ok());
        let wrapped = tokio::time::timeout(Duration::from_secs(30), physical_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let wrapped_len = wrapped.byte_len();
        assert_eq!(physical_out.queued_bytes(), wrapped_len);
        assert!(wrapped_len > 110 && wrapped_len <= 512);

        // Next frame trips the shared budget: channel 1 closes,
        // its forwarder exits and unregisters it from both the
        // physical channel map and the session registry, while
        // the sibling channel stays registered.
        assert!(chan1.send(Outbound::Text("y".repeat(400).into())).is_err());
        tokio::time::timeout(Duration::from_secs(30), handles.remove(0))
            .await
            .unwrap()
            .unwrap();
        assert!(!physical_session.lock().await.channels.contains_key("chan1"));
        assert!(physical_session.lock().await.channels.contains_key("chan2"));
        assert!(!registry.lock().await.contains_key(&registry_ids[0]));
        assert!(registry.lock().await.contains_key(&registry_ids[1]));
        // Exit also evicts the channel's authority, not just
        // its registrations: a holder of the session `Arc`
        // (in-flight dispatch) must not keep exercising its
        // grants. The sibling stays admitted.
        {
            let dead = virtual_sessions[0].lock().await;
            assert!(dead.closed && !dead.authenticated && dead.permissions.is_empty());
            assert_eq!(dead.admission_generation, 1);
        }
        {
            let sibling = virtual_sessions[1].lock().await;
            assert!(!sibling.closed && sibling.authenticated && !sibling.permissions.is_empty());
            assert_eq!(sibling.admission_generation, 0);
        }
        // Later sends to the dead channel refuse instead of
        // counting into an undrained queue.
        assert!(chan1.send(Outbound::Text("z".into())).is_err());
        // The overflow is reported on the physical socket so
        // the peer re-admits the channel instead of waiting.
        let notice = tokio::time::timeout(Duration::from_secs(30), physical_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let notice_len = notice.byte_len();
        match notice {
            Outbound::Text(text) => {
                let value: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(value["channelId"], "chan1");
                assert_eq!(value["closed"], true);
                assert_eq!(value["reason"], "outbound_budget");
            }
            other => panic!("expected closed notice, got {other:?}"),
        }
        assert_eq!(physical_out.queued_bytes(), wrapped_len + notice_len);
        assert!(!physical_out.state.overflowed.load(Ordering::SeqCst));

        // Writer drains both frames; the sibling channel still
        // forwards on the freed budget.
        physical_out.release(wrapped_len + notice_len);
        assert_eq!(physical_out.queued_bytes(), 0);
        assert!(chan2
            .send(Outbound::Text(json!({ "type": "pong" }).to_string().into()))
            .is_ok());
        let sibling = tokio::time::timeout(Duration::from_secs(30), physical_rx.recv())
            .await
            .unwrap()
            .unwrap();
        match sibling {
            Outbound::Text(text) => {
                let value: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(value["channelId"], "chan2");
                assert_eq!(value["message"]["type"], "pong");
            }
            other => panic!("expected wrapped text, got {other:?}"),
        }
        // Dropping every sender ends the sibling forwarder,
        // which unregisters it too.
        physical_session.lock().await.channels.clear();
        registry.lock().await.clear();
        drop(senders);
        tokio::time::timeout(Duration::from_secs(30), handles.remove(0))
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn forwarder_close_frame_exit_unregisters_channel() {
        let physical = Out::channel(4096);
        let physical_out = physical.out.clone();
        let mut physical_rx = physical.rx;
        let physical_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
        let channel = physical_out.channel_sharing_budget();
        let channel_tx = channel.out.clone();
        let registry_id = Uuid::new_v4();
        let virtual_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            virtual_channel: true,
            ..Default::default()
        }));
        physical_session.lock().await.channels.insert(
            "chan".to_string(),
            VirtualChannel {
                session: virtual_session.clone(),
                registry_id,
                out: channel_tx.clone(),
            },
        );
        registry.lock().await.insert(
            registry_id,
            ConnHandle {
                tx: channel_tx.clone(),
                session: virtual_session.clone(),
            },
        );
        let handle = spawn_channel_forwarder(
            channel,
            physical_out,
            physical_session.clone(),
            virtual_session.clone(),
            registry.clone(),
            "chan".to_string(),
            registry_id,
        );
        assert!(channel_tx
            .send(Outbound::Close(close_code::AUTH_FAILED, "evicted".into()))
            .is_ok());
        match tokio::time::timeout(Duration::from_secs(30), physical_rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            Outbound::Text(text) => {
                let value: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(value["closed"], true);
                assert_eq!(value["channelId"], "chan");
            }
            other => panic!("expected closed envelope, got {other:?}"),
        }
        tokio::time::timeout(Duration::from_secs(30), handle)
            .await
            .unwrap()
            .unwrap();
        assert!(physical_session.lock().await.channels.is_empty());
        assert!(registry.lock().await.is_empty());
        // The close-frame exit evicts authority too.
        let dead = virtual_session.lock().await;
        assert!(dead.closed && !dead.authenticated);
        assert_eq!(dead.admission_generation, 1);
    }

    #[tokio::test]
    async fn forwarder_exit_after_readmission_evicts_neither_incarnation() {
        // Explicit close evicted the old incarnation and the
        // same channelId re-admitted before the old forwarder
        // exited: its exit must not evict the new session (or
        // unregister it), nor evict the old one a second time.
        let physical = Out::channel(4096);
        let physical_out = physical.out.clone();
        let mut physical_rx = physical.rx;
        let physical_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            ..Default::default()
        }));
        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
        let channel = physical_out.channel_sharing_budget();
        let channel_tx = channel.out.clone();
        let old_registry_id = Uuid::new_v4();
        let old_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            virtual_channel: true,
            ..Default::default()
        }));
        physical_session.lock().await.channels.insert(
            "chan".to_string(),
            VirtualChannel {
                session: old_session.clone(),
                registry_id: old_registry_id,
                out: channel_tx.clone(),
            },
        );
        registry.lock().await.insert(
            old_registry_id,
            ConnHandle {
                tx: channel_tx.clone(),
                session: old_session.clone(),
            },
        );
        let handle = spawn_channel_forwarder(
            channel,
            physical_out.clone(),
            physical_session.clone(),
            old_session.clone(),
            registry.clone(),
            "chan".to_string(),
            old_registry_id,
        );
        // Explicit close + re-admission, as
        // `handle_channel_envelope` performs them.
        let removed = physical_session
            .lock()
            .await
            .channels
            .remove("chan")
            .unwrap();
        evict_session_state(&removed.session).await;
        registry.lock().await.remove(&old_registry_id);
        let new_registry_id = Uuid::new_v4();
        let new_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            virtual_channel: true,
            ..Default::default()
        }));
        let new_channel = physical_out.channel_sharing_budget();
        physical_session.lock().await.channels.insert(
            "chan".to_string(),
            VirtualChannel {
                session: new_session.clone(),
                registry_id: new_registry_id,
                out: new_channel.out.clone(),
            },
        );
        registry.lock().await.insert(
            new_registry_id,
            ConnHandle {
                tx: new_channel.out.clone(),
                session: new_session.clone(),
            },
        );
        // The old forwarder now exits on its close frame.
        assert!(channel_tx
            .send(Outbound::Close(close_code::AUTH_FAILED, "evicted".into()))
            .is_ok());
        let _ = tokio::time::timeout(Duration::from_secs(30), physical_rx.recv())
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), handle)
            .await
            .unwrap()
            .unwrap();
        // New incarnation untouched; old evicted exactly once
        // (by the explicit close, generation 1 — not again).
        {
            let physical = physical_session.lock().await;
            assert_eq!(
                physical.channels.get("chan").map(|c| c.registry_id),
                Some(new_registry_id)
            );
        }
        assert!(registry.lock().await.contains_key(&new_registry_id));
        let new_state = new_session.lock().await;
        assert!(!new_state.closed && new_state.authenticated);
        assert_eq!(new_state.admission_generation, 0);
        drop(new_state);
        assert_eq!(old_session.lock().await.admission_generation, 1);
    }

    #[test]
    fn long_rpc_spawn_list_covers_slow_mutations() {
        for msg_type in [
            // Pre-existing spawned classes.
            "forge.github.pull_request.request",
            "plugin.reload.request",
            "provider.list.request",
            "usage.list_reports.request",
            // Refreshing list reads: external-state merge
            // (plus per-workspace forgeWeb on workspace.list)
            // must not head-of-line block the reader.
            "agent.list.request",
            "workspace.list.request",
            "workspace.labels.list.request",
            "host.call.request",
            "host.probe.request",
            "workspace.git.status.request",
            "workspace.script.run.request",
            // Slow mutations that used to head-of-line block the
            // connection reader (and sibling virtual channels).
            "workspace.create.request",
            "workspace.archive.request",
            "workspace.unarchive.request",
            "workspace.recovery.restore.request",
            "agent.create.request",
            "agent.archive.request",
            "agent.delete.request",
            "daemon.config.update.request",
            "agent.skills.get_status.request",
            "agent.skills.reconcile.request",
            "agent.skills.uninstall.request",
            "agent.skills.save_selection.request",
            "agent.skills.import_legacy_selection.request",
            // Settle-answered agent operations: spawned by
            // dispatch under the per-connection cap, not by an
            // unbounded detached task inside the handler.
            "agent.run.request",
            "agent.provider.switch.request",
            "agent.queue.promote.request",
            "agent.timeline.rewind.request",
            "agent.fork.request",
            // Flock-bound mutations: a 10s flock wait (plus
            // bcrypt for password.set) must not head-of-line
            // block the reader / sibling virtual channels.
            "agent.attention.acknowledge.request",
            "agent.detach.request",
            "agent.metadata.update.request",
            "agent.mode.set.request",
            "agent.model.set.request",
            "daemon.auth.credential.revoke.request",
            "daemon.auth.pairing.create.request",
            "daemon.auth.password.set.request",
            "daemon.auth.principal.revoke.request",
            "host.add.request",
            "host.remove.request",
            "host.update.request",
            "schedule.create.request",
            "schedule.delete.request",
            "schedule.pause.request",
            "schedule.resume.request",
            "schedule.update.request",
            "workspace.labels.create.request",
            "workspace.labels.delete.request",
            "workspace.labels.set.request",
            "workspace.labels.update.request",
            "workspace.metadata.update.request",
            "workspace.pin.set.request",
            "workspace.title.set.request",
        ] {
            assert!(is_long_rpc(msg_type), "{msg_type} must spawn");
        }
        for msg_type in [
            "ping",
            "agent.subscribe.request",
            "daemon.config.get.request",
            "workspace.recovery.inspect.request",
            // Admission-acknowledged: dispatch is the core's
            // spawned drain, admission itself is bounded work.
            "agent.prompt.request",
            "agent.stop.request",
            "agent.permission.respond.request",
            "agent.queue.withdraw.request",
            "schedule.list.request",
            "host.list.request",
        ] {
            assert!(!is_long_rpc(msg_type), "{msg_type} stays inline");
        }
    }

    #[test]
    fn forwardable_long_rpcs_match_host_link_deadline_exemption() {
        // Drift guard between the two classifications of a
        // forwarded call: this daemon spawns long RPCs under
        // caps instead of answering inline, and host-link
        // exempts exactly the forwardable long RPCs from its
        // 30s call deadline. A forwardable RPC that becomes
        // long here (or stops being long) without the
        // exemption table following would either cut a
        // healthy in-flight call at 30s (inviting a duplicate
        // retry) or leave a prompt call unbounded.
        for (rpc, _permission) in agents_host_link::FORWARDED_RPC_PERMISSIONS {
            assert_eq!(
                is_long_rpc(&format!("{rpc}.request")),
                agents_host_link::NO_CALL_DEADLINE_RPCS.contains(rpc),
                "{rpc}: long-RPC classification and host-link deadline exemption drifted"
            );
        }
        // The one exempt non-forwardable entry stays aligned
        // with the long set if it becomes forwardable.
        assert!(is_long_rpc("workspace.labels.list.request"));
        assert!(agents_host_link::NO_CALL_DEADLINE_RPCS.contains(&"workspace.labels.list"));
    }

    #[tokio::test]
    async fn workspace_script_run_gates_on_workspace_write_only() {
        // workspace.script.run is arbitrary code execution:
        // workspace.write runs it, workspace.read and
        // hub.execute alone are denied (no hub alternative),
        // and unknown workspace/script keep their taxonomy.
        let home = tempfile::tempdir().unwrap();
        let ws_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            ws_dir.path().join("package.json"),
            r#"{"scripts":{"hello":"echo hello-from-script","fail":"exit 3"}}"#,
        )
        .unwrap();
        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let cwd = ws_dir.path().to_string_lossy().into_owned();
        let project = core.create_project(&cwd).await.unwrap();
        let workspace = core
            .create_workspace(
                &project.project_id,
                cwd,
                agents_core::WorkspaceKind::Directory,
            )
            .await
            .unwrap();
        let ctx = RpcContext {
            core,
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: Arc::new(AuthManager::new(home.path().to_path_buf(), None)),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        async fn dispatch(ctx: &RpcContext, permissions: &[&str], body: Value) -> Value {
            let session = Arc::new(Mutex::new(SessionState {
                authenticated: true,
                permissions: permissions.iter().map(|p| p.to_string()).collect(),
                ..Default::default()
            }));
            let mut channel = Out::channel(1 << 20);
            dispatch_admitted(
                ctx,
                &session,
                &channel.out,
                "workspace.script.run.request",
                Some("req-1"),
                &body,
            )
            .await;
            match tokio::time::timeout(std::time::Duration::from_secs(60), channel.rx.recv()).await
            {
                Ok(Some(Outbound::Text(text))) => serde_json::from_str(&text).unwrap(),
                other => panic!("expected script.run reply, got {other:?}"),
            }
        }
        let wid = workspace.workspace_id.clone();
        let ok = dispatch(
            &ctx,
            &[PERM_WORKSPACE_WRITE],
            json!({ "workspaceId": wid, "script": "hello" }),
        )
        .await;
        assert_eq!(ok["type"], "workspace.script.run.response", "{ok}");
        assert_eq!(ok["payload"]["workspaceId"], wid);
        assert_eq!(ok["payload"]["success"], true);
        assert_eq!(ok["payload"]["exitCode"], 0);
        assert!(
            ok["payload"]["stdout"]
                .as_str()
                .unwrap()
                .contains("hello-from-script"),
            "{ok}"
        );
        // Non-zero exit settles as a result, not an rpc_error.
        let failed = dispatch(
            &ctx,
            &[PERM_WORKSPACE_WRITE],
            json!({ "workspaceId": wid, "script": "fail" }),
        )
        .await;
        assert_eq!(failed["payload"]["success"], false, "{failed}");
        assert_eq!(failed["payload"]["exitCode"], 3);
        for permissions in [
            vec![PERM_WORKSPACE_READ],
            vec![PERM_HUB_EXECUTE],
            vec![PERM_WORKSPACE_MANAGE],
        ] {
            let denied = dispatch(
                &ctx,
                &permissions,
                json!({ "workspaceId": wid, "script": "hello" }),
            )
            .await;
            assert_eq!(
                denied["error"]["code"], "permission_denied",
                "{permissions:?}: {denied}"
            );
        }
        let unknown_ws = dispatch(
            &ctx,
            &[PERM_WORKSPACE_WRITE],
            json!({ "workspaceId": "no-such-workspace", "script": "hello" }),
        )
        .await;
        assert_eq!(unknown_ws["error"]["code"], "workspace_not_found");
        let unknown_script = dispatch(
            &ctx,
            &[PERM_WORKSPACE_WRITE],
            json!({ "workspaceId": wid, "script": "nope" }),
        )
        .await;
        assert_eq!(unknown_script["error"]["code"], "invalid_request");
        let blank = dispatch(
            &ctx,
            &[PERM_WORKSPACE_WRITE],
            json!({ "workspaceId": wid, "script": "  " }),
        )
        .await;
        assert_eq!(blank["error"]["code"], "invalid_request");
    }

    #[tokio::test]
    async fn password_hash_cap_refuses_past_limit_and_recovers() {
        // bcrypt hashing was unbounded: exhaust the hash slots
        // and password-set must refuse resource_limit without
        // hashing; freeing a slot lets the same call through.
        let home = tempfile::tempdir().unwrap();
        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let auth = Arc::new(AuthManager::new(home.path().to_path_buf(), None));
        let ctx = RpcContext {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: auth.clone(),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            auth_kind: Some("localCredential".to_string()),
            permissions: [
                PERM_DAEMON_MANAGE.to_string(),
                PERM_ACCESS_MANAGE.to_string(),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }));
        async fn set_password(ctx: &RpcContext, session: &Arc<Mutex<SessionState>>) -> Value {
            let mut channel = Out::channel(1 << 20);
            dispatch_admitted(
                ctx,
                session,
                &channel.out,
                "daemon.auth.password.set.request",
                Some("req-1"),
                &json!({ "password": "planted-fake-password" }),
            )
            .await;
            match tokio::time::timeout(std::time::Duration::from_secs(60), channel.rx.recv()).await
            {
                Ok(Some(Outbound::Text(text))) => serde_json::from_str(&text).unwrap(),
                other => panic!("expected password.set reply, got {other:?}"),
            }
        }
        let held: Vec<_> = (0..crate::auth::MAX_CONCURRENT_PASSWORD_HASHES)
            .map(|_| {
                auth.password_hash_slots
                    .clone()
                    .try_acquire_owned()
                    .expect("hash slot")
            })
            .collect();
        let refused = set_password(&ctx, &session).await;
        assert_eq!(refused["error"]["code"], "resource_limit", "{refused}");
        assert!(!auth.password_configured(), "refused set hashed/stored");
        drop(held);
        let accepted = set_password(&ctx, &session).await;
        assert_eq!(
            accepted["payload"]["passwordConfigured"], true,
            "{accepted}"
        );
        assert!(auth.password_configured());
    }

    #[tokio::test]
    async fn password_set_precap_preserves_error_precedence() {
        // Borrowed caps must not reorder refusals: missing
        // beats wrong-type beats managed_by_env beats
        // oversize-new beats current-required beats
        // incorrect-current, and an oversize current still
        // records its limiter failure.
        fn make_ctx(home: &std::path::Path, auth: Arc<AuthManager>) -> RpcContext {
            let hosts = Arc::new(agents_core::HostRegistry::new(home));
            RpcContext {
                core: AgentsCore::new(agents_core::CoreConfig::new(home.to_path_buf())),
                server_id: "srv-test".to_string(),
                hostname: "host-test".to_string(),
                auth,
                auth_required: true,
                registry: Arc::new(Mutex::new(HashMap::new())),
                plugins: Arc::new(agents_plugins::PluginManager::new(
                    None,
                    Some(home.to_path_buf()),
                )),
                skills: Arc::new(agents_core::SkillsController::new(
                    home.to_path_buf(),
                    home,
                    &home.join("skills-source"),
                )),
                host_links: Arc::new(crate::host_link::HostLinkManager::new(
                    hosts.clone(),
                    "srv-test".to_string(),
                )),
                hosts,
                forge_poll_budget: Arc::new(std::sync::Mutex::new(
                    agents_core::forge_github::PollBudget::default(),
                )),
                config_update_lock: Arc::new(Mutex::new(())),
                eviction_lock: Arc::new(Mutex::new(())),
                global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
                global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
                global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
                #[cfg(test)]
                commit_counters: Default::default(),
            }
        }
        fn session(auth_kind: &str) -> Arc<Mutex<SessionState>> {
            Arc::new(Mutex::new(SessionState {
                authenticated: true,
                auth_kind: Some(auth_kind.to_string()),
                permissions: [
                    PERM_DAEMON_MANAGE.to_string(),
                    PERM_ACCESS_MANAGE.to_string(),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            }))
        }
        async fn set_password(
            ctx: &RpcContext,
            session: &Arc<Mutex<SessionState>>,
            body: Value,
        ) -> Value {
            let mut channel = Out::channel(1 << 20);
            dispatch_admitted(
                ctx,
                session,
                &channel.out,
                "daemon.auth.password.set.request",
                Some("req-1"),
                &body,
            )
            .await;
            match tokio::time::timeout(std::time::Duration::from_secs(60), channel.rx.recv()).await
            {
                Ok(Some(Outbound::Text(text))) => serde_json::from_str(&text).unwrap(),
                other => panic!("expected password.set reply, got {other:?}"),
            }
        }
        let oversize = "x".repeat(crate::auth::MAX_PASSWORD_BYTES + 1);

        // Env-managed: oversize new still answers
        // managed_by_env; wrong type still beats it.
        let home = tempfile::tempdir().unwrap();
        let auth = Arc::new(AuthManager::new(
            home.path().to_path_buf(),
            Some("env-secret".to_string()),
        ));
        let ctx = make_ctx(home.path(), auth);
        let local = session("localCredential");
        let reply = set_password(&ctx, &local, json!({ "password": oversize })).await;
        assert_eq!(reply["error"]["code"], "managed_by_env", "{reply}");
        let reply = set_password(&ctx, &local, json!({ "password": 42 })).await;
        assert_eq!(reply["error"]["code"], "invalid_password", "{reply}");
        let reply = set_password(&ctx, &local, json!({})).await;
        assert_eq!(reply["error"]["code"], "invalid_request", "{reply}");

        // Stored password, password session: oversize new
        // beats the current-password proof; a missing
        // current beats an incorrect one; an oversize
        // current is incorrect and records the failure.
        let home = tempfile::tempdir().unwrap();
        let auth = Arc::new(AuthManager::new(home.path().to_path_buf(), None));
        auth.set_password_hash(Some(AuthManager::hash_password("correct horse").unwrap()))
            .unwrap();
        let ctx = make_ctx(home.path(), auth.clone());
        let pw = session("password");
        let reply = set_password(&ctx, &pw, json!({ "password": oversize })).await;
        assert_eq!(reply["error"]["code"], "invalid_password", "{reply}");
        let reply = set_password(&ctx, &pw, json!({ "password": "new-secret" })).await;
        assert_eq!(
            reply["error"]["code"], "current_password_required",
            "{reply}"
        );
        let failures = auth.password_limiter.consecutive_failures();
        let reply = set_password(
            &ctx,
            &pw,
            json!({ "password": "new-secret", "currentPassword": oversize }),
        )
        .await;
        assert_eq!(reply["error"]["code"], "incorrect_password", "{reply}");
        assert_eq!(
            auth.password_limiter.consecutive_failures(),
            failures + 1,
            "oversize current must record its limiter failure"
        );
    }

    #[tokio::test]
    async fn virtual_channel_cannot_second_hop_but_manages_registrations() {
        // A virtual channel is already one routed hop: it
        // must not select another host via host.call/host.probe
        // (docs/connected-hosts.md), even holding tunnel.manage.
        // Registration management stays available under the
        // qualified producer: host.add/list/update/remove.
        let home = tempfile::tempdir().unwrap();
        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let ctx = RpcContext {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: Arc::new(AuthManager::new(home.path().to_path_buf(), None)),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        let producer = "route:principal-a:server-a:producer-a".to_string();
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            virtual_channel: true,
            source_id: Some(producer.clone()),
            permissions: [PERM_TUNNEL_MANAGE.to_string(), PERM_DAEMON_READ.to_string()]
                .into_iter()
                .collect(),
            ..Default::default()
        }));
        async fn dispatch(
            ctx: &RpcContext,
            session: &Arc<Mutex<SessionState>>,
            msg_type: &str,
            body: Value,
        ) -> Value {
            let mut channel = Out::channel(1 << 20);
            dispatch_admitted(ctx, session, &channel.out, msg_type, Some("req-1"), &body).await;
            // host.call/probe are long RPCs on a direct session;
            // on a virtual channel the refusal is synchronous.
            // Management RPCs (add/update/remove) are spawned
            // flock-bound long RPCs; the helper awaits replies,
            // so dependent calls stay ordered in this test.
            // Flock-bound mutations are spawned long RPCs now:
            // await the reply instead of expecting it inline.
            match tokio::time::timeout(std::time::Duration::from_secs(60), channel.rx.recv()).await
            {
                Ok(Some(Outbound::Text(text))) => serde_json::from_str(&text).unwrap(),
                other => panic!("expected text frame for {msg_type}, got {other:?}"),
            }
        }

        for (msg_type, body) in [
            (
                "host.call.request",
                json!({ "registrationId": "reg-1", "rpc": "agent.list.request" }),
            ),
            ("host.probe.request", json!({ "registrationId": "reg-1" })),
        ] {
            let reply = dispatch(&ctx, &session, msg_type, body).await;
            assert_eq!(
                reply["error"]["code"], "permission_denied",
                "{msg_type} on virtual channel: {reply}"
            );
            assert!(
                reply["error"]["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("no second hop")),
                "{msg_type}: {reply}"
            );
        }

        // host.add inside the channel registers under the
        // qualified producer; list/update/remove keep working.
        let added = dispatch(
            &ctx,
            &session,
            "host.add.request",
            json!({
                "sourceKey": "desk",
                "label": "Desk",
                "url": "ws://127.0.0.1:6767",
            }),
        )
        .await;
        let registration_id = added["payload"]["host"]["registrationId"]
            .as_str()
            .unwrap_or_else(|| panic!("host.add on virtual channel: {added}"))
            .to_string();
        assert_eq!(added["payload"]["host"]["producer"], producer, "{added}");

        let list = dispatch(&ctx, &session, "host.list.request", json!({})).await;
        assert_eq!(
            list["payload"]["hosts"].as_array().map(|h| h.len()),
            Some(1),
            "{list}"
        );

        let updated = dispatch(
            &ctx,
            &session,
            "host.update.request",
            json!({ "registrationId": registration_id, "label": "Desk 2" }),
        )
        .await;
        assert_eq!(updated["payload"]["host"]["label"], "Desk 2", "{updated}");

        let removed = dispatch(
            &ctx,
            &session,
            "host.remove.request",
            json!({ "registrationId": registration_id }),
        )
        .await;
        assert_eq!(removed["payload"]["removed"], true, "{removed}");

        // A direct (non-virtual) session is not refused by the
        // second-hop gate: host.probe reaches the link manager
        // and fails on the unknown registration instead. It is
        // a long RPC, so await its spawned reply.
        let direct = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            permissions: [PERM_TUNNEL_MANAGE.to_string()].into_iter().collect(),
            ..Default::default()
        }));
        let mut channel = Out::channel(1 << 20);
        dispatch_admitted(
            &ctx,
            &direct,
            &channel.out,
            "host.probe.request",
            Some("req-direct"),
            &json!({ "registrationId": "no-such-registration" }),
        )
        .await;
        let frame = tokio::time::timeout(std::time::Duration::from_secs(60), channel.rx.recv())
            .await
            .expect("direct probe reply in time")
            .expect("outbound channel open");
        let Outbound::Text(text) = frame else {
            panic!("expected text frame, got {frame:?}");
        };
        let reply: Value = serde_json::from_str(&text).unwrap();
        assert_ne!(
            reply["error"]["code"], "permission_denied",
            "direct session must pass the second-hop gate: {reply}"
        );
    }

    #[tokio::test]
    async fn service_revoke_guards_fail_closed_on_store_error() {
        // The service-principal revoke guards looked the
        // target up with `.ok().flatten()`: a store load error
        // read as "not a service principal/credential" and
        // waved the revoke through to the mutation. Lookup
        // errors must refuse; only a genuinely absent row
        // (`Ok(None)`) proceeds.
        let home = tempfile::tempdir().unwrap();
        let auth = Arc::new(AuthManager::new(home.path().to_path_buf(), None));
        let owner = owner_permissions();
        let mint = |kind: PrincipalKind| {
            let created = auth
                .create_invitation_typed(
                    &owner,
                    Some(vec![PERM_ACCESS_MANAGE.to_string()]),
                    600,
                    None,
                    kind,
                    None,
                )
                .unwrap();
            auth.redeem_invitation(&created.code).unwrap()
        };
        let caller = mint(PrincipalKind::Service);
        let target = mint(PrincipalKind::Service);
        let device = mint(PrincipalKind::Device);
        assert_eq!(auth.principal_kind_of("no-such-principal").unwrap(), None);
        assert_eq!(auth.credential_owner("no-such-credential").unwrap(), None);

        let hosts = Arc::new(agents_core::HostRegistry::new(home.path()));
        let ctx = RpcContext {
            core: AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf())),
            server_id: "srv-test".to_string(),
            hostname: "host-test".to_string(),
            auth: auth.clone(),
            auth_required: true,
            registry: Arc::new(Mutex::new(HashMap::new())),
            plugins: Arc::new(agents_plugins::PluginManager::new(
                None,
                Some(home.path().to_path_buf()),
            )),
            skills: Arc::new(agents_core::SkillsController::new(
                home.path().to_path_buf(),
                home.path(),
                &home.path().join("skills-source"),
            )),
            host_links: Arc::new(crate::host_link::HostLinkManager::new(
                hosts.clone(),
                "srv-test".to_string(),
            )),
            hosts,
            forge_poll_budget: Arc::new(std::sync::Mutex::new(
                agents_core::forge_github::PollBudget::default(),
            )),
            config_update_lock: Arc::new(Mutex::new(())),
            eviction_lock: Arc::new(Mutex::new(())),
            global_long_rpc_slots: Arc::new(tokio::sync::Semaphore::new(MAX_GLOBAL_LONG_RPCS)),
            global_outbound: GlobalOutbound::new(MAX_GLOBAL_OUTBOUND_QUEUED_BYTES),
            global_inbound: GlobalInbound::new(MAX_GLOBAL_INBOUND_BYTES),
            #[cfg(test)]
            commit_counters: Default::default(),
        };
        let session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            auth_kind: Some("credential".to_string()),
            principal_id: Some(caller.principal_id.clone()),
            credential_id: Some(caller.credential_id.clone()),
            principal_kind: Some(PrincipalKind::Service),
            permissions: [PERM_ACCESS_MANAGE.to_string()].into_iter().collect(),
            ..Default::default()
        }));
        async fn dispatch(
            ctx: &RpcContext,
            session: &Arc<Mutex<SessionState>>,
            msg_type: &str,
            body: Value,
        ) -> Value {
            let mut channel = Out::channel(1 << 20);
            dispatch_admitted(ctx, session, &channel.out, msg_type, Some("req-1"), &body).await;
            // Flock-bound mutations are spawned long RPCs now:
            // await the reply instead of expecting it inline.
            match tokio::time::timeout(std::time::Duration::from_secs(60), channel.rx.recv()).await
            {
                Ok(Some(Outbound::Text(text))) => serde_json::from_str(&text).unwrap(),
                other => panic!("expected text frame for {msg_type}, got {other:?}"),
            }
        }

        // Healthy store: service targets are refused, a device
        // principal revoke still goes through.
        let reply = dispatch(
            &ctx,
            &session,
            "daemon.auth.principal.revoke.request",
            json!({ "principalId": target.principal_id }),
        )
        .await;
        assert_eq!(reply["error"]["code"], "permission_denied", "{reply}");
        let reply = dispatch(
            &ctx,
            &session,
            "daemon.auth.credential.revoke.request",
            json!({ "credentialId": target.credential_id }),
        )
        .await;
        assert_eq!(reply["error"]["code"], "permission_denied", "{reply}");
        let reply = dispatch(
            &ctx,
            &session,
            "daemon.auth.principal.revoke.request",
            json!({ "principalId": device.principal_id }),
        )
        .await;
        assert_eq!(reply["payload"]["revoked"], true, "{reply}");

        // Corrupt store: both guards refuse on the lookup
        // error instead of proceeding to the mutation.
        let store_path = home.path().join("daemon-auth.json");
        let saved = std::fs::read(&store_path).unwrap();
        std::fs::write(&store_path, b"not json").unwrap();
        assert!(auth.principal_kind_of(&target.principal_id).is_err());
        assert!(auth.credential_owner(&target.credential_id).is_err());
        let reply = dispatch(
            &ctx,
            &session,
            "daemon.auth.principal.revoke.request",
            json!({ "principalId": target.principal_id }),
        )
        .await;
        assert_eq!(reply["error"]["code"], "auth_store_error", "{reply}");
        let reply = dispatch(
            &ctx,
            &session,
            "daemon.auth.credential.revoke.request",
            json!({ "credentialId": target.credential_id }),
        )
        .await;
        assert_eq!(reply["error"]["code"], "auth_store_error", "{reply}");

        // Restored: the target was never revoked.
        std::fs::write(&store_path, saved).unwrap();
        assert_eq!(
            auth.principal_kind_of(&target.principal_id).unwrap(),
            Some(PrincipalKind::Service)
        );
        assert_eq!(
            auth.credential_owner(&target.credential_id).unwrap(),
            Some((target.principal_id.clone(), PrincipalKind::Service))
        );
        assert!(auth.authenticate_credential(&target.token).is_ok());
    }

    #[tokio::test]
    async fn lagged_fanout_close_admitted_only() {
        let registry: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));
        let admitted_id = Uuid::new_v4();
        let admitted = Out::channel(4096);
        let mut admitted_rx = admitted.rx;
        let admitted_session = Arc::new(Mutex::new(SessionState {
            authenticated: true,
            subscriptions: [None].into_iter().collect(),
            ..Default::default()
        }));
        registry.lock().await.insert(
            admitted_id,
            ConnHandle {
                tx: admitted.out,
                session: admitted_session.clone(),
            },
        );
        let pending_id = Uuid::new_v4();
        let pending = Out::channel(4096);
        let mut pending_rx = pending.rx;
        registry.lock().await.insert(
            pending_id,
            ConnHandle {
                tx: pending.out,
                session: Arc::new(Mutex::new(SessionState::default())),
            },
        );

        let closed = close_admitted_sessions(
            &registry,
            close_code::THROTTLED,
            "event stream lagged; reconnect and resync",
        )
        .await;
        assert_eq!(closed, 1);
        match admitted_rx.recv().await.unwrap() {
            Outbound::Close(code, reason) => {
                assert_eq!(code, 1013);
                assert!(reason.contains("resync"), "{reason}");
            }
            other => panic!("expected close, got {other:?}"),
        }
        {
            let session = admitted_session.lock().await;
            assert!(!session.authenticated);
            assert!(session.closed);
            assert!(session.subscriptions.is_empty());
        }
        // Registry keeps only the unauthenticated socket, which
        // received nothing.
        let registry = registry.lock().await;
        assert!(!registry.contains_key(&admitted_id));
        assert!(registry.contains_key(&pending_id));
        assert!(pending_rx.try_recv().is_err());
    }

    #[test]
    fn evict_clears_identity_fields() {
        let mut session = SessionState {
            authenticated: true,
            principal_id: Some("prin-1".into()),
            credential_id: Some("cred-1".into()),
            principal_kind: Some(crate::auth::PrincipalKind::Service),
            auth_kind: Some("credential".into()),
            client_id: Some("client-1".into()),
            client_type: Some("cli".into()),
            source_id: Some("host-1".into()),
            ..Default::default()
        };
        let _ = session.evict();
        assert!(!session.authenticated);
        assert!(session.principal_id.is_none());
        assert!(session.credential_id.is_none());
        assert!(session.principal_kind.is_none());
        assert!(session.auth_kind.is_none());
        assert!(session.client_id.is_none());
        assert!(session.client_type.is_none());
        assert!(session.source_id.is_none());
    }

    #[test]
    fn global_inbound_budget_try_acquire_and_release() {
        let account = GlobalInbound::new(100);
        let a = account.try_acquire(60).expect("fits");
        assert!(account.try_acquire(41).is_none(), "over budget refused");
        let b = account.try_acquire(40).expect("exactly fits");
        assert_eq!(account.used_bytes(), 100);
        drop(a);
        assert_eq!(account.used_bytes(), 40);
        assert!(account.try_acquire(60).is_some());
        drop(b);
        // Estimate charges string payload, not just node count.
        let est = estimate_value_bytes(&json!({ "prompt": "x".repeat(1000) }));
        assert!(est >= 1000, "{est}");
    }

    #[test]
    fn estimate_value_bytes_charges_below_former_depth_cut() {
        // Regression: the recursive walk returned at depth
        // > 64 without charging the subtree, so a long-RPC
        // body nested past the cut retained its clone nearly
        // free against the inbound budget.
        let mut value = json!("x".repeat(1_000_000));
        for _ in 0..100 {
            value = Value::Array(vec![value]);
        }
        let est = estimate_value_bytes(&value);
        assert!(est >= 1_000_000, "{est}");
        // A small budget trips on the deep payload instead of
        // the estimate slipping under it.
        assert!(est > 4096, "{est}");
        // Deep but tiny still estimates tiny: the charge is
        // the real subtree, not a depth sentinel refusal.
        let mut tiny = json!(1);
        for _ in 0..100 {
            tiny = Value::Array(vec![tiny]);
        }
        // 100 containers at the retained container charge
        // plus the scalar node.
        assert_eq!(estimate_value_bytes(&tiny), 100 * 128 + 64);
    }

    #[test]
    fn estimate_value_bytes_covers_retained_for_dense_containers_and_objects() {
        // Regression: the daemon-local walk charged 64 B per
        // container and no node charge for map keys, so a
        // container/map-dense clone was charged ~half the
        // retained size the core estimator prices it at —
        // the clone could pin ~2x its inbound charge. The
        // estimate must cover `retained_len_capped` for both
        // dense shapes.
        let empties = Value::Array(vec![Value::Array(vec![]); 1_000]);
        let est = estimate_value_bytes(&empties);
        let retained = agents_core::retained_len_capped(&empties, usize::MAX);
        assert!(est >= retained, "empties est {est} < retained {retained}");
        assert!(est >= 1_000 * 128, "empties est {est}");
        let object = Value::Object((0..1_000).map(|i| (format!("k{i}"), Value::Null)).collect());
        let est = estimate_value_bytes(&object);
        let retained = agents_core::retained_len_capped(&object, usize::MAX);
        assert!(est >= retained, "object est {est} < retained {retained}");
        assert!(est >= 1_000 * 128, "object est {est}");
    }

    #[test]
    fn inbound_charge_counts_parse_expansion_not_raw_length() {
        // A number-dense frame charges its Value-tree
        // expansion, so a second concurrent one is refused
        // (the handle_inbound path closes 1013 on this None)
        // instead of both parsing in parallel past the budget.
        let account = GlobalInbound::new(16 * 1024 * 1024);
        let mut dense = String::from("[");
        while dense.len() < 256 * 1024 {
            dense.push_str("0,");
        }
        dense.push_str("0]");
        let first = account
            .try_acquire_json(dense.as_bytes())
            .expect("first dense frame fits");
        assert!(
            first.charged_bytes() > dense.len() * 16,
            "charged {} for raw {}",
            first.charged_bytes(),
            dense.len()
        );
        assert!(
            account.try_acquire_json(dense.as_bytes()).is_none(),
            "second concurrent dense frame refused"
        );
        // A string-heavy frame of the same raw size charges
        // ~2x raw (text + parsed string), not node expansion,
        // and still fits beside the first.
        let text = format!("{{\"prompt\":\"{}\"}}", "x".repeat(dense.len()));
        let text_guard = account
            .try_acquire_json(text.as_bytes())
            .expect("string-heavy frame fits beside dense frame");
        assert!(text_guard.charged_bytes() < text.len() * 3);
        drop(text_guard);
        drop(first);
        assert_eq!(account.used_bytes(), 0);
    }
}
