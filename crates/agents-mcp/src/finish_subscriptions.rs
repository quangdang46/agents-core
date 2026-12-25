//! Durable finish-notification intent for remote children
//! (issue #3, docs/connected-hosts.md + docs/agent-lifecycle.md).
//!
//! The caller daemon owns the intent: a JSON store at
//! `<core-home>/finish-subscriptions.json` (atomic write, mode 0600)
//! records caller agent, remote child agent, and destination
//! `serverId`. Registration commits before a remote prompt is
//! acknowledged as notifiable; a definitely-unsent prompt removes
//! the intent again, an ambiguous one retains it. Observation polls
//! the destination through the routed `agent.list` RPC: a settled
//! child (idle/error/closed) or a confirmed-missing child dispatches
//! one finish notice into the caller agent's queue and consumes the
//! intent; three failed observation attempts dispatch a
//! status-unknown notice instead (never claiming the child
//! finished); a removed host registration reports unavailability
//! immediately. Intent is removed only after dispatch, so a crash
//! between dispatch and removal can repeat the notice — an
//! at-least-once wakeup, matching the documented semantics.
//! Archived or missing caller agents suppress delivery.
//!
//! A prompt's intent is registered `accepted: false` before the
//! prompt is sent and flipped to accepted only when the
//! destination acknowledges it. An observer may spawn before
//! acceptance (so an ambiguous outcome is still watched), but a
//! settled/missing/unknown reading counts only once the prompt
//! is accepted or the child was actually observed running —
//! otherwise an idle child from before the prompt would report
//! a finish for a turn that never started. Dispatch carries a
//! stable `messageId` derived from the subscription id, so
//! observers in several processes racing the same intent claim
//! one durable receipt and dispatch one notice.

use agents_core::tasks::MessageSenderKind;
use agents_core::AgentsCore;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use std::time::Instant;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishSubscription {
    pub id: String,
    pub caller_agent_id: String,
    pub child_agent_id: String,
    pub server_id: String,
    /// The destination acknowledged the prompt this watch is
    /// for. `false` from registration until acceptance; legacy
    /// records without the field read as accepted (their
    /// observer spawned unguarded).
    pub accepted: bool,
    /// Unknown fields from a newer build, preserved across
    /// load/save so this build never strips state it does not
    /// model.
    pub extra: serde_json::Map<String, Value>,
}

impl FinishSubscription {
    fn to_json(&self) -> Value {
        let mut object = self.extra.clone();
        object.insert("id".into(), json!(self.id));
        object.insert("callerAgentId".into(), json!(self.caller_agent_id));
        object.insert("childAgentId".into(), json!(self.child_agent_id));
        object.insert("serverId".into(), json!(self.server_id));
        object.insert("accepted".into(), json!(self.accepted));
        Value::Object(object)
    }

    fn from_json(value: &Value) -> Option<Self> {
        Some(FinishSubscription {
            id: value.get("id")?.as_str()?.to_string(),
            caller_agent_id: value.get("callerAgentId")?.as_str()?.to_string(),
            child_agent_id: value.get("childAgentId")?.as_str()?.to_string(),
            server_id: value.get("serverId")?.as_str()?.to_string(),
            accepted: value
                .get("accepted")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            extra: value
                .as_object()
                .map(|object| {
                    object
                        .iter()
                        .filter(|(key, _)| {
                            !matches!(
                                key.as_str(),
                                "id" | "callerAgentId" | "childAgentId" | "serverId" | "accepted"
                            )
                        })
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect()
                })
                .unwrap_or_default(),
        })
    }
}

/// Live finish-subscription cap. The store byte cap alone
/// allows tens of thousands of tiny intents; coalescing an
/// existing caller/child/host watch always passes, only new
/// watches past the cap refuse. A legacy/hand-written store
/// can already exceed it: observer admission (agents-mcp
/// `FinishObserverState`) then resumes up to the cap and
/// queues the remainder FIFO, promoting as observers finish,
/// so resume never spawns unbounded tasks and excess intent
/// is never dropped.
pub const MAX_FINISH_SUBSCRIPTIONS: usize = 1024;
/// Consecutive terminal readings while the prompt is still
/// unaccepted and the child was never seen running (the
/// caller crashed between destination acceptance and
/// mark_accepted, and the child settled before resume):
/// past this, dispatch a status-unknown notice and consume
/// instead of polling forever. Same bound as inconclusive
/// readings.
const MAX_UNACCEPTED_TERMINAL_READINGS: u32 = 120;
/// Captured-outcome dispatch retries before the observer
/// stops and leaves the intent for a later resume, instead
/// of reloading the store and retrying every poll forever.
const MAX_DISPATCH_ATTEMPTS: u32 = 120;

pub fn store_path(home: &Path) -> PathBuf {
    home.join("finish-subscriptions.json")
}

/// Load the intent store. A missing file is an empty store; a
/// corrupt file is an error, never a silent reset that would drop
/// outstanding notifications. Returns the full store even past
/// [`MAX_FINISH_SUBSCRIPTIONS`]: truncating here would make
/// every load-modify-save (register/remove/mark) silently drop
/// the excess intent. The cap is enforced at registration and
/// at observer admission, not by hiding stored intent.
pub fn load(home: &Path) -> Result<Vec<FinishSubscription>, String> {
    let path = store_path(home);
    let text = match agents_core::read_to_string_capped(&path, agents_core::MAX_STATE_FILE_BYTES) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(format!("read {}: {e}", path.display())),
    };
    let value: Value = serde_json::from_str(&text)
        .map_err(|e| format!("{} is not valid JSON: {e}", path.display()))?;
    let items = value
        .as_array()
        .ok_or_else(|| format!("{} must contain a JSON array", path.display()))?;
    items
        .iter()
        .map(|item| {
            FinishSubscription::from_json(item)
                .ok_or_else(|| format!("{} contains a malformed subscription", path.display()))
        })
        .collect()
}

fn save(home: &Path, subscriptions: &[FinishSubscription]) -> Result<(), String> {
    agents_core::config::ensure_core_home(home)
        .map_err(|e| format!("create {}: {e}", home.display()))?;
    let path = store_path(home);
    let body = Value::Array(subscriptions.iter().map(|s| s.to_json()).collect()).to_string();
    // Never write a store the capped loader would refuse:
    // refuse before touching the file so the previous store
    // (with its outstanding intents) survives intact.
    if body.len() as u64 > agents_core::MAX_STATE_FILE_BYTES {
        return Err(format!(
            "write {}: finish-subscriptions store would exceed the {}-byte state cap",
            path.display(),
            agents_core::MAX_STATE_FILE_BYTES
        ));
    }
    agents_fs::atomic_file::write_file_atomic_private(&path, body.as_bytes())
        .map_err(|e| format!("write {}: {e}", path.display()))
}

/// Register intent, coalescing an existing registration for the same
/// caller/child/host into one watch. Returns the subscription.
/// Held store lock: in-process mutex first, then the cross-process
/// flock. Same-process contenders queue on the mutex with no
/// timeout; only one thread per process ever polls the flock, so a
/// burst of registrations in one process cannot starve each other
/// past the flock wait while each holder fsyncs under the lock
/// (the CI flake this fixes: 16 threads, 5s flock wait, slow disk).
struct StoreLock {
    _mutex: std::sync::MutexGuard<'static, ()>,
    _file: agents_fs::file_lock::FileLock,
}

fn store_lock(home: &Path) -> Result<StoreLock, String> {
    static MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());
    // A panicked holder must not wedge every later registration:
    // the store file itself is only mutated via atomic rename, so
    // recovering the guard is safe.
    let mutex = MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    // Cross-process RMW lock: several MCP processes plus the daemon
    // observer share this store; unlocked load->save lost intents.
    agents_core::config::ensure_core_home(home)
        .map_err(|e| format!("create {}: {e}", home.display()))?;
    let file = agents_fs::file_lock::FileLock::acquire(
        &agents_fs::file_lock::lock_path_for(&store_path(home)),
        Duration::from_secs(10),
    )
    .map_err(|e| format!("lock finish-subscriptions store: {e}"))?;
    Ok(StoreLock {
        _mutex: mutex,
        _file: file,
    })
}

/// Register an already-accepted watch (remote creation, whose
/// response is the acceptance). Coalesces per caller/child/host.
pub fn register(
    home: &Path,
    caller_agent_id: &str,
    child_agent_id: &str,
    server_id: &str,
) -> Result<FinishSubscription, String> {
    Ok(register_inner(home, caller_agent_id, child_agent_id, server_id, true)?.0)
}

/// Register intent before a prompt is sent: `accepted: false`
/// until [`mark_accepted`]. Returns the subscription and whether
/// this call created it — a definitely-unsent prompt withdraws
/// only its own new intent, never a coalesced earlier watch.
pub fn register_pending(
    home: &Path,
    caller_agent_id: &str,
    child_agent_id: &str,
    server_id: &str,
) -> Result<(FinishSubscription, bool), String> {
    register_inner(home, caller_agent_id, child_agent_id, server_id, false)
}

fn register_inner(
    home: &Path,
    caller_agent_id: &str,
    child_agent_id: &str,
    server_id: &str,
    accepted: bool,
) -> Result<(FinishSubscription, bool), String> {
    // Ids are persisted and echoed in notices; bound them at
    // registration (1..=256 bytes, the id cap used elsewhere)
    // instead of letting one registration bloat the store
    // toward the state cap.
    for (field, value) in [
        ("callerAgentId", caller_agent_id),
        ("childAgentId", child_agent_id),
        ("serverId", server_id),
    ] {
        if value.is_empty() || value.len() > 256 {
            return Err(format!("{field} must be 1..=256 bytes"));
        }
    }
    let _lock = store_lock(home)?;
    let mut subscriptions = load(home)?;
    if let Some(existing) = subscriptions.iter_mut().find(|s| {
        s.caller_agent_id == caller_agent_id
            && s.child_agent_id == child_agent_id
            && s.server_id == server_id
    }) {
        // Acceptance only ever upgrades: a pending registration
        // coalescing onto an accepted watch must not re-guard it.
        if accepted && !existing.accepted {
            existing.accepted = true;
            let upgraded = existing.clone();
            save(home, &subscriptions)?;
            return Ok((upgraded, false));
        }
        return Ok((existing.clone(), false));
    }
    if subscriptions.len() >= MAX_FINISH_SUBSCRIPTIONS {
        return Err(format!(
            "too many live finish subscriptions (cap {MAX_FINISH_SUBSCRIPTIONS});              refusing a new watch"
        ));
    }
    let subscription = FinishSubscription {
        id: {
            // pid + nanos + process counter: nanos alone collided
            // for registrations in the same tick across processes.
            use std::sync::atomic::{AtomicU64, Ordering};
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            format!(
                "fin-{}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            )
        },
        caller_agent_id: caller_agent_id.to_string(),
        child_agent_id: child_agent_id.to_string(),
        server_id: server_id.to_string(),
        accepted,
        extra: Default::default(),
    };
    subscriptions.push(subscription.clone());
    save(home, &subscriptions)?;
    Ok((subscription, true))
}

/// Flip a pending intent to accepted after the destination
/// acknowledges the prompt. Returns the updated subscription,
/// or `None` when the intent is already gone (consumed).
pub fn mark_accepted(home: &Path, id: &str) -> Result<Option<FinishSubscription>, String> {
    let _lock = store_lock(home)?;
    let mut subscriptions = load(home)?;
    let Some(subscription) = subscriptions.iter_mut().find(|s| s.id == id) else {
        return Ok(None);
    };
    if !subscription.accepted {
        subscription.accepted = true;
        let updated = subscription.clone();
        save(home, &subscriptions)?;
        return Ok(Some(updated));
    }
    Ok(Some(subscription.clone()))
}

/// Remove one intent by id (consumed after dispatch, or withdrawn
/// after a definitely-unsent prompt).
pub fn remove(home: &Path, id: &str) -> Result<(), String> {
    let _lock = store_lock(home)?;
    let mut subscriptions = load(home)?;
    let before = subscriptions.len();
    subscriptions.retain(|s| s.id != id);
    if subscriptions.len() != before {
        save(home, &subscriptions)?;
    }
    Ok(())
}

/// Async entry points for the store operations above. Every
/// operation takes the cross-process flock (a blocking poll
/// with a 10s wait), reads up to the 4MiB state cap, and
/// fsyncs on save — none of that may run on an async worker,
/// where a contended flock or a slow fsync stalls the
/// runtime for seconds. Each wrapper runs the unchanged
/// sync implementation on the blocking pool, preserving the
/// lock timeout, the read cap, the fsync behavior, and the
/// error strings exactly.
async fn run_blocking<T, F>(what: &str, f: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, String> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| format!("finish-subscriptions {what} task failed: {e}"))?
}

/// [`load`] on the blocking pool.
pub async fn load_async(home: PathBuf) -> Result<Vec<FinishSubscription>, String> {
    run_blocking("load", move || load(&home)).await
}

/// [`register`] on the blocking pool.
pub async fn register_async(
    home: PathBuf,
    caller_agent_id: String,
    child_agent_id: String,
    server_id: String,
) -> Result<FinishSubscription, String> {
    run_blocking("register", move || {
        register(&home, &caller_agent_id, &child_agent_id, &server_id)
    })
    .await
}

/// [`register_pending`] on the blocking pool.
pub async fn register_pending_async(
    home: PathBuf,
    caller_agent_id: String,
    child_agent_id: String,
    server_id: String,
) -> Result<(FinishSubscription, bool), String> {
    run_blocking("register", move || {
        register_pending(&home, &caller_agent_id, &child_agent_id, &server_id)
    })
    .await
}

/// [`mark_accepted`] on the blocking pool.
pub async fn mark_accepted_async(
    home: PathBuf,
    id: String,
) -> Result<Option<FinishSubscription>, String> {
    run_blocking("mark-accepted", move || mark_accepted(&home, &id)).await
}

/// [`remove`] on the blocking pool.
pub async fn remove_async(home: PathBuf, id: String) -> Result<(), String> {
    run_blocking("remove", move || remove(&home, &id)).await
}

/// What one observation poll concluded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    /// Child observed running/initializing: the turn this watch
    /// is for demonstrably started.
    Running,
    /// No conclusion (unknown status, malformed payload).
    Pending,
    /// Child settled with this wire status.
    Settled(String),
    /// Destination answered and the child is not there.
    Missing,
}

/// Whether a terminal reading may dispatch yet: only after the
/// prompt was accepted, or after the child was observed running.
/// A pending prompt whose child merely sits idle from before
/// the prompt must not report a finish.
/// Poll params: background/archived children are filtered out
/// of a default `agent.list`, which read as Missing and
/// consumed the watch while the child was still running.
fn poll_params() -> Value {
    json!({"includeArchived": true, "includeBackground": true})
}

fn outcome_counts(accepted: bool, seen_running: bool) -> bool {
    accepted || seen_running
}

/// Classify an `agent.list` payload for one child.
pub fn observe(payload: &Value, child_agent_id: &str) -> Observation {
    let Some(agents) = payload.get("agents").and_then(Value::as_array) else {
        return Observation::Pending;
    };
    let Some(child) = agents
        .iter()
        .find(|a| a.get("id").and_then(Value::as_str) == Some(child_agent_id))
    else {
        return Observation::Missing;
    };
    match child.get("status").and_then(Value::as_str) {
        Some("running" | "initializing") => Observation::Running,
        Some(status @ ("idle" | "error" | "closed")) => Observation::Settled(status.to_string()),
        _ => Observation::Pending,
    }
}

fn notice_text(subscription: &FinishSubscription, outcome: &str) -> String {
    format!(
        "Remote subagent {} on host {} {}.",
        subscription.child_agent_id, subscription.server_id, outcome
    )
}

/// Stable dispatch claim for one subscription: every observer
/// process derives the same `messageId`, so the core's durable
/// prompt receipt admits exactly one notice per subscription.
fn notice_message_id(subscription: &FinishSubscription) -> String {
    let id = format!("finish-notice-{}", subscription.id);
    if id.len() <= 256 {
        return id;
    }
    // Legacy/hand-written ids can exceed the messageId cap;
    // a deterministic hash keeps the claim stable per intent.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in subscription.id.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("finish-notice-{hash:016x}")
}

/// Dispatch the finish notice into the caller agent's queue.
/// Archived/missing callers suppress delivery (Ok). A dispatch
/// failure is an error so the intent is retained and retried —
/// except a claim another observer already holds (same stable
/// `messageId`, possibly with its own outcome text, or left
/// dispatching by a dead process): that notice is the one
/// dispatch for this subscription, so this observer is done.
async fn dispatch(
    core: &AgentsCore,
    subscription: &FinishSubscription,
    outcome: &str,
) -> Result<(), String> {
    match core.snapshot_async(&subscription.caller_agent_id).await {
        None => return Ok(()),
        Some(snapshot) if snapshot.record.archived_at.is_some() => return Ok(()),
        Some(_) => {}
    }
    let message_id = notice_message_id(subscription);
    match core
        .send_message(
            &subscription.caller_agent_id,
            &notice_text(subscription, outcome),
            MessageSenderKind::Agent,
            None,
            Some(&message_id),
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(
            agents_core::AgentsError::MessageIdConflict { .. }
            | agents_core::AgentsError::RequestOutcomeUnknown { .. },
        ) => Ok(()),
        Err(e) => Err(format!("{}: {e}", e.wire_code())),
    }
}

/// Fresh accepted flag for `id` from the store: `None` when the
/// intent is gone (consumed by another observer), the stored
/// flag when present, and the local copy when the store cannot
/// be read (the stable messageId still claims dispatch). The
/// store read runs on the blocking pool ([`load_async`]).
async fn stored_accepted_async(home: PathBuf, subscription: &FinishSubscription) -> Option<bool> {
    let id = subscription.id.clone();
    let local_accepted = subscription.accepted;
    match load_async(home).await {
        Ok(subscriptions) => subscriptions
            .iter()
            .find(|s| s.id == id)
            .map(|s| s.accepted),
        Err(_) => Some(local_accepted),
    }
}

/// Grouped destination polling: every observer for the same
/// `serverId` shares one `agent.list` result per poll
/// interval instead of each subscription issuing its own RPC
/// every interval (N children on one host = N identical
/// lists, N virtual channels). Concurrent observers coalesce
/// on the per-server lock; a result younger than the poll
/// interval is reused. The fetching observer's producer
/// identity carries the call — grants are the same daemon
/// set for every observer, and the payload is host-wide.
/// The shared payload is `Arc`-shared (never cloned per
/// observer) together with its retained-reply charge, so
/// the cached tree stays charged against the host-link
/// retained-reply budget until the cache entry and every
/// observer holding it drop. (`None` charge is test-only:
/// the production fetch always carries one.)
type PollPayload = (
    Arc<Value>,
    Option<Arc<agents_host_link::RetainedReplyGuard>>,
);
type PollSlot = Arc<tokio::sync::Mutex<Option<(Instant, Duration, Result<PollPayload, String>)>>>;

fn poll_slots() -> &'static Mutex<HashMap<String, PollSlot>> {
    static SLOTS: OnceLock<Mutex<HashMap<String, PollSlot>>> = OnceLock::new();
    SLOTS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Release every expired cached payload (and its
/// retained-reply charge) across all slots. A slot whose
/// fetch is in flight is skipped (`try_lock`): its owner
/// replaces the entry when the fetch lands. Without this
/// sweep an expired entry pinned its tree + charge until
/// its own server happened to poll again — with few hosts
/// that could be process lifetime (loop 59 M10).
fn sweep_expired_poll_slots(slots: &HashMap<String, PollSlot>) {
    for slot in slots.values() {
        if let Ok(mut guard) = slot.try_lock() {
            if let Some((at, ttl, _)) = guard.as_ref() {
                if at.elapsed() >= *ttl {
                    *guard = None;
                }
            }
        }
    }
}

async fn grouped_poll<F, Fut>(
    server_id: &str,
    ttl: Duration,
    fetch: F,
) -> Result<PollPayload, String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<PollPayload, String>>,
{
    let slot = {
        let mut slots = poll_slots().lock().unwrap();
        sweep_expired_poll_slots(&slots);
        // Bound the slot map: dead servers' slots are dropped
        // once the map grows past a generous host count.
        if slots.len() > 256 {
            slots.retain(|_, slot| Arc::strong_count(slot) > 1);
        }
        slots
            .entry(server_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone()
    };
    let mut guard = slot.lock().await;
    if let Some((at, _, result)) = guard.as_ref() {
        if at.elapsed() < ttl {
            return result.clone();
        }
    }
    // Expired: release the cached tree and its retained
    // charge before fetching the replacement, so old + new
    // never double-charge the retained-reply budget (the
    // new reply could otherwise refuse against its own
    // predecessor's pin).
    *guard = None;
    let result = fetch().await;
    *guard = Some((Instant::now(), ttl, result.clone()));
    result
}

/// Observe one subscription until it dispatches and is consumed.
/// Polls the destination `agent.list`; three consecutive failed
/// attempts end the watch with a status-unknown notice, a removed
/// registration reports unavailability immediately. Terminal
/// readings count only once the prompt is accepted or the child
/// was observed running (see [`outcome_counts`]); an intent
/// consumed by another observer ends this watch silently.
pub async fn observe_until_settled(
    core: AgentsCore,
    host_links: Arc<agents_host_link::HostLinkManager>,
    mut subscription: FinishSubscription,
    poll_interval: Duration,
) {
    let caller: HashSet<String> = agents_host::session_authorization::daemon_permissions()
        .into_iter()
        .collect();
    let mut failures = 0u32;
    let mut pending_readings = 0u32;
    let mut unaccepted_terminal = 0u32;
    let mut dispatch_attempts = 0u32;
    let mut seen_running = false;
    let mut captured: Option<String> = None;
    loop {
        // A captured outcome retries dispatch only; observation does
        // not re-run and cannot change the reported outcome.
        if let Some(outcome) = &captured {
            if stored_accepted_async(core.home().to_path_buf(), &subscription)
                .await
                .is_none()
            {
                return;
            }
            match dispatch(&core, &subscription, outcome).await {
                Ok(()) => {
                    let _ = remove_async(core.home().to_path_buf(), subscription.id.clone()).await;
                    return;
                }
                Err(_) => {
                    dispatch_attempts += 1;
                    if dispatch_attempts >= MAX_DISPATCH_ATTEMPTS {
                        // Leave the intent stored: a later
                        // resume retries dispatch. Polling
                        // forever here reloads the store each
                        // interval and pins the observer.
                        return;
                    }
                    tokio::time::sleep(poll_interval).await;
                    continue;
                }
            }
        }
        tokio::time::sleep(poll_interval).await;
        let producer = format!("agent:{}", subscription.caller_agent_id);
        // Keyed by home + server: several cores/MCP processes
        // in one process (tests, embedded) must never share a
        // poll result across different host registries.
        let poll_key = format!("{}\0{}", core.home().display(), subscription.server_id);
        let result = grouped_poll(&poll_key, poll_interval, || {
            let host_links = host_links.clone();
            let server_id = subscription.server_id.clone();
            let caller = caller.clone();
            async move {
                let reply = host_links
                    .call_by_server_id(&server_id, "agent.list", poll_params(), &caller, &producer)
                    .await?;
                let (payload, retained) = reply.into_parts();
                Ok((Arc::new(payload), Some(Arc::new(retained))))
            }
        })
        .await;
        // Terminal outcome candidate from this poll, if any.
        let mut terminal: Option<String> = None;
        match result {
            // `_retained` holds the shared retained-reply
            // charge until this reading is observed.
            Ok((payload, _retained)) => {
                failures = 0;
                match observe(&payload, &subscription.child_agent_id) {
                    Observation::Running => {
                        seen_running = true;
                        pending_readings = 0;
                        unaccepted_terminal = 0;
                    }
                    Observation::Pending => {
                        // Unknown status / malformed payload must
                        // not poll forever: cap consecutive
                        // inconclusive readings like failures.
                        pending_readings += 1;
                        if pending_readings >= 120 {
                            terminal = Some(
                                "could not be observed: the destination kept \
                                 reporting an unknown status; its status is unknown"
                                    .to_string(),
                            );
                        }
                    }
                    Observation::Settled(status) => {
                        pending_readings = 0;
                        terminal = Some(format!("finished with status {status}"));
                    }
                    Observation::Missing => {
                        pending_readings = 0;
                        terminal = Some("is no longer present on the destination host".to_string());
                    }
                }
            }
            Err(error) if error.contains("no connected host") => {
                terminal = Some(
                    "could not be observed: the host registration was removed; \
                     its status is unknown"
                        .to_string(),
                );
            }
            Err(_) => {
                failures += 1;
                if failures >= 3 {
                    terminal = Some(
                        "could not be observed after repeated attempts; \
                         its status is unknown"
                            .to_string(),
                    );
                } else {
                    // Capped backoff between observation attempts.
                    tokio::time::sleep(poll_interval * failures).await;
                }
            }
        }
        if let Some(outcome) = terminal {
            match stored_accepted_async(core.home().to_path_buf(), &subscription).await {
                // Another observer consumed the intent.
                None => return,
                Some(accepted) => subscription.accepted = accepted,
            }
            if outcome_counts(subscription.accepted, seen_running) {
                captured = Some(outcome);
            } else {
                // Prompt not yet accepted and child never seen
                // running: this reading predates the turn (or
                // the prompt never landed). Keep watching; the
                // acceptance flip or a running sighting arms it.
                // But not forever: if acceptance was lost to a
                // crash and the child already settled, terminal
                // readings repeat indefinitely — cap them and
                // report status-unknown instead.
                failures = 0;
                unaccepted_terminal += 1;
                if unaccepted_terminal >= MAX_UNACCEPTED_TERMINAL_READINGS {
                    captured = Some(
                        "could not be confirmed: the prompt acceptance was never                          recorded and the child was never observed running;                          its status is unknown"
                            .to_string(),
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poll_params_include_background_and_archived() {
        let params = poll_params();
        assert_eq!(params["includeArchived"], json!(true));
        assert_eq!(params["includeBackground"], json!(true));
        // A background/archived child present in the payload is
        // observed, not Missing.
        let payload = json!({"agents": [{"id": "c1", "status": "running",
            "background": true, "archivedAt": "2026-01-01T00:00:00Z"}]});
        assert_eq!(observe(&payload, "c1"), Observation::Running);
    }

    #[test]
    fn register_coalesces_and_remove_consumes() {
        let home = tempfile::tempdir().unwrap();
        let first = register(home.path(), "parent", "child", "dest").unwrap();
        let again = register(home.path(), "parent", "child", "dest").unwrap();
        assert_eq!(first.id, again.id, "same triple coalesces into one watch");
        let other = register(home.path(), "parent", "child-2", "dest").unwrap();
        assert_ne!(first.id, other.id);
        assert_eq!(load(home.path()).unwrap().len(), 2);
        remove(home.path(), &first.id).unwrap();
        let remaining = load(home.path()).unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].child_agent_id, "child-2");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(store_path(home.path()))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn register_cap_refuses_new_but_coalesces_existing() {
        let home = tempfile::tempdir().unwrap();
        let seeded: Vec<FinishSubscription> = (0..MAX_FINISH_SUBSCRIPTIONS)
            .map(|i| FinishSubscription {
                id: format!("fin-seed-{i}"),
                caller_agent_id: "parent".into(),
                child_agent_id: format!("child-{i}"),
                server_id: "dest".into(),
                accepted: true,
                extra: Default::default(),
            })
            .collect();
        save(home.path(), &seeded).unwrap();
        let err = register(home.path(), "parent", "child-new", "dest").unwrap_err();
        assert!(err.contains("too many live finish subscriptions"), "{err}");
        // Coalescing an existing watch still passes at the cap.
        let existing = register(home.path(), "parent", "child-0", "dest").unwrap();
        assert_eq!(existing.id, "fin-seed-0");
        assert_eq!(load(home.path()).unwrap().len(), MAX_FINISH_SUBSCRIPTIONS);
    }

    #[test]
    fn concurrent_register_loses_nothing() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().to_path_buf();
        let handles: Vec<_> = (0..16)
            .map(|i| {
                let path = path.clone();
                std::thread::spawn(move || {
                    register(&path, "parent", &format!("child-{i}"), "dest").unwrap()
                })
            })
            .collect();
        let mut ids = std::collections::HashSet::new();
        for handle in handles {
            assert!(ids.insert(handle.join().unwrap().id));
        }
        assert_eq!(load(home.path()).unwrap().len(), 16);
    }

    #[test]
    fn observe_classifies_settled_missing_pending() {
        let payload = json!({ "agents": [
            { "id": "a", "status": "running" },
            { "id": "b", "status": "idle" },
        ]});
        assert_eq!(observe(&payload, "a"), Observation::Running);
        assert_eq!(
            observe(&payload, "b"),
            Observation::Settled("idle".to_string())
        );
        assert_eq!(observe(&payload, "gone"), Observation::Missing);
        assert_eq!(observe(&json!({}), "a"), Observation::Pending);
    }

    #[test]
    fn pending_intent_gates_terminal_readings_until_accepted_or_running() {
        // The guard itself: neither accepted nor seen running
        // means a settled reading predates the turn.
        assert!(!outcome_counts(false, false));
        assert!(outcome_counts(true, false));
        assert!(outcome_counts(false, true));

        let home = tempfile::tempdir().unwrap();
        let (pending, created) = register_pending(home.path(), "parent", "child", "dest").unwrap();
        assert!(created);
        assert!(!pending.accepted);
        assert!(!load(home.path()).unwrap()[0].accepted);

        // Coalescing a second pending prompt keeps one watch and
        // reports not-created (its unsent outcome must not
        // withdraw the first watch).
        let (again, created) = register_pending(home.path(), "parent", "child", "dest").unwrap();
        assert_eq!(again.id, pending.id);
        assert!(!created);
        assert_eq!(load(home.path()).unwrap().len(), 1);

        // Acceptance flips durably; a later pending registration
        // coalescing onto it never downgrades it back.
        let accepted = mark_accepted(home.path(), &pending.id).unwrap().unwrap();
        assert!(accepted.accepted);
        assert!(load(home.path()).unwrap()[0].accepted);
        let (again, _) = register_pending(home.path(), "parent", "child", "dest").unwrap();
        assert!(again.accepted);
        assert!(mark_accepted(home.path(), "gone").unwrap().is_none());

        // Legacy records without the field read as accepted.
        std::fs::write(
            store_path(home.path()),
            r#"[{"id":"fin-old","callerAgentId":"p","childAgentId":"c","serverId":"d"}]"#,
        )
        .unwrap();
        assert!(load(home.path()).unwrap()[0].accepted);
    }

    #[tokio::test]
    async fn grouped_poll_shares_one_fetch_per_server_per_interval() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let fetches = Arc::new(AtomicUsize::new(0));
        let fetch = |fetches: Arc<AtomicUsize>| {
            move || {
                let fetches = fetches.clone();
                async move {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    Ok((Arc::new(json!({ "agents": [] })), None))
                }
            }
        };
        // Same server within the interval: one fetch, shared.
        for _ in 0..3 {
            let result = grouped_poll(
                "grouped-test-server",
                Duration::from_secs(60),
                fetch(fetches.clone()),
            )
            .await;
            assert!(result.is_ok());
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        // A different server fetches its own.
        let _ = grouped_poll(
            "grouped-test-other",
            Duration::from_secs(60),
            fetch(fetches.clone()),
        )
        .await;
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        // Zero TTL never reuses.
        let _ = grouped_poll(
            "grouped-test-server",
            Duration::ZERO,
            fetch(fetches.clone()),
        )
        .await;
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn grouped_poll_sweeps_expired_slots_and_releases_charges() {
        // Loop 59 M10: an expired slot for server A must not pin
        // its cached payload (and retained-reply charge) until A
        // happens to poll again — any grouped_poll sweeps expired
        // slots.
        let fetch = |label: &'static str| {
            move || async move { Ok((Arc::new(json!({ "server": label })), None)) }
        };
        let _ = grouped_poll("sweep-test-a", Duration::ZERO, fetch("a"))
            .await
            .unwrap();
        let _ = grouped_poll("sweep-test-b", Duration::from_secs(60), fetch("b"))
            .await
            .unwrap();
        let slots = poll_slots().lock().unwrap();
        let slot_a = slots.get("sweep-test-a").expect("slot a exists").clone();
        let cached_a = slot_a.try_lock().expect("slot a uncontended");
        assert!(
            cached_a.is_none(),
            "expired slot for sweep-test-a still pins its payload after another server polled"
        );
    }

    #[tokio::test]
    async fn dispatch_claims_stable_message_id_once_across_observers() {
        // Two observers (processes) dispatching the same intent:
        // the stable messageId receipt admits one notice; the
        // second dispatch is a duplicate ack, and even a
        // different outcome text resolves as already-claimed
        // instead of retrying forever.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let parent = core
            .agents()
            .create(agents_core::provider::AgentSessionConfig {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let subscription = register(home.path(), &parent.id, "child-1", "dest-server").unwrap();
        assert_eq!(
            notice_message_id(&subscription),
            format!("finish-notice-{}", subscription.id)
        );
        dispatch(&core, &subscription, "finished with status idle")
            .await
            .unwrap();
        dispatch(&core, &subscription, "finished with status idle")
            .await
            .unwrap();
        dispatch(&core, &subscription, "could not be observed")
            .await
            .unwrap();
        let timeline = format!("{:?}", core.fetch_timeline(&parent.id, 0, 100).await);
        assert_eq!(
            timeline.matches("\"Remote subagent child-1").count(),
            1,
            "exactly one notice dispatched: {timeline}"
        );
        core.stop().await.unwrap();
    }

    #[test]
    fn unknown_fields_preserved_and_oversize_save_refused() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            store_path(home.path()),
            r#"[{"id":"fin-1","callerAgentId":"p","childAgentId":"c","serverId":"d","accepted":true,"futureField":{"x":1}}]"#,
        )
        .unwrap();
        // A save triggered by another registration keeps the
        // unknown field on the pre-existing record.
        register(home.path(), "p2", "c2", "d").unwrap();
        let saved: Value =
            serde_json::from_str(&std::fs::read_to_string(store_path(home.path())).unwrap())
                .unwrap();
        assert_eq!(saved[0]["futureField"], json!({"x": 1}));

        // A save past the state cap refuses and preserves the
        // previous file byte for byte.
        let before = std::fs::read(store_path(home.path())).unwrap();
        let mut bloated = load(home.path()).unwrap();
        bloated[0].extra.insert(
            "blob".into(),
            Value::String("x".repeat(agents_core::MAX_STATE_FILE_BYTES as usize)),
        );
        assert!(save(home.path(), &bloated).is_err());
        assert_eq!(std::fs::read(store_path(home.path())).unwrap(), before);
    }

    #[test]
    fn register_validates_id_lengths() {
        let home = tempfile::tempdir().unwrap();
        let long = "x".repeat(257);
        for (caller, child, server) in [
            (long.as_str(), "c", "d"),
            ("p", long.as_str(), "d"),
            ("p", "c", long.as_str()),
            ("", "c", "d"),
            ("p", "", "d"),
            ("p", "c", ""),
        ] {
            assert!(register(home.path(), caller, child, server).is_err());
            assert!(register_pending(home.path(), caller, child, server).is_err());
        }
        assert!(!store_path(home.path()).exists());
        // 256 bytes is still accepted.
        register(home.path(), &"x".repeat(256), "c", "d").unwrap();
    }

    #[test]
    fn corrupt_store_errors_instead_of_resetting() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(store_path(home.path()), "{nope").unwrap();
        assert!(load(home.path()).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn subscription_op_does_not_stall_async_runtime_under_lock_contention() {
        // A contended cross-process flock (another MCP process
        // or the daemon observer holding the store lock) must
        // not stall the async runtime: the subscription op
        // waits off-worker while sibling tasks keep running.
        // One worker thread makes the stall observable: if the
        // op blocks the worker in the flock poll, the sibling
        // cannot run until the op returns.
        let home = tempfile::tempdir().unwrap();
        let home_path = home.path().to_path_buf();
        // Hold the store flock from a plain thread: a separate
        // open file description contends exactly like another
        // process, and only the flock is held (not the
        // in-process mutex), matching cross-process contention.
        let lock_path = agents_fs::file_lock::lock_path_for(&store_path(&home_path));
        let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _lock = agents_fs::file_lock::FileLock::acquire(&lock_path, Duration::from_secs(5))
                .unwrap();
            held_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(Duration::from_secs(30));
        });
        held_rx.recv().unwrap();

        let order = Arc::new(Mutex::new(Vec::new()));
        let op_order = order.clone();
        let op_home = home_path.clone();
        let op = tokio::spawn(async move {
            // The production call pattern: a subscription op
            // driven from an async handler through the async
            // entry point.
            let result = register_async(
                op_home,
                "parent".to_string(),
                "child".to_string(),
                "dest".to_string(),
            )
            .await;
            op_order.lock().unwrap().push("op");
            result
        });
        let sibling_order = order.clone();
        let sibling = tokio::spawn(async move {
            sibling_order.lock().unwrap().push("sibling");
        });

        // The sibling must finish while the op is still
        // waiting for the flock (held until signalled below);
        // the timeout is only a hang guard.
        tokio::time::timeout(Duration::from_secs(5), sibling)
            .await
            .expect("sibling task stalled behind the subscription op")
            .unwrap();
        assert!(!op.is_finished(), "op completed while flock held");
        release_tx.send(()).unwrap();
        let result = op.await.unwrap();
        holder.join().unwrap();
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(order.lock().unwrap().as_slice(), ["sibling", "op"]);
        assert_eq!(load(&home_path).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn async_ops_round_trip_through_the_store() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().to_path_buf();
        let (pending, created) =
            register_pending_async(path.clone(), "parent".into(), "child".into(), "dest".into())
                .await
                .unwrap();
        assert!(created);
        assert!(!pending.accepted);
        let loaded = load_async(path.clone()).await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id, pending.id);
        let accepted = mark_accepted_async(path.clone(), pending.id.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(accepted.accepted);
        assert!(load_async(path.clone()).await.unwrap()[0].accepted);
        remove_async(path.clone(), pending.id.clone())
            .await
            .unwrap();
        assert!(load_async(path).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn async_ops_surface_store_errors_without_resetting() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().to_path_buf();
        // Corrupt store: every async op errors, nothing resets.
        std::fs::write(store_path(&path), "{nope").unwrap();
        assert!(load_async(path.clone()).await.is_err());
        assert!(
            register_async(path.clone(), "p".into(), "c".into(), "d".into())
                .await
                .is_err()
        );
        assert_eq!(std::fs::read_to_string(store_path(&path)).unwrap(), "{nope");
        // Oversized store: the capped read refuses.
        std::fs::write(
            store_path(&path),
            vec![b'x'; agents_core::MAX_STATE_FILE_BYTES as usize + 1],
        )
        .unwrap();
        assert!(load_async(path).await.is_err());
    }
}
