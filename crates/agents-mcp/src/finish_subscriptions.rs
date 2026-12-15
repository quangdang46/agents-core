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

use agents_core::tasks::MessageSenderKind;
use agents_core::AgentsCore;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishSubscription {
    pub id: String,
    pub caller_agent_id: String,
    pub child_agent_id: String,
    pub server_id: String,
}

impl FinishSubscription {
    fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "callerAgentId": self.caller_agent_id,
            "childAgentId": self.child_agent_id,
            "serverId": self.server_id,
        })
    }

    fn from_json(value: &Value) -> Option<Self> {
        Some(FinishSubscription {
            id: value.get("id")?.as_str()?.to_string(),
            caller_agent_id: value.get("callerAgentId")?.as_str()?.to_string(),
            child_agent_id: value.get("childAgentId")?.as_str()?.to_string(),
            server_id: value.get("serverId")?.as_str()?.to_string(),
        })
    }
}

pub fn store_path(home: &Path) -> PathBuf {
    home.join("finish-subscriptions.json")
}

/// Load the intent store. A missing file is an empty store; a
/// corrupt file is an error, never a silent reset that would drop
/// outstanding notifications.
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
    std::fs::create_dir_all(home).map_err(|e| format!("create {}: {e}", home.display()))?;
    let path = store_path(home);
    let body = Value::Array(subscriptions.iter().map(|s| s.to_json()).collect()).to_string();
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
    std::fs::create_dir_all(home).map_err(|e| format!("create {}: {e}", home.display()))?;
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

pub fn register(
    home: &Path,
    caller_agent_id: &str,
    child_agent_id: &str,
    server_id: &str,
) -> Result<FinishSubscription, String> {
    let _lock = store_lock(home)?;
    let mut subscriptions = load(home)?;
    if let Some(existing) = subscriptions.iter().find(|s| {
        s.caller_agent_id == caller_agent_id
            && s.child_agent_id == child_agent_id
            && s.server_id == server_id
    }) {
        return Ok(existing.clone());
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
    };
    subscriptions.push(subscription.clone());
    save(home, &subscriptions)?;
    Ok(subscription)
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

/// What one observation poll concluded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    /// Child still running/initializing; keep watching.
    Pending,
    /// Child settled with this wire status.
    Settled(String),
    /// Destination answered and the child is not there.
    Missing,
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

/// Dispatch the finish notice into the caller agent's queue.
/// Archived/missing callers suppress delivery (Ok). A dispatch
/// failure is an error so the intent is retained and retried.
async fn dispatch(
    core: &AgentsCore,
    subscription: &FinishSubscription,
    outcome: &str,
) -> Result<(), String> {
    match core.snapshot(&subscription.caller_agent_id) {
        None => return Ok(()),
        Some(snapshot) if snapshot.record.archived_at.is_some() => return Ok(()),
        Some(_) => {}
    }
    core.send_message(
        &subscription.caller_agent_id,
        &notice_text(subscription, outcome),
        MessageSenderKind::Agent,
        None,
        None,
    )
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// Observe one subscription until it dispatches and is consumed.
/// Polls the destination `agent.list`; three consecutive failed
/// attempts end the watch with a status-unknown notice, a removed
/// registration reports unavailability immediately.
pub async fn observe_until_settled(
    core: AgentsCore,
    host_links: Arc<agents_host_link::HostLinkManager>,
    subscription: FinishSubscription,
    poll_interval: Duration,
) {
    let caller: HashSet<String> = agents_host::session_authorization::daemon_permissions()
        .into_iter()
        .collect();
    let mut failures = 0u32;
    let mut captured: Option<String> = None;
    loop {
        // A captured outcome retries dispatch only; observation does
        // not re-run and cannot change the reported outcome.
        if let Some(outcome) = &captured {
            match dispatch(&core, &subscription, outcome).await {
                Ok(()) => {
                    let _ = remove(core.home(), &subscription.id);
                    return;
                }
                Err(_) => {
                    tokio::time::sleep(poll_interval).await;
                    continue;
                }
            }
        }
        tokio::time::sleep(poll_interval).await;
        let producer = format!("agent:{}", subscription.caller_agent_id);
        let result = host_links
            .call_by_server_id(
                &subscription.server_id,
                "agent.list",
                json!({}),
                &caller,
                &producer,
            )
            .await;
        match result {
            Ok(payload) => {
                failures = 0;
                match observe(&payload, &subscription.child_agent_id) {
                    Observation::Pending => {}
                    Observation::Settled(status) => {
                        captured = Some(format!("finished with status {status}"));
                    }
                    Observation::Missing => {
                        captured = Some("is no longer present on the destination host".to_string());
                    }
                }
            }
            Err(error) if error.contains("no connected host") => {
                captured = Some(
                    "could not be observed: the host registration was removed; \
                     its status is unknown"
                        .to_string(),
                );
            }
            Err(_) => {
                failures += 1;
                if failures >= 3 {
                    captured = Some(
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(observe(&payload, "a"), Observation::Pending);
        assert_eq!(
            observe(&payload, "b"),
            Observation::Settled("idle".to_string())
        );
        assert_eq!(observe(&payload, "gone"), Observation::Missing);
    }

    #[test]
    fn corrupt_store_errors_instead_of_resetting() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(store_path(home.path()), "{nope").unwrap();
        assert!(load(home.path()).is_err());
    }
}
