//! Commit gate + authority-epoch snapshot for detached/queued
//! multi-step mutations, shared by the core and transports.
//!
//! A mutation whose commit can queue behind a cross-process
//! flock (schedule/hosts/config/workspace/agent-record 10s,
//! skills 60s) or another lock (agent operation lock, provider
//! catalog/apply) cannot rely on the caller's permission check
//! alone: the issuing session may be
//! evicted/attenuated, or its handler aborted, while the
//! commit waits on a blocking thread abort cannot recall.
//! Two signals, checked at the commit point inside the flock
//! immediately before anything persists, close that window:
//!
//! - [`CommitGate`]: the handler's drop cancels only while
//!   `Pending` (nothing committed); once claimed, aborting
//!   the handler no longer stops the detached unit, so its
//!   post-commit steps (map insert/remove, eviction, reload)
//!   always follow the commit. Aborting while queued
//!   therefore commits nothing, and aborting after the claim
//!   cannot strand a half-finished mutation.
//! - [`AuthorityEpochSnapshot`]: a shared counter the
//!   transport bumps on admission, attenuation, and eviction,
//!   captured when the mutation passes its permission gate.
//!   A moved value at commit refuses the write (covers owner
//!   sessions, which have no principal row to revalidate).
//!
//! Multi-commit mutations (workspace create/archive/restore)
//! claim at their first commit point and re-claim at each
//! later commit point: the gate claim is idempotent once
//! claimed, so a handler abort after the first claim still
//! lets the detached unit finish (or roll back), while the
//! epoch recheck at each later point refuses — and the
//! caller rolls back the earlier steps — when the session
//! was evicted/attenuated between commit points instead of
//! completing the remaining commits under revoked authority.
//!
//! [`CommitGuard`] bundles the pair. `None` at a call site is
//! the unguarded local/CLI/MCP path (filesystem trust, no
//! issuing session).

use crate::error::{AgentsError, Result};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitPhase {
    Pending,
    Committing,
    Cancelled,
}

/// See the module docs. Claimed at the commit point, inside
/// whatever lock/flock serializes the durable write.
pub struct CommitGate {
    phase: Mutex<CommitPhase>,
    /// Optional claim-attempt observer. The daemon's tests
    /// attach one (via `run_detached_commit`) so abort-timing
    /// tests can condition-wait on a claim actually being
    /// attempted instead of sleeping a fixed window that can
    /// pass vacuously; production gates carry `None`.
    on_claim: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl CommitGate {
    pub fn new() -> Arc<Self> {
        Self::with_claim_hook(None)
    }

    /// [`Self::new`] with a claim-attempt observer (see the
    /// `on_claim` field).
    pub fn with_claim_hook(on_claim: Option<Arc<dyn Fn() + Send + Sync>>) -> Arc<Self> {
        Arc::new(CommitGate {
            phase: Mutex::new(CommitPhase::Pending),
            on_claim,
        })
    }

    fn note_claim_attempt(&self) {
        if let Some(hook) = &self.on_claim {
            hook();
        }
    }

    /// Claim the commit point. `false` when the handler was
    /// aborted before the commit point: nothing may commit.
    pub fn claim(&self) -> bool {
        let claimed = {
            let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
            if *phase == CommitPhase::Pending {
                *phase = CommitPhase::Committing;
                true
            } else {
                false
            }
        };
        self.note_claim_attempt();
        claimed
    }

    /// Claim for a [`CommitGuard`]: the first claim moves
    /// `Pending` to `Committing`; later claims of an already
    /// claimed gate also pass (the epoch recheck in
    /// [`CommitGuard::claim`] is what refuses a multi-commit
    /// unit whose session was evicted between commit
    /// points). `false` only when cancelled before any claim.
    fn claim_or_check(&self) -> bool {
        let claimed = {
            let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
            match *phase {
                CommitPhase::Pending => {
                    *phase = CommitPhase::Committing;
                    true
                }
                CommitPhase::Committing => true,
                CommitPhase::Cancelled => false,
            }
        };
        self.note_claim_attempt();
        claimed
    }

    fn is_cancelled(&self) -> bool {
        *self.phase.lock().unwrap_or_else(|e| e.into_inner()) == CommitPhase::Cancelled
    }

    /// Cancel a still-pending commit (handler drop/abort).
    /// A no-op once the commit point was claimed.
    pub fn cancel_if_pending(&self) {
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if *phase == CommitPhase::Pending {
            *phase = CommitPhase::Cancelled;
        }
    }
}

/// Captured value of a session's authority epoch. The
/// transport owns the counter and bumps it wherever authority
/// changes (admission, attenuation, eviction); a snapshot is
/// current only while the counter still holds the captured
/// value.
#[derive(Debug, Clone)]
pub struct AuthorityEpochSnapshot {
    epoch: Arc<AtomicU64>,
    captured: u64,
}

impl AuthorityEpochSnapshot {
    /// Capture the counter's current value. Callers must
    /// capture under the same lock that verified the issuing
    /// session's grants, so a concurrent attenuation cannot
    /// slip between the grant check and the capture and leave
    /// the snapshot holding the new epoch under old grants.
    pub fn capture(epoch: Arc<AtomicU64>) -> Self {
        let captured = epoch.load(Ordering::SeqCst);
        Self { epoch, captured }
    }

    pub fn is_current(&self) -> bool {
        self.epoch.load(Ordering::SeqCst) == self.captured
    }
}

/// The gate + epoch pair a gated mutation claims at its
/// commit point. Either half may be absent (a detached unit
/// with no issuing session, or an authority recheck with no
/// handler to abort); both absent is the unguarded path.
#[derive(Clone, Default)]
pub struct CommitGuard {
    gate: Option<Arc<CommitGate>>,
    authority: Option<AuthorityEpochSnapshot>,
}

impl CommitGuard {
    pub fn new(gate: Arc<CommitGate>, authority: AuthorityEpochSnapshot) -> Self {
        Self {
            gate: Some(gate),
            authority: Some(authority),
        }
    }

    /// The epoch half, for a sub-step that rechecks it at
    /// its own point of no return inside this unit (the
    /// plugin worktree write inside `workspace.create`):
    /// the gate was already claimed by the unit, so the
    /// sub-step needs the epoch predicate alone.
    pub fn authority_snapshot(&self) -> Option<AuthorityEpochSnapshot> {
        self.authority.clone()
    }

    /// Claim a commit point: claim the gate first, then
    /// recheck the epoch. Claiming first means an eviction
    /// landing after the claim but before the epoch recheck
    /// is still caught by the recheck, and an eviction after
    /// the recheck linearizes after this commit (the detached
    /// unit runs its post-commit steps to completion, or
    /// rolls back at the next commit point's recheck). A
    /// multi-commit unit claims at every commit point: the
    /// first claim takes the gate (a later handler abort no
    /// longer cancels the detached unit), later claims pass
    /// the gate and recheck the epoch, so eviction between
    /// commit points refuses the remaining commits instead
    /// of completing them under revoked authority. A refusal
    /// is `permission_denied`: the issuing authority ended,
    /// or its handler aborted before the first claim.
    pub fn claim(&self) -> Result<()> {
        if let Some(gate) = &self.gate {
            if !gate.claim_or_check() {
                return Err(authority_changed());
            }
        }
        if let Some(authority) = &self.authority {
            if !authority.is_current() {
                return Err(authority_changed());
            }
        }
        Ok(())
    }

    /// Recheck without claiming, for an effect that must
    /// precede a claim point (archive/delete interrupt a
    /// running turn before they can take the operation lock
    /// the claim waits behind; a multi-commit unit checks
    /// before its first commit and before each worktree /
    /// workspace commit point): refuses when the handler
    /// already aborted before any claim or the epoch already
    /// moved, so that effect does not run under authority
    /// that ended before it started. An already-claimed gate
    /// passes (the abort that matters is the one before the
    /// first claim); the epoch recheck still applies. The
    /// later [`Self::claim`] remains the commit point; an
    /// eviction landing between the check and the effect
    /// linearizes after the effect.
    pub fn check(&self) -> Result<()> {
        if let Some(gate) = &self.gate {
            if gate.is_cancelled() {
                return Err(authority_changed());
            }
        }
        if let Some(authority) = &self.authority {
            if !authority.is_current() {
                return Err(authority_changed());
            }
        }
        Ok(())
    }
}

/// Claim an optional guard (`None` is unguarded local trust).
pub(crate) fn claim_guard(guard: Option<&CommitGuard>) -> Result<()> {
    match guard {
        Some(guard) => guard.claim(),
        None => Ok(()),
    }
}

/// [`CommitGuard::check`] for an optional guard.
pub(crate) fn check_guard(guard: Option<&CommitGuard>) -> Result<()> {
    match guard {
        Some(guard) => guard.check(),
        None => Ok(()),
    }
}

fn authority_changed() -> AgentsError {
    AgentsError::PermissionDenied(
        "session authority changed before the mutation committed".to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gate_claims_once_and_cancel_only_while_pending() {
        let gate = CommitGate::new();
        assert!(gate.claim());
        gate.cancel_if_pending();
        // Already claimed: a second claim refuses, and the
        // cancel above did not un-claim the commit.
        assert!(!gate.claim());

        let gate = CommitGate::new();
        gate.cancel_if_pending();
        assert!(!gate.claim());
    }

    #[test]
    fn guard_refuses_after_epoch_bump_or_cancel() {
        let epoch = Arc::new(AtomicU64::new(7));
        let guard = CommitGuard::new(
            CommitGate::new(),
            AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        epoch.fetch_add(1, Ordering::SeqCst);
        let err = guard.claim().unwrap_err();
        assert_eq!(err.wire_code(), "permission_denied");

        let gate = CommitGate::new();
        let guard = CommitGuard::new(gate.clone(), AuthorityEpochSnapshot::capture(epoch.clone()));
        gate.cancel_if_pending();
        assert!(guard.claim().is_err());

        // Unguarded local path always claims.
        assert!(claim_guard(None).is_ok());
        assert!(CommitGuard::default().claim().is_ok());
    }

    #[test]
    fn guard_reclaims_at_later_commit_points_and_rechecks_epoch() {
        // Multi-commit unit: the first claim takes the gate,
        // a handler abort after it cannot cancel, and later
        // claims pass while the epoch is current...
        let epoch = Arc::new(AtomicU64::new(3));
        let gate = CommitGate::new();
        let guard = CommitGuard::new(gate.clone(), AuthorityEpochSnapshot::capture(epoch.clone()));
        assert!(guard.check().is_ok());
        assert!(guard.claim().is_ok());
        gate.cancel_if_pending();
        assert!(guard.check().is_ok(), "post-claim abort must not cancel");
        assert!(guard.claim().is_ok(), "second commit point re-claims");
        // ...but an eviction between commit points refuses
        // the next claim/check so the caller rolls back
        // instead of committing the rest under revoked
        // authority.
        epoch.fetch_add(1, Ordering::SeqCst);
        assert!(guard.check().is_err());
        assert_eq!(guard.claim().unwrap_err().wire_code(), "permission_denied");
    }
}
