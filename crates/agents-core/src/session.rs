//! Agent session lifecycle state machine.
//!
//! Ports the lifecycle in `docs/agent-lifecycle.md` and
//! `docs/architecture.md`:
//!
//! ```text
//! initializing → idle ⇄ running
//!         ↓       ↓        ↓
//!               error
//!                 ↓
//!               closed
//! ```
//!
//! Rules enforced here (same as `AgentManager`):
//! * transitions persist to disk and stream to subscribers (the
//!   orchestrator does the persisting/broadcasting; this module owns the
//!   transition table);
//! * `closed` is terminal for a live runtime but resumable: a closed agent
//!   can be re-opened (`ensureAgentLoaded`) and returns to `initializing`;
//! * `error` keeps the session attached; the next turn starts from `error`;
//! * archive normalizes `running`/`initializing` away before closing.

use crate::agent::AgentStatus;
use crate::error::{AgentsError, Result};

/// A managed agent: lifecycle state plus the durable record id.
///
/// The full record lives in [`crate::agent::AgentRecord`]; this struct owns
/// only the transition logic so it can be unit-tested without storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedAgent {
    pub id: String,
    pub status: AgentStatus,
    /// Current foreground turn id, if a turn is active.
    pub active_turn_id: Option<String>,
    /// Generation counter: incremented on every turn start, so a stale
    /// cancellation can never settle a newer turn (run-token rule from
    /// `docs/agent-lifecycle.md`).
    pub run_generation: u64,
}

impl ManagedAgent {
    pub fn new(id: String) -> Self {
        ManagedAgent {
            id,
            status: AgentStatus::Initializing,
            active_turn_id: None,
            run_generation: 0,
        }
    }

    /// Apply a transition, enforcing the lifecycle table.
    pub fn transition_to(&mut self, next: AgentStatus) -> Result<()> {
        if is_valid_transition(self.status, next) {
            self.status = next;
            if next != AgentStatus::Running {
                self.active_turn_id = None;
            }
            Ok(())
        } else {
            Err(AgentsError::InvalidTransition {
                from: self.status.to_string(),
                to: next.to_string(),
            })
        }
    }

    /// Begin a foreground turn. Allowed from `idle` or `error` (a failed
    /// turn keeps its session attached). Returns the new turn id.
    pub fn start_turn(&mut self) -> Result<String> {
        match self.status {
            AgentStatus::Idle | AgentStatus::Error => {
                self.run_generation += 1;
                // Uuid suffix: (agent id, generation) repeats after a
                // process restart resumes the same agent, and turn
                // ids must never be reused (see
                // `unique_turn_id` in agents-providers). Opaque id.
                let turn_id = format!(
                    "turn-{}-{}-{}",
                    self.id,
                    self.run_generation,
                    uuid::Uuid::new_v4().simple()
                );
                self.active_turn_id = Some(turn_id.clone());
                self.status = AgentStatus::Running;
                Ok(turn_id)
            }
            other => Err(AgentsError::InvalidTransition {
                from: other.to_string(),
                to: AgentStatus::Running.to_string(),
            }),
        }
    }

    /// Settle the foreground turn. `generation` must match the turn that
    /// started it; a stale settlement is ignored (returns `false`).
    /// `success == false` moves the agent to `error`.
    pub fn settle_turn(&mut self, generation: u64, success: bool) -> bool {
        if generation != self.run_generation || self.status != AgentStatus::Running {
            return false;
        }
        self.active_turn_id = None;
        self.status = if success {
            AgentStatus::Idle
        } else {
            AgentStatus::Error
        };
        true
    }

    /// Interrupt the running turn. Idempotent: interrupting an idle agent
    /// is a no-op success.
    pub fn interrupt(&mut self) -> bool {
        if self.status == AgentStatus::Running {
            self.active_turn_id = None;
            self.status = AgentStatus::Idle;
            true
        } else {
            false
        }
    }

    /// Archive normalization: `running`/`initializing` become `closed`
    /// before the runtime is closed (see `agent-archive.ts`).
    pub fn normalize_for_archive(&mut self) {
        if matches!(
            self.status,
            AgentStatus::Running | AgentStatus::Initializing
        ) {
            self.status = AgentStatus::Closed;
            self.active_turn_id = None;
        }
    }
}

/// The lifecycle transition table.
pub fn is_valid_transition(from: AgentStatus, to: AgentStatus) -> bool {
    use AgentStatus::*;
    if from == to {
        return true;
    }
    matches!(
        (from, to),
        (Initializing, Idle)
            | (Initializing, Running)
            | (Initializing, Error)
            | (Initializing, Closed)
            | (Idle, Running)
            | (Idle, Error)
            | (Idle, Closed)
            | (Running, Idle)
            | (Running, Error)
            | (Running, Closed)
            | (Error, Idle)
            | (Error, Running)
            | (Error, Closed)
            | (Closed, Initializing) // resume / ensureAgentLoaded
    )
}

/// Idle-runtime collection eligibility (see `docs/agent-lifecycle.md`):
/// an idle agent with no foreground turn, no pending wakeup and no
/// protected work may be collected after `idle_timeout` of inactivity.
/// The provider veto (`canStopRuntime() == false`) always wins.
#[derive(Debug, Clone, Copy)]
pub struct IdleCollectionPolicy {
    /// Idle time after which a runtime may be collected (default 1h).
    pub idle_timeout_secs: u64,
}

impl Default for IdleCollectionPolicy {
    fn default() -> Self {
        IdleCollectionPolicy {
            idle_timeout_secs: 3600,
        }
    }
}

impl IdleCollectionPolicy {
    pub fn is_collectible(
        &self,
        status: AgentStatus,
        idle_secs: u64,
        provider_veto: bool,
        has_protected_work: bool,
    ) -> bool {
        if provider_veto || has_protected_work {
            return false;
        }
        status == AgentStatus::Idle && idle_secs >= self.idle_timeout_secs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn happy_path_lifecycle() {
        let mut a = ManagedAgent::new("a1".into());
        assert_eq!(a.status, AgentStatus::Initializing);
        a.transition_to(AgentStatus::Idle).unwrap();
        let turn = a.start_turn().unwrap();
        assert_eq!(a.status, AgentStatus::Running);
        assert!(a.settle_turn(1, true));
        assert_eq!(a.status, AgentStatus::Idle);
        // Opaque id: prefix + generation only, uuid suffix makes it
        // unique across process restarts.
        assert!(turn.starts_with("turn-a1-1-"), "{turn}");
    }

    #[test]
    fn resumed_agent_mints_distinct_turn_id() {
        // Same agent id, generation counter reset by a process
        // restart: turn ids must still differ.
        let turn_of = || {
            let mut a = ManagedAgent::new("a1".into());
            a.transition_to(AgentStatus::Idle).unwrap();
            a.start_turn().unwrap()
        };
        assert_ne!(turn_of(), turn_of());
    }

    #[test]
    fn invalid_transitions_rejected() {
        let mut a = ManagedAgent::new("a1".into());
        // initializing -> closed is allowed, but closed -> running is not
        a.transition_to(AgentStatus::Closed).unwrap();
        assert!(a.transition_to(AgentStatus::Running).is_err());
        // closed -> initializing (resume) is allowed
        a.transition_to(AgentStatus::Initializing).unwrap();
    }

    #[test]
    fn stale_settlement_ignored() {
        let mut a = ManagedAgent::new("a1".into());
        a.transition_to(AgentStatus::Idle).unwrap();
        a.start_turn().unwrap();
        // generation 99 never started this turn
        assert!(!a.settle_turn(99, true));
        assert_eq!(a.status, AgentStatus::Running);
        assert!(a.settle_turn(1, false));
        assert_eq!(a.status, AgentStatus::Error);
        // error keeps the session: next turn can start
        a.start_turn().unwrap();
        assert_eq!(a.status, AgentStatus::Running);
    }

    #[test]
    fn interrupt_is_idempotent() {
        let mut a = ManagedAgent::new("a1".into());
        a.transition_to(AgentStatus::Idle).unwrap();
        assert!(!a.interrupt());
        a.start_turn().unwrap();
        assert!(a.interrupt());
        assert_eq!(a.status, AgentStatus::Idle);
    }

    #[test]
    fn archive_normalizes_running() {
        let mut a = ManagedAgent::new("a1".into());
        a.transition_to(AgentStatus::Running).unwrap();
        a.normalize_for_archive();
        assert_eq!(a.status, AgentStatus::Closed);
    }

    #[test]
    fn idle_collection_policy() {
        let p = IdleCollectionPolicy::default();
        assert!(p.is_collectible(AgentStatus::Idle, 3600, false, false));
        assert!(!p.is_collectible(AgentStatus::Idle, 3599, false, false));
        assert!(!p.is_collectible(AgentStatus::Idle, 99999, true, false));
        assert!(!p.is_collectible(AgentStatus::Idle, 99999, false, true));
        assert!(!p.is_collectible(AgentStatus::Running, 99999, false, false));
    }
}
