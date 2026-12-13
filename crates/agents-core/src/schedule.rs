//! Cron schedules: scheduled-agent runs.
//!
//! Ports `packages/server/src/server/schedule/` and the cron rules in
//! `docs/data-model.md` §3 (schedule record). Expression validation,
//! next-run computation, and rolling `everyMs` conversion delegate to
//! the contract-tested `agents-schedule` crate — this module
//! owns only the schedule record shape. Cadence is a discriminated
//! union: `cron` (canonical) or `every` (legacy rolling interval,
//! still readable and executable).

use crate::error::{AgentsError, Result};
use crate::ids::new_schedule_id;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Largest accepted rolling interval: 366 days. A longer
/// `everyMs` is never a meaningful recurring schedule (cron
/// expresses yearly cadences), and unbounded values overflowed
/// the `as i64` cast / date addition in `next_after`.
pub const MAX_EVERY_MS: u64 = 366 * 24 * 60 * 60 * 1000;

/// Schedule cadence.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ScheduleCadence {
    /// Five-field cron (`minute hour day-of-month month day-of-week`).
    /// Absent `timezone` means UTC.
    Cron {
        expression: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timezone: Option<String>,
    },
    /// Legacy rolling interval in milliseconds.
    Every {
        #[serde(rename = "everyMs")]
        every_ms: u64,
    },
}

/// What a schedule run targets.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ScheduleTarget {
    /// Send to an existing agent.
    Agent { agent_id: String },
    /// Create a new agent for the run.
    NewAgent {
        provider: String,
        cwd: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode_id: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleStatus {
    Active,
    Paused,
    Completed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleRunStatus {
    Running,
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleRun {
    pub id: String,
    pub scheduled_for: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
    pub status: ScheduleRunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// One schedule (`$HOME/schedules/{id}.json`, id is 8 hex chars).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Schedule {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub prompt: String,
    pub cadence: ScheduleCadence,
    pub target: ScheduleTarget,
    pub status: ScheduleStatus,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_runs: Option<u32>,
    #[serde(default)]
    pub runs: Vec<ScheduleRun>,
}

/// Partial schedule update; absent fields keep current values.
#[derive(Debug, Clone, Default)]
pub struct ScheduleUpdate {
    pub name: Option<Option<String>>,
    pub prompt: Option<String>,
    pub cadence: Option<ScheduleCadence>,
    pub max_runs: Option<Option<u32>>,
}

impl Schedule {
    pub fn new(prompt: String, cadence: ScheduleCadence, target: ScheduleTarget) -> Result<Self> {
        cadence.validate()?;
        let now = Utc::now();
        Ok(Schedule {
            id: new_schedule_id(),
            name: None,
            prompt,
            cadence,
            target,
            status: ScheduleStatus::Active,
            created_at: now,
            updated_at: now,
            next_run_at: None,
            last_run_at: None,
            paused_at: None,
            expires_at: None,
            max_runs: None,
            runs: Vec::new(),
        })
    }

    /// Compute the next run after `from` (None when expired / completed).
    pub fn next_run_after(&self, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if self.status != ScheduleStatus::Active {
            return None;
        }
        if let Some(max) = self.max_runs {
            if self.runs.len() as u32 >= max {
                return None;
            }
        }
        let next = self.cadence.next_after(from)?;
        if let Some(expires) = self.expires_at {
            if next > expires {
                return None;
            }
        }
        Some(next)
    }
}

impl ScheduleCadence {
    pub fn validate(&self) -> Result<()> {
        match self {
            ScheduleCadence::Cron { expression, .. } => {
                // Kernel validation is the contract: month/day names
                // and day-of-week 7 are invalid, matching the TS
                // cron-expression parser.
                match agents_schedule::cron_expression::validate_cron_expression(expression) {
                    Some(message) => Err(AgentsError::InvalidConfig(message)),
                    None => Ok(()),
                }
            }
            ScheduleCadence::Every { every_ms } => {
                if *every_ms == 0 || *every_ms > MAX_EVERY_MS {
                    return Err(AgentsError::InvalidConfig(format!(
                        "everyMs must be between 1 and {MAX_EVERY_MS}"
                    )));
                }
                Ok(())
            }
        }
    }

    /// Next fire time strictly after `from`.
    pub fn next_after(&self, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            ScheduleCadence::Every { every_ms } => {
                // Checked even though validate() bounds everyMs:
                // schedules loaded from disk never passed validate,
                // and `as i64` wrapped huge values negative while
                // `from + duration` panicked on overflow.
                let ms = i64::try_from(*every_ms).ok()?;
                let delta = chrono::Duration::try_milliseconds(ms)?;
                from.checked_add_signed(delta)
            }
            ScheduleCadence::Cron { expression, .. } => {
                let iso = agents_schedule::schedule_cron::compute_next_run_at_utc(
                    expression,
                    from.timestamp_millis(),
                )
                .ok()?;
                DateTime::parse_from_rfc3339(&iso)
                    .ok()
                    .map(|parsed| parsed.with_timezone(&Utc))
            }
        }
    }

    /// Convert a legacy rolling interval into the equivalent cron
    /// cadence, when cron calendar boundaries would not change it
    /// (kernel `cadence` contract). Intervals cron cannot express
    /// exactly stay rolling `Every` cadences.
    pub fn from_every_ms(every_ms: u64) -> ScheduleCadence {
        match agents_schedule::cadence::every_ms_to_five_field_cron(every_ms as f64) {
            Some(expression) => ScheduleCadence::Cron {
                expression,
                timezone: None,
            },
            None => ScheduleCadence::Every { every_ms },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn cron_validation() {
        let cron = |expression: &str| ScheduleCadence::Cron {
            expression: expression.into(),
            timezone: None,
        };
        assert!(cron("0 9 * * 1-5").validate().is_ok());
        assert!(cron("*/15 * * * *").validate().is_ok());
        // Kernel contract: names and day-of-week 7 are invalid
        // (the previous core copy accepted both, diverging from TS).
        assert!(cron("0 0 1 jan *").validate().is_err());
        assert!(cron("0 9 * * 7").validate().is_err());
        assert!(cron("0 9 * *").validate().is_err()); // 4 fields
        assert!(cron("61 * * * *").validate().is_err());
        assert!(cron("*/0 * * * *").validate().is_err());
        assert!(cron("0 25 * * *").validate().is_err());
    }

    #[test]
    fn cron_next_run() {
        let cadence = ScheduleCadence::Cron {
            expression: "0 10 * * *".into(),
            timezone: None,
        };
        let from = Utc.with_ymd_and_hms(2026, 12, 11, 9, 0, 0).unwrap();
        assert_eq!(
            cadence.next_after(from).unwrap(),
            Utc.with_ymd_and_hms(2026, 12, 11, 10, 0, 0).unwrap()
        );
        // strictly after: same minute does not count
        let from2 = Utc.with_ymd_and_hms(2026, 12, 11, 10, 0, 0).unwrap();
        assert_eq!(
            cadence.next_after(from2).unwrap(),
            Utc.with_ymd_and_hms(2026, 12, 12, 10, 0, 0).unwrap()
        );
    }

    #[test]
    fn cron_every_ms_conversion() {
        assert!(matches!(
            ScheduleCadence::from_every_ms(3_600_000),
            ScheduleCadence::Cron { .. }
        ));
        assert!(matches!(
            ScheduleCadence::from_every_ms(90_000),
            ScheduleCadence::Every { .. }
        ));
        // Kernel contract: intervals cron boundaries would change
        // stay rolling (the previous core copy emitted invalid or
        // calendar-shifting expressions for these).
        assert!(matches!(
            ScheduleCadence::from_every_ms(5_400_000), // 90 minutes
            ScheduleCadence::Every { .. }
        ));
        assert!(matches!(
            ScheduleCadence::from_every_ms(604_800_000), // 7 days
            ScheduleCadence::Every { .. }
        ));
    }

    #[test]
    fn schedule_next_run_respects_status_and_max_runs() {
        let mut s = Schedule::new(
            "Do the thing".into(),
            ScheduleCadence::Cron {
                expression: "0 9 * * *".into(),
                timezone: None,
            },
            ScheduleTarget::NewAgent {
                provider: "codex".into(),
                cwd: "/tmp/work".into(),
                model: None,
                mode_id: None,
            },
        )
        .unwrap();
        assert_eq!(s.id.len(), 8);
        let from = Utc.with_ymd_and_hms(2026, 12, 11, 8, 0, 0).unwrap();
        assert!(s.next_run_after(from).is_some());
        s.status = ScheduleStatus::Paused;
        assert!(s.next_run_after(from).is_none());
    }

    #[test]
    fn every_ms_bound_and_checked_next_after() {
        let every = |every_ms: u64| ScheduleCadence::Every { every_ms };
        assert!(every(1).validate().is_ok());
        assert!(every(MAX_EVERY_MS).validate().is_ok());
        assert!(every(0).validate().is_err());
        assert!(every(MAX_EVERY_MS + 1).validate().is_err());
        assert!(every(u64::MAX).validate().is_err());
        let from = Utc.with_ymd_and_hms(2026, 12, 11, 9, 0, 0).unwrap();
        assert_eq!(
            every(60_000).next_after(from).unwrap(),
            Utc.with_ymd_and_hms(2026, 12, 11, 9, 1, 0).unwrap()
        );
        // Disk-loaded values that never passed validate must not
        // wrap negative or panic on overflow.
        assert!(every(u64::MAX).next_after(from).is_none());
        assert!(every(i64::MAX as u64).next_after(from).is_none());
    }
}
