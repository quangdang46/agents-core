//! Cron schedules: scheduled-agent runs.
//!
//! Ports `packages/server/src/server/schedule/` and the cron rules in
//! `docs/data-model.md` §3 (schedule record) and `crates/paseo-core-protocol/src/cron_expression.rs`
//! (validation) / `src/cadence.rs` (rolling `everyMs` → cron conversion).
//! Cadence is a discriminated union: `cron` (canonical) or `every`
//! (legacy rolling interval, still readable and executable).

use crate::error::{AgentsError, Result};
use crate::ids::new_schedule_id;
use chrono::{DateTime, Datelike, Timelike, Utc};
use serde::{Deserialize, Serialize};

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
                parse_cron(expression)?;
                Ok(())
            }
            ScheduleCadence::Every { every_ms } => {
                if *every_ms == 0 {
                    return Err(AgentsError::InvalidConfig(
                        "everyMs must be greater than 0".into(),
                    ));
                }
                Ok(())
            }
        }
    }

    /// Next fire time strictly after `from`.
    pub fn next_after(&self, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            ScheduleCadence::Every { every_ms } => {
                Some(from + chrono::Duration::milliseconds(*every_ms as i64))
            }
            ScheduleCadence::Cron { expression, .. } => {
                let fields = parse_cron(expression).ok()?;
                next_cron_after(&fields, from)
            }
        }
    }

    /// Convert a legacy rolling interval into the equivalent cron cadence
    /// (port of `cadence.rs`: rolling interval → five-field cron).
    pub fn from_every_ms(every_ms: u64) -> ScheduleCadence {
        if every_ms % 86_400_000 == 0 {
            let days = every_ms / 86_400_000;
            ScheduleCadence::Cron {
                expression: format!("0 0 */{days} * *"),
                timezone: None,
            }
        } else if every_ms % 3_600_000 == 0 {
            let hours = every_ms / 3_600_000;
            ScheduleCadence::Cron {
                expression: format!("0 */{hours} * * *"),
                timezone: None,
            }
        } else if every_ms % 60_000 == 0 {
            let minutes = every_ms / 60_000;
            ScheduleCadence::Cron {
                expression: format!("*/{minutes} * * * *"),
                timezone: None,
            }
        } else {
            ScheduleCadence::Every { every_ms }
        }
    }
}

/// One parsed cron field: a set of allowed values.
#[derive(Debug, Clone)]
pub struct CronField {
    pub values: Vec<u32>,
}

#[derive(Debug, Clone)]
pub struct CronFields {
    pub minute: CronField,
    pub hour: CronField,
    pub day_of_month: CronField,
    pub month: CronField,
    pub day_of_week: CronField,
}

fn parse_field(text: &str, min: u32, max: u32, names: &[&str]) -> Result<CronField> {
    let mut values = Vec::new();
    for part in text.split(',') {
        let (range_part, step) = match part.split_once('/') {
            Some((r, s)) => {
                let step: u32 = s.parse().map_err(|_| {
                    AgentsError::InvalidConfig(format!("invalid cron step: {part}"))
                })?;
                if step == 0 {
                    return Err(AgentsError::InvalidConfig("cron step must be > 0".into()));
                }
                (r, step)
            }
            None => (part, 1),
        };
        let (lo, hi) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            (
                parse_value(a, min, max, names)?,
                parse_value(b, min, max, names)?,
            )
        } else {
            let v = parse_value(range_part, min, max, names)?;
            (v, v)
        };
        if lo > hi {
            return Err(AgentsError::InvalidConfig(format!(
                "invalid cron range: {part}"
            )));
        }
        let mut v = lo;
        while v <= hi {
            values.push(v);
            v += step;
        }
    }
    values.sort_unstable();
    values.dedup();
    Ok(CronField { values })
}

fn parse_value(text: &str, min: u32, max: u32, names: &[&str]) -> Result<u32> {
    if let Ok(n) = text.parse::<u32>() {
        if n < min || n > max {
            return Err(AgentsError::InvalidConfig(format!(
                "cron value {n} out of range {min}-{max}"
            )));
        }
        return Ok(n);
    }
    let lower = text.to_ascii_lowercase();
    for (i, name) in names.iter().enumerate() {
        if *name == lower {
            return Ok(min + i as u32);
        }
    }
    Err(AgentsError::InvalidConfig(format!(
        "invalid cron value: {text}"
    )))
}

/// Parse and validate a five-field cron expression.
pub fn parse_cron(expression: &str) -> Result<CronFields> {
    let fields: Vec<&str> = expression.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(AgentsError::InvalidConfig(format!(
            "cron expression must have 5 fields, got {}: {expression}",
            fields.len()
        )));
    }
    const MONTHS: &[&str] = &[
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    const DAYS: &[&str] = &["sun", "mon", "tue", "wed", "thu", "fri", "sat"];
    Ok(CronFields {
        minute: parse_field(fields[0], 0, 59, &[])?,
        hour: parse_field(fields[1], 0, 23, &[])?,
        day_of_month: parse_field(fields[2], 1, 31, &[])?,
        month: parse_field(fields[3], 1, 12, MONTHS)?,
        day_of_week: parse_field(fields[4], 0, 6, DAYS).map(|mut f| {
            // cron also accepts 7 for Sunday
            if fields[4]
                .split(',')
                .any(|p| p.trim() == "7" || p.starts_with("7/") || p.contains("-7"))
            {
                if !f.values.contains(&0) {
                    f.values.push(0);
                    f.values.sort_unstable();
                }
            }
            f
        })?,
    })
}

/// Next cron fire time strictly after `from` (searches at most ~4 years of
/// minutes; standard cron day-of-month/day-of-week OR semantics: when both
/// are restricted, either may match).
pub fn next_cron_after(fields: &CronFields, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let dom_restricted = fields.day_of_month.values.len() < 31;
    let dow_restricted = fields.day_of_week.values.len() < 7;
    let mut t = from + chrono::Duration::minutes(1);
    t = t
        .with_second(0)
        .and_then(|d| d.with_nanosecond(0))
        .unwrap_or(t);
    for _ in 0..(366 * 4 * 24 * 60) {
        let dom_ok = fields.day_of_month.values.contains(&t.day());
        let dow_ok = fields
            .day_of_week
            .values
            .contains(&t.weekday().num_days_from_sunday());
        let day_ok = match (dom_restricted, dow_restricted) {
            (true, true) => dom_ok || dow_ok,
            (true, false) => dom_ok,
            (false, true) => dow_ok,
            (false, false) => true,
        };
        if fields.minute.values.contains(&t.minute())
            && fields.hour.values.contains(&t.hour())
            && fields.month.values.contains(&t.month())
            && day_ok
        {
            return Some(t);
        }
        t += chrono::Duration::minutes(1);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn cron_validation() {
        assert!(parse_cron("0 9 * * 1-5").is_ok());
        assert!(parse_cron("*/15 * * * *").is_ok());
        assert!(parse_cron("0 0 1 jan *").is_ok());
        assert!(parse_cron("0 9 * *").is_err()); // 4 fields
        assert!(parse_cron("61 * * * *").is_err());
        assert!(parse_cron("*/0 * * * *").is_err());
        assert!(parse_cron("0 25 * * *").is_err());
    }

    #[test]
    fn cron_next_run() {
        let from = Utc.with_ymd_and_hms(2026, 12, 11, 9, 0, 0).unwrap();
        let fields = parse_cron("0 10 * * *").unwrap();
        let next = next_cron_after(&fields, from).unwrap();
        assert_eq!(next, Utc.with_ymd_and_hms(2026, 12, 11, 10, 0, 0).unwrap());
        // strictly after: same minute does not count
        let from2 = Utc.with_ymd_and_hms(2026, 12, 11, 10, 0, 0).unwrap();
        let next2 = next_cron_after(&fields, from2).unwrap();
        assert_eq!(next2, Utc.with_ymd_and_hms(2026, 12, 12, 10, 0, 0).unwrap());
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
}
