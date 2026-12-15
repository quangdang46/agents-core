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
use crate::provider::McpServerConfig;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Largest accepted rolling interval: 366 days. A longer
/// `everyMs` is never a meaningful recurring schedule (cron
/// expresses yearly cadences), and unbounded values overflowed
/// the `as i64` cast / date addition in `next_after`.
pub const MAX_EVERY_MS: u64 = 366 * 24 * 60 * 60 * 1000;

/// Largest accepted schedule prompt. The schedule record is a
/// state file read back capped at
/// [`crate::MAX_STATE_FILE_BYTES`]; a prompt near/over that
/// was accepted, then the whole schedule was skipped as
/// oversized on restart. Leave headroom for the rest of the
/// record (target, run history) and refuse at admission.
pub const MAX_SCHEDULE_PROMPT_BYTES: usize = (crate::MAX_STATE_FILE_BYTES as usize) - 64 * 1024;

/// Admission check shared by create/update.
pub fn validate_schedule_prompt(prompt: &str) -> Result<()> {
    if prompt.trim().is_empty() {
        return Err(AgentsError::InvalidConfig(
            "schedule prompt must not be empty".into(),
        ));
    }
    if prompt.len() > MAX_SCHEDULE_PROMPT_BYTES {
        return Err(AgentsError::InvalidConfig(format!(
            "schedule prompt is {} bytes, over the {MAX_SCHEDULE_PROMPT_BYTES} byte limit",
            prompt.len()
        )));
    }
    Ok(())
}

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
///
/// The canonical serialized form is the documented nested shape
/// (docs/data-model.md §3): `{type:"agent", agentId}` or
/// `{type:"new-agent", config:{provider, cwd, modeId?, model?,
/// thinkingOptionId?, title?, providerOptions?, featureValues?,
/// systemPrompt?, mcpServers?}}`. Deserialization additionally
/// accepts the legacy flattened snake_case form persisted by
/// earlier builds (`{type:"new-agent", provider, cwd, mode_id?,
/// thinking_option_id?, provider_options?, feature_values?,
/// system_prompt?, mcp_servers?}` and `{type:"agent", agent_id}`),
/// plus flat camelCase siblings; when both are present the nested
/// `config` value wins per field. Rewriting a legacy file (any
/// schedule mutation or run record) migrates it to the doc shape.
// Schedules are few and cloned per tick/list, never a hot
// per-event value; boxing the config would churn every
// construction site for no measured gain.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum ScheduleTarget {
    /// Send to an existing agent.
    Agent { agent_id: String },
    /// Create a new agent for the run.
    NewAgent {
        provider: String,
        cwd: String,
        model: Option<String>,
        mode_id: Option<String>,
        thinking_option_id: Option<String>,
        title: Option<String>,
        /// Opaque per-agent `providerOptions` passed to agent
        /// creation on each run (docs/custom-providers.md).
        provider_options: Option<HashMap<String, serde_json::Value>>,
        /// Legacy feature preferences; folded under
        /// `provider_options` at tick time (explicit options win),
        /// matching `foldFeatureValues` (docs/data-model.md).
        feature_values: Option<HashMap<String, serde_json::Value>>,
        system_prompt: Option<String>,
        mcp_servers: Option<HashMap<String, McpServerConfig>>,
    },
}

impl ScheduleTarget {
    /// Structural validation for newly created schedules. Disk
    /// records are not re-validated on load (a target agent may
    /// have been deleted since; its run then fails explicitly),
    /// but a new schedule must name a non-empty prompt target:
    /// provider/cwd for `new-agent`, agent id for `agent`.
    /// Existence of the target agent is checked by the core,
    /// which owns the registry.
    pub fn validate(&self) -> Result<()> {
        match self {
            ScheduleTarget::Agent { agent_id } => {
                if agent_id.trim().is_empty() {
                    return Err(AgentsError::InvalidConfig(
                        "schedule target 'agent' requires a non-empty 'agentId'".into(),
                    ));
                }
            }
            ScheduleTarget::NewAgent { provider, cwd, .. } => {
                if provider.trim().is_empty() {
                    return Err(AgentsError::InvalidConfig(
                        "schedule target 'new-agent' requires a non-empty 'provider'".into(),
                    ));
                }
                if cwd.trim().is_empty() {
                    return Err(AgentsError::InvalidConfig(
                        "schedule target 'new-agent' requires a non-empty 'cwd'".into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

impl Serialize for ScheduleTarget {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap as _;
        match self {
            ScheduleTarget::Agent { agent_id } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "agent")?;
                map.serialize_entry("agentId", agent_id)?;
                map.end()
            }
            ScheduleTarget::NewAgent {
                provider,
                cwd,
                model,
                mode_id,
                thinking_option_id,
                title,
                provider_options,
                feature_values,
                system_prompt,
                mcp_servers,
            } => {
                // Inner config object, camelCase, absent options
                // omitted (the documented shape).
                #[derive(Serialize)]
                #[serde(rename_all = "camelCase")]
                struct Config<'a> {
                    provider: &'a str,
                    cwd: &'a str,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    mode_id: &'a Option<String>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    model: &'a Option<String>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    thinking_option_id: &'a Option<String>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    title: &'a Option<String>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    provider_options: &'a Option<HashMap<String, serde_json::Value>>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    feature_values: &'a Option<HashMap<String, serde_json::Value>>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    system_prompt: &'a Option<String>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    mcp_servers: &'a Option<HashMap<String, McpServerConfig>>,
                }
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "new-agent")?;
                map.serialize_entry(
                    "config",
                    &Config {
                        provider,
                        cwd,
                        mode_id,
                        model,
                        thinking_option_id,
                        title,
                        provider_options,
                        feature_values,
                        system_prompt,
                        mcp_servers,
                    },
                )?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for ScheduleTarget {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error as _;
        let value = serde_json::Value::deserialize(deserializer)?;
        let obj = value
            .as_object()
            .ok_or_else(|| D::Error::custom("schedule target must be an object"))?;
        let kind = obj
            .get("type")
            .and_then(|v| v.as_str())
            .ok_or_else(|| D::Error::custom("schedule target requires 'type'"))?;
        // A present field with the wrong type is a parse error,
        // never a silent drop; explicit null means absent.
        let str_in = |map: &serde_json::Map<String, serde_json::Value>,
                      names: &[&str]|
         -> std::result::Result<Option<String>, D::Error> {
            for name in names {
                match map.get(*name) {
                    None | Some(serde_json::Value::Null) => continue,
                    Some(serde_json::Value::String(text)) => {
                        return Ok(Some(text.clone()));
                    }
                    Some(_) => {
                        return Err(D::Error::custom(format!(
                            "schedule target '{name}' must be a string"
                        )));
                    }
                }
            }
            Ok(None)
        };
        match kind {
            "agent" => {
                let agent_id = str_in(obj, &["agentId", "agent_id"])?.ok_or_else(|| {
                    D::Error::custom("schedule target 'agent' requires 'agentId'")
                })?;
                Ok(ScheduleTarget::Agent { agent_id })
            }
            "new-agent" => {
                let config = match obj.get("config") {
                    None | Some(serde_json::Value::Null) => None,
                    Some(serde_json::Value::Object(config)) => Some(config),
                    Some(_) => {
                        return Err(D::Error::custom(
                            "schedule target 'config' must be an object",
                        ));
                    }
                };
                // Nested `config` wins per-field over flattened
                // siblings when both are present.
                let field = |names: &[&str]| -> std::result::Result<Option<String>, D::Error> {
                    match config {
                        Some(config) => match str_in(config, names)? {
                            Some(text) => Ok(Some(text)),
                            None => str_in(obj, names),
                        },
                        None => str_in(obj, names),
                    }
                };
                let typed = |names: &[&str],
                             label: &str|
                 -> std::result::Result<Option<serde_json::Value>, D::Error> {
                    let found = config
                        .and_then(|c| names.iter().find_map(|name| c.get(*name)))
                        .or_else(|| names.iter().find_map(|name| obj.get(*name)));
                    match found {
                        None | Some(serde_json::Value::Null) => Ok(None),
                        Some(v) if v.is_object() => Ok(Some(v.clone())),
                        Some(_) => Err(D::Error::custom(format!(
                            "schedule target '{label}' must be an object"
                        ))),
                    }
                };
                let provider = field(&["provider"])?.ok_or_else(|| {
                    D::Error::custom("schedule target 'new-agent' requires 'provider'")
                })?;
                let cwd = field(&["cwd"])?.ok_or_else(|| {
                    D::Error::custom("schedule target 'new-agent' requires 'cwd'")
                })?;
                let provider_options =
                    typed(&["providerOptions", "provider_options"], "providerOptions")?
                        .map(serde_json::from_value)
                        .transpose()
                        .map_err(|_| {
                            D::Error::custom("schedule target 'providerOptions' must be an object")
                        })?;
                let feature_values = typed(&["featureValues", "feature_values"], "featureValues")?
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|_| {
                        D::Error::custom("schedule target 'featureValues' must be an object")
                    })?;
                let mcp_servers = typed(&["mcpServers", "mcp_servers"], "mcpServers")?
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|_| {
                        D::Error::custom(
                            "schedule target 'mcpServers' must be an object of MCP server configs",
                        )
                    })?;
                Ok(ScheduleTarget::NewAgent {
                    provider,
                    cwd,
                    model: field(&["model"])?,
                    mode_id: field(&["modeId", "mode_id"])?,
                    thinking_option_id: field(&["thinkingOptionId", "thinking_option_id"])?,
                    title: field(&["title"])?,
                    provider_options,
                    feature_values,
                    system_prompt: field(&["systemPrompt", "system_prompt"])?,
                    mcp_servers,
                })
            }
            other => Err(D::Error::custom(format!(
                "unknown schedule target type '{other}'"
            ))),
        }
    }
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

/// Wire view of a schedule for daemon/MCP responses: MCP server
/// `env`/`headers` values are secrets (API keys, bearer tokens)
/// and never leave the daemon — keys stay visible, values become
/// `[redacted]`, matching the daemon config redaction. The
/// stored record keeps the real values for execution. Schedule
/// update takes no target, so no round-trip can write the
/// sentinel back.
pub fn schedule_wire_json(schedule: &Schedule) -> serde_json::Value {
    let mut value = serde_json::to_value(schedule).unwrap_or(serde_json::Value::Null);
    if let Some(servers) = value
        .pointer_mut("/target/config/mcpServers")
        .and_then(|v| v.as_object_mut())
    {
        for server in servers.values_mut() {
            for field in ["env", "headers"] {
                if let Some(entries) = server.get_mut(field).and_then(|v| v.as_object_mut()) {
                    for entry in entries.values_mut() {
                        *entry = serde_json::Value::String("[redacted]".to_string());
                    }
                }
            }
        }
    }
    value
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
        validate_schedule_prompt(&prompt)?;
        target.validate()?;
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

    /// Mark completed when the run cap is reached and refresh
    /// `next_run_at` from `from`. Without this a maxRuns schedule
    /// stayed `active` forever with a stale nextRunAt even
    /// though it would never fire again (real dogfood).
    pub fn refresh_completion(&mut self, from: DateTime<Utc>) {
        if self.status == ScheduleStatus::Active {
            if let Some(max) = self.max_runs {
                if self.runs.len() as u32 >= max {
                    self.status = ScheduleStatus::Completed;
                }
            }
        }
        self.next_run_at = if self.status == ScheduleStatus::Active {
            self.next_run_after(from)
        } else {
            None
        };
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
            ScheduleCadence::Cron {
                expression,
                timezone,
            } => {
                // Next-run computes UTC only; a named timezone
                // would silently fire at the wrong wall time.
                if let Some(tz) = timezone {
                    if !matches!(tz.as_str(), "UTC" | "Etc/UTC" | "GMT" | "Etc/GMT") {
                        return Err(AgentsError::InvalidConfig(format!(
                            "timezone '{tz}' is not supported yet; cron schedules run in UTC"
                        )));
                    }
                }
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
    fn schedule_prompt_over_cap_refused_at_admission() {
        let big = "x".repeat(MAX_SCHEDULE_PROMPT_BYTES + 1);
        let err = validate_schedule_prompt(&big).unwrap_err();
        assert!(err.to_string().contains("byte limit"), "{err}");
        assert!(validate_schedule_prompt(&"x".repeat(MAX_SCHEDULE_PROMPT_BYTES)).is_ok());
        assert!(Schedule::new(
            big,
            ScheduleCadence::Every { every_ms: 1_000 },
            ScheduleTarget::Agent {
                agent_id: "a1".into()
            },
        )
        .is_err());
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
                provider_options: None,
                thinking_option_id: None,
                title: None,
                feature_values: None,
                system_prompt: None,
                mcp_servers: None,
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
    fn target_serde_doc_nested_and_flat_snake_both() {
        // Documented nested camelCase form (docs/data-model.md §3)
        // with every config field.
        let doc = serde_json::json!({
            "type": "new-agent",
            "config": {
                "provider": "codex",
                "cwd": "/tmp/work",
                "modeId": "plan",
                "model": "m1",
                "thinkingOptionId": "high",
                "title": "Nightly",
                "providerOptions": { "sandbox_mode": "read-only" },
                "featureValues": { "fast_mode": true },
                "systemPrompt": "be terse",
                "mcpServers": {
                    "docs": { "type": "stdio", "command": "docs-mcp", "args": ["--ro"], "alwaysLoad": true },
                    "web": { "type": "http", "url": "https://example.invalid/mcp" }
                }
            }
        });
        let nested: ScheduleTarget = serde_json::from_value(doc.clone()).unwrap();
        // Serialization is exactly the doc shape (round-trip).
        assert_eq!(serde_json::to_value(&nested).unwrap(), doc);
        let ScheduleTarget::NewAgent {
            provider,
            mode_id,
            thinking_option_id,
            title,
            system_prompt,
            feature_values,
            mcp_servers,
            ..
        } = &nested
        else {
            panic!("expected new-agent target");
        };
        assert_eq!(provider, "codex");
        assert_eq!(mode_id.as_deref(), Some("plan"));
        assert_eq!(thinking_option_id.as_deref(), Some("high"));
        assert_eq!(title.as_deref(), Some("Nightly"));
        assert_eq!(system_prompt.as_deref(), Some("be terse"));
        assert_eq!(
            feature_values.as_ref().and_then(|f| f.get("fast_mode")),
            Some(&serde_json::json!(true))
        );
        assert!(matches!(
            mcp_servers.as_ref().and_then(|m| m.get("docs")),
            Some(McpServerConfig::Stdio {
                always_load: Some(true),
                ..
            })
        ));

        // Legacy flattened snake_case parses to the same value and
        // rewrites to the doc shape.
        let flat: ScheduleTarget = serde_json::from_value(serde_json::json!({
            "type": "new-agent",
            "provider": "codex",
            "cwd": "/tmp/work",
            "mode_id": "plan",
            "model": "m1",
            "thinking_option_id": "high",
            "title": "Nightly",
            "provider_options": { "sandbox_mode": "read-only" },
            "feature_values": { "fast_mode": true },
            "system_prompt": "be terse",
            "mcp_servers": {
                "docs": { "type": "stdio", "command": "docs-mcp", "args": ["--ro"], "always_load": true },
                "web": { "type": "http", "url": "https://example.invalid/mcp" }
            }
        }))
        .unwrap();
        assert_eq!(flat, nested);
        assert_eq!(serde_json::to_value(&flat).unwrap(), doc);

        // Flat camelCase siblings (the previous persisted shape)
        // still parse; nested config wins per field.
        let mixed: ScheduleTarget = serde_json::from_value(serde_json::json!({
            "type": "new-agent",
            "provider": "claude",
            "cwd": "/tmp/flat",
            "modeId": "flat-mode",
            "config": { "provider": "codex", "thinkingOptionId": "low" }
        }))
        .unwrap();
        let ScheduleTarget::NewAgent {
            provider,
            cwd,
            mode_id,
            thinking_option_id,
            ..
        } = &mixed
        else {
            panic!("expected new-agent target");
        };
        assert_eq!(provider, "codex", "nested wins");
        assert_eq!(cwd, "/tmp/flat", "flat fills gaps");
        assert_eq!(mode_id.as_deref(), Some("flat-mode"));
        assert_eq!(thinking_option_id.as_deref(), Some("low"));

        // Agent target: both spellings in, agentId out.
        for spelling in ["agentId", "agent_id"] {
            let agent: ScheduleTarget = serde_json::from_value(serde_json::json!({
                "type": "agent",
                spelling: "a1"
            }))
            .unwrap();
            assert_eq!(
                serde_json::to_value(&agent).unwrap(),
                serde_json::json!({ "type": "agent", "agentId": "a1" })
            );
        }

        // Wrong-typed fields are parse errors, never silent drops.
        for bad in [
            serde_json::json!({ "type": "new-agent", "provider": "codex", "cwd": "/tmp", "providerOptions": "read-only" }),
            serde_json::json!({ "type": "new-agent", "config": { "provider": "codex", "cwd": "/tmp", "featureValues": [1] } }),
            serde_json::json!({ "type": "new-agent", "config": { "provider": "codex", "cwd": "/tmp", "mcpServers": { "x": { "type": "stdio" } } } }),
            serde_json::json!({ "type": "new-agent", "config": { "provider": "codex", "cwd": "/tmp", "thinkingOptionId": 3 } }),
            serde_json::json!({ "type": "new-agent", "config": "codex" }),
            serde_json::json!({ "type": "agent", "agentId": 3 }),
        ] {
            assert!(
                serde_json::from_value::<ScheduleTarget>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn schedule_new_validates_prompt_and_target() {
        let cadence = || ScheduleCadence::Every { every_ms: 60_000 };
        let new_agent = |provider: &str, cwd: &str| ScheduleTarget::NewAgent {
            provider: provider.into(),
            cwd: cwd.into(),
            model: None,
            mode_id: None,
            provider_options: None,
            thinking_option_id: None,
            title: None,
            feature_values: None,
            system_prompt: None,
            mcp_servers: None,
        };
        for (prompt, target) in [
            ("", new_agent("mock", "/tmp")),
            ("  ", new_agent("mock", "/tmp")),
            ("hi", new_agent("", "/tmp")),
            ("hi", new_agent("mock", " ")),
            (
                "hi",
                ScheduleTarget::Agent {
                    agent_id: String::new(),
                },
            ),
        ] {
            assert!(
                Schedule::new(prompt.into(), cadence(), target).is_err(),
                "{prompt:?}"
            );
        }
        assert!(Schedule::new("hi".into(), cadence(), new_agent("mock", "/tmp")).is_ok());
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

    #[test]
    fn wire_json_redacts_mcp_env_and_headers() {
        let target: ScheduleTarget = serde_json::from_value(serde_json::json!({
            "type": "new-agent",
            "config": {
                "provider": "codex", "cwd": "/tmp",
                "mcpServers": {
                    "docs": {"type": "stdio", "command": "docs-mcp", "env": {"API_KEY": "secret-1"}},
                    "remote": {"type": "http", "url": "https://example.com/mcp", "headers": {"Authorization": "Bearer secret-2"}}
                }
            }
        }))
        .unwrap();
        let schedule = Schedule::new(
            "hi".into(),
            ScheduleCadence::Every { every_ms: 60_000 },
            target,
        )
        .unwrap();
        let wire = schedule_wire_json(&schedule);
        let text = wire.to_string();
        assert!(
            !text.contains("secret-1") && !text.contains("secret-2"),
            "{text}"
        );
        assert_eq!(
            wire["target"]["config"]["mcpServers"]["docs"]["env"]["API_KEY"],
            "[redacted]"
        );
        assert_eq!(
            wire["target"]["config"]["mcpServers"]["remote"]["headers"]["Authorization"],
            "[redacted]"
        );
        // Stored record keeps real values for execution.
        assert!(serde_json::to_value(&schedule)
            .unwrap()
            .to_string()
            .contains("secret-1"));
    }
}
