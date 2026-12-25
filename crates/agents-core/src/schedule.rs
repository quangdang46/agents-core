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

/// Smallest rolling interval accepted for a new or updated
/// schedule: 1s. Sub-second values are never meaningful —
/// the daemon ticks every 15s and coalesces missed intervals
/// — they only manufacture a permanently-due schedule that
/// re-arms every tick. This is an admission floor only: a
/// persisted value from 1 through this floor still loads and
/// fires, while 0 remains structurally invalid.
pub const MIN_EVERY_MS: u64 = 1_000;

/// Largest accepted schedule prompt. The schedule record is a
/// state file read back capped at
/// [`crate::MAX_STATE_FILE_BYTES`]; a prompt near/over that
/// was accepted, then the whole schedule was skipped as
/// oversized on restart. Leave headroom for the rest of the
/// record (target, run history) and refuse at admission.
pub const MAX_SCHEDULE_PROMPT_BYTES: usize = (crate::MAX_STATE_FILE_BYTES as usize) - 64 * 1024;

/// Admission check for the optional display name, shared by
/// create/update on every surface (CLI, daemon RPC, MCP):
/// a present-but-blank name is refused, never stored. Clearing
/// is omission/`null`/`--clear-name`, not a blank string —
/// matching the MCP catalog rule that no string field has
/// blank-as-clear semantics. A blank name already on disk
/// (written before this check) still loads; only new writes
/// are refused.
pub fn validate_schedule_name(name: Option<&str>) -> Result<()> {
    if name.is_some_and(|name| name.trim().is_empty()) {
        return Err(AgentsError::InvalidConfig(
            "schedule 'name' must be non-empty when present".into(),
        ));
    }
    Ok(())
}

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

/// Bound for one run's stored `error`/`output` text: 50 kept
/// runs of unbounded provider error text would push the
/// record past the state-file cap and lose the schedule on
/// restart. Truncation keeps a marker naming the original size.
pub const MAX_SCHEDULE_RUN_TEXT_BYTES: usize = 4096;

fn bound_run_text(text: &mut Option<String>) {
    if let Some(value) = text {
        if value.len() > MAX_SCHEDULE_RUN_TEXT_BYTES {
            let original = value.len();
            let mut end = MAX_SCHEDULE_RUN_TEXT_BYTES;
            while !value.is_char_boundary(end) {
                end -= 1;
            }
            value.truncate(end);
            value.push_str(&format!("…[truncated, {original} bytes total]"));
        }
    }
}

/// Admission headroom: the whole serialized record (prompt +
/// target/providerOptions/mcpServers + name) must leave room
/// for a full bounded run history inside the state-file cap,
/// so a schedule admitted today still persists after 50 runs
/// instead of failing its tick writes at the cap.
/// Serialized admission limit for one schedule record:
/// the state-file cap minus full bounded run-history
/// headroom (see [`validate_schedule_admission`]). Surfaces
/// cap a borrowed cadence/target against this before
/// cloning it, so an over-limit subtree is refused with
/// the admission error instead of copied first.
pub const MAX_SCHEDULE_RECORD_BYTES: usize = (crate::MAX_STATE_FILE_BYTES as usize)
    - MAX_SCHEDULE_RUNS_KEPT * (2 * MAX_SCHEDULE_RUN_TEXT_BYTES + 512);

pub fn validate_schedule_admission(schedule: &Schedule) -> Result<()> {
    let limit = MAX_SCHEDULE_RECORD_BYTES;
    // Capped counting measure: serialize-to-measure allocated
    // a full copy of an over-limit record just to refuse it.
    // Past the limit the exact size is not computed, so the
    // error names the limit, not a fabricated exact size.
    let size = crate::provider::serialized_len_capped(schedule, limit);
    if size > limit {
        return Err(AgentsError::InvalidConfig(format!(
            "schedule record is over the {limit} byte admission limit serialized (state-file cap minus run-history headroom)"
        )));
    }
    Ok(())
}

/// Run history records kept per schedule (the newest ones).
/// The schedule file is rewritten per run and read back capped,
/// so history is bounded; [`Schedule::total_runs`] is the
/// durable count that survives this trim.
pub const MAX_SCHEDULE_RUNS_KEPT: usize = 50;

/// Schedule cadence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
/// Any other key — on the target or inside `config` — is a parse
/// error naming the field, never a silent drop: agent-creation
/// fields a schedule target does not carry (`workspaceId`,
/// `background`, `autoArchive`, `notifyOnFinish`, …) must fail
/// admission instead of storing a schedule that ignores them.
/// The opaque `providerOptions`/`featureValues` maps and the
/// `mcpServers` values keep their own key rules.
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
    /// Structural validation for newly created schedules and
    /// for disk records on load (existence is not checked: a
    /// target agent may have been deleted since; its run then
    /// fails explicitly),
    /// but a new schedule must name a non-empty prompt target:
    /// provider/cwd for `new-agent`, agent id for `agent`.
    /// The optional `model`/`modeId`/`thinkingOptionId` are
    /// checked here too: a present-but-blank value reaches
    /// agent creation verbatim on every run and fails it
    /// permanently, so an on-disk record carrying one is
    /// quarantined on load like a blank provider/cwd instead
    /// of firing into the same failure forever. Existence of
    /// the target agent is checked by the core, which owns
    /// the registry.
    pub fn validate(&self) -> Result<()> {
        match self {
            ScheduleTarget::Agent { agent_id } => {
                if agent_id.trim().is_empty() {
                    return Err(AgentsError::InvalidConfig(
                        "schedule target 'agent' requires a non-empty 'agentId'".into(),
                    ));
                }
            }
            ScheduleTarget::NewAgent {
                provider,
                cwd,
                model,
                mode_id,
                thinking_option_id,
                ..
            } => {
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
                for (field, value) in [
                    ("model", model),
                    ("modeId", mode_id),
                    ("thinkingOptionId", thinking_option_id),
                ] {
                    if value.as_deref().is_some_and(|v| v.trim().is_empty()) {
                        return Err(AgentsError::InvalidConfig(format!(
                            "schedule target 'new-agent' '{field}' must be non-empty when present"
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// Admission validation for a newly created schedule:
    /// [`ScheduleTarget::validate`] plus the optional
    /// `title`/`systemPrompt`. Those two are filtered to
    /// absent at run time (title falls back to the schedule
    /// name, a blank system prompt composes to none), so a
    /// legacy on-disk record carrying a blank one still loads
    /// and fires — quarantining it would stop a working
    /// schedule. New writes refuse the blank form on every
    /// surface instead (MCP already did; CLI/RPC accepted and
    /// stored it): omission is the absent form, and no
    /// schedule string field has blank-as-clear semantics.
    /// Nested `providerOptions`/`featureValues`/`mcpServers`
    /// values are opaque client data (an empty env value is
    /// legitimate) and are not blank-checked. They are
    /// size-capped here, though (`validate_agent_config_caps`,
    /// the same caps agent creation applies): the target is
    /// retained durably in the schedule record and copied
    /// into every run's agent record, so an oversized config
    /// refuses at admission instead of being stored and then
    /// failing every tick (or the record's durable write).
    /// A legacy on-disk target over the caps still loads
    /// (`validate` does not cap); its runs refuse at agent
    /// creation with the same error.
    pub fn validate_admission(&self) -> Result<()> {
        self.validate()?;
        if let ScheduleTarget::NewAgent {
            title,
            system_prompt,
            provider_options,
            feature_values,
            mcp_servers,
            ..
        } = self
        {
            for (field, value) in [("title", title), ("systemPrompt", system_prompt)] {
                if value.as_deref().is_some_and(|v| v.trim().is_empty()) {
                    return Err(AgentsError::InvalidConfig(format!(
                        "schedule target 'new-agent' '{field}' must be non-empty when present"
                    )));
                }
            }
            crate::provider::validate_agent_config_caps(
                system_prompt.as_deref(),
                provider_options.as_ref(),
                feature_values.as_ref(),
                mcp_servers.as_ref(),
            )?;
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
        // Strict key sets: the documented nested shape plus
        // the legacy flat/snake_case aliases above, nothing
        // else. An unknown key is a field the schedule would
        // silently drop (`workspaceId`, `background`,
        // `autoArchive`, `notifyOnFinish` from agent creation
        // are the observed cases), so it fails the parse
        // naming the offending fields (bounded echo: at most
        // MAX_ECHO_KEYS truncated keys, then `and N more`).
        const NEW_AGENT_FIELDS: &[&str] = &[
            "provider",
            "cwd",
            "model",
            "modeId",
            "mode_id",
            "thinkingOptionId",
            "thinking_option_id",
            "title",
            "providerOptions",
            "provider_options",
            "featureValues",
            "feature_values",
            "systemPrompt",
            "system_prompt",
            "mcpServers",
            "mcp_servers",
        ];
        let reject_unknown = |map: &serde_json::Map<String, serde_json::Value>,
                              allowed: &[&str],
                              label: &str|
         -> std::result::Result<(), D::Error> {
            let mut unknown: Vec<&str> = map
                .keys()
                .map(String::as_str)
                .filter(|key| !allowed.contains(key))
                .collect();
            if unknown.is_empty() {
                return Ok(());
            }
            unknown.sort_unstable();
            Err(D::Error::custom(format!(
                "{label} does not accept field(s): {}",
                crate::provider::bound_echo_keys(unknown.iter().copied(), unknown.len())
            )))
        };
        match kind {
            "agent" => {
                reject_unknown(
                    obj,
                    &["type", "agentId", "agent_id"],
                    "schedule target 'agent'",
                )?;
                let agent_id = str_in(obj, &["agentId", "agent_id"])?.ok_or_else(|| {
                    D::Error::custom("schedule target 'agent' requires 'agentId'")
                })?;
                Ok(ScheduleTarget::Agent { agent_id })
            }
            "new-agent" => {
                let mut outer_allowed: Vec<&str> = vec!["type", "config"];
                outer_allowed.extend_from_slice(NEW_AGENT_FIELDS);
                reject_unknown(obj, &outer_allowed, "schedule target 'new-agent'")?;
                let config = match obj.get("config") {
                    None | Some(serde_json::Value::Null) => None,
                    Some(serde_json::Value::Object(config)) => Some(config),
                    Some(_) => {
                        return Err(D::Error::custom(
                            "schedule target 'config' must be an object",
                        ));
                    }
                };
                if let Some(config) = config {
                    reject_unknown(
                        config,
                        NEW_AGENT_FIELDS,
                        "schedule target 'new-agent' config",
                    )?;
                }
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
    /// Durable count of every run ever recorded, including runs
    /// trimmed out of `runs` (only the newest
    /// [`MAX_SCHEDULE_RUNS_KEPT`] are kept). `max_runs` compares
    /// against this counter, never `runs.len()`: a cap above the
    /// history bound otherwise never completes, because the
    /// trimmed length stops growing at the bound.
    ///
    /// Records written before this field existed deserialize it
    /// as 0 (serde default); [`Schedule::run_count`] then seeds
    /// the count from the retained history. A legacy history
    /// that was already trimmed therefore undercounts — the
    /// trimmed-away runs are unrecoverable — and such a schedule
    /// may run past its cap by the number already trimmed before
    /// the counter catches up.
    #[serde(default)]
    pub total_runs: u64,
    #[serde(default)]
    pub runs: Vec<ScheduleRun>,
    /// Unknown fields preserved through load/save (downgrade
    /// must not strip a newer build's schedule state).
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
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
    // Whole-record redaction, not only MCP env/headers:
    // providerOptions/featureValues are opaque client data and
    // routinely carry apiKey/env secrets; run output/error are
    // free text that can echo Bearer/sk- credentials. The
    // stored record keeps the real values for execution.
    crate::redact::redact_secret_values(&mut value);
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

impl ScheduleUpdate {
    /// No field set: an update that changes nothing. The core
    /// refuses it (`invalid_request`) on every surface instead
    /// of reporting a no-op success that still bumps
    /// `updated_at`.
    pub fn is_empty(&self) -> bool {
        self.name.is_none()
            && self.prompt.is_none()
            && self.cadence.is_none()
            && self.max_runs.is_none()
    }
}

impl Schedule {
    pub fn new(prompt: String, cadence: ScheduleCadence, target: ScheduleTarget) -> Result<Self> {
        validate_schedule_prompt(&prompt)?;
        target.validate_admission()?;
        cadence.validate_admission()?;
        let now = Utc::now();
        // next_run_at is computed at creation, not left null
        // until the first tick settles it.
        let next_run_at = cadence.next_after(now);
        Ok(Schedule {
            id: new_schedule_id(),
            name: None,
            prompt,
            cadence,
            target,
            status: ScheduleStatus::Active,
            created_at: now,
            updated_at: now,
            next_run_at,
            last_run_at: None,
            paused_at: None,
            expires_at: None,
            max_runs: None,
            total_runs: 0,
            runs: Vec::new(),
            extra: serde_json::Map::new(),
        })
    }

    /// Effective run count for the `max_runs` cap: the durable
    /// counter, seeded from the retained history for records
    /// written before the counter existed (they load with
    /// `total_runs == 0`). See the field docs for the
    /// already-trimmed undercount.
    pub fn run_count(&self) -> u64 {
        self.total_runs.max(self.runs.len() as u64)
    }

    fn cap_reached(&self) -> bool {
        matches!(self.max_runs, Some(max) if self.run_count() >= u64::from(max))
    }

    /// Record one attempted run: bump the durable counter and
    /// keep only the newest [`MAX_SCHEDULE_RUNS_KEPT`] history
    /// records. The counter is seeded from the retained history
    /// first, so a legacy record's first counted run continues
    /// from its retained length instead of restarting at 1.
    /// Bound a settled run's error text in place (outcome merge
    /// path: provider errors can be megabytes, and an unbounded
    /// record fails the state-file cap on persist, leaving the
    /// on-disk run Running while memory shows Failed).
    pub fn bound_run_error(error: &mut Option<String>) {
        bound_run_text(error);
    }

    /// Normalize history read from disk: seed the durable
    /// counter from the retained length, bound every run's
    /// text, and trim to the newest kept runs, so a legacy or
    /// foreign record near the file cap can persist again.
    pub fn normalize_loaded_history(&mut self) {
        self.total_runs = self.run_count();
        for run in &mut self.runs {
            bound_run_text(&mut run.error);
            bound_run_text(&mut run.output);
        }
        if self.runs.len() > MAX_SCHEDULE_RUNS_KEPT {
            let excess = self.runs.len() - MAX_SCHEDULE_RUNS_KEPT;
            self.runs.drain(..excess);
        }
    }

    pub fn record_run(&mut self, mut run: ScheduleRun) {
        bound_run_text(&mut run.error);
        bound_run_text(&mut run.output);
        self.total_runs = self.run_count().saturating_add(1);
        self.runs.push(run);
        if self.runs.len() > MAX_SCHEDULE_RUNS_KEPT {
            let excess = self.runs.len() - MAX_SCHEDULE_RUNS_KEPT;
            self.runs.drain(..excess);
        }
    }

    /// The baseline the next run is computed from: the last
    /// run (or creation). `next_run_at` for an active schedule
    /// is `next_run_after(baseline)`; resume, cadence updates,
    /// and reactivation reset the baseline to `now` (via
    /// `last_run_at`) so a dormant schedule does not fire
    /// immediately off a stale baseline.
    pub fn baseline(&self) -> DateTime<Utc> {
        self.last_run_at.unwrap_or(self.created_at)
    }

    /// Settle completion and refresh `next_run_at` from `from`
    /// (the schedule baseline, except at claim time where the
    /// baseline was just set to the claim instant). An active
    /// or paused schedule whose cap is reached becomes
    /// completed — including `max_runs == 0` at creation and a
    /// cap lowered to/below the count by an update; a completed
    /// schedule stays completed here (only an update raising
    /// the cap reactivates it, see [`Schedule::apply_update`]).
    /// Without this a maxRuns schedule stayed `active` forever
    /// with a stale nextRunAt even though it would never fire
    /// again (real dogfood).
    pub fn refresh_completion(&mut self, from: DateTime<Utc>) {
        // Materialize the legacy seed so the next persist
        // writes the counter instead of the serde default.
        self.total_runs = self.run_count();
        if self.status != ScheduleStatus::Completed && self.cap_reached() {
            self.status = ScheduleStatus::Completed;
        }
        self.next_run_at = if self.status == ScheduleStatus::Active {
            self.next_run_after(from)
        } else {
            None
        };
    }

    /// Pause an active schedule. A schedule whose cap is
    /// already reached settles completed instead of pausing;
    /// pausing a paused/completed schedule only refreshes
    /// `next_run_at` (null unless active).
    pub fn pause(&mut self, now: DateTime<Utc>) {
        if self.status == ScheduleStatus::Active && !self.cap_reached() {
            self.status = ScheduleStatus::Paused;
            self.paused_at = Some(now);
        }
        self.refresh_completion(now);
    }

    /// Resume a paused schedule: the baseline resets to `now`
    /// (no catch-up burst for the paused window) and
    /// `next_run_at` is computed from it. A paused schedule
    /// whose cap was reached while paused settles completed;
    /// resuming an active schedule recomputes `next_run_at`
    /// from its existing baseline without deferring it, and a
    /// completed schedule stays completed.
    pub fn resume(&mut self, now: DateTime<Utc>) {
        if self.status == ScheduleStatus::Paused && !self.cap_reached() {
            self.status = ScheduleStatus::Active;
            self.paused_at = None;
            self.last_run_at = Some(now);
        }
        let from = self.baseline();
        self.refresh_completion(from);
    }

    /// Apply a partial update and settle the resulting state:
    ///
    /// - Lowering `max_runs` to/below the run count (or setting
    ///   it to 0) settles the schedule completed, active or
    ///   paused.
    /// - Raising `max_runs` (or clearing it) on a completed
    ///   schedule reactivates it when it can still fire: count
    ///   below the new cap and a next run at/before
    ///   `expires_at`. It returns to paused instead of active
    ///   when it was paused before it completed (`paused_at`
    ///   set). Reactivation resets the baseline to `now`, like
    ///   resume, so it does not fire immediately off the stale
    ///   last run.
    /// - Changing the cadence of an active schedule resets the
    ///   baseline to `now`, like resume: the first run under
    ///   the new cadence is one interval / the next cron slot
    ///   after the update, never an immediate catch-up fire
    ///   computed from a stale `last_run_at`. A cadence change
    ///   while paused/completed needs no reset (resume /
    ///   reactivation reset the baseline then).
    /// - `next_run_at` is recomputed in every case (null when
    ///   paused/completed).
    pub fn apply_update(&mut self, update: ScheduleUpdate, now: DateTime<Utc>) {
        // A legacy record can still be active/paused on disk
        // with its cap already reached (it never settled);
        // raising the cap on it is a reactivation too.
        let was_completed = self.status == ScheduleStatus::Completed || self.cap_reached();
        let old_max_runs = self.max_runs;
        let cadence_changed = update
            .cadence
            .as_ref()
            .is_some_and(|cadence| *cadence != self.cadence);
        if let Some(name) = update.name {
            self.name = name;
        }
        if let Some(prompt) = update.prompt {
            self.prompt = prompt;
        }
        if let Some(cadence) = update.cadence {
            self.cadence = cadence;
        }
        if let Some(max_runs) = update.max_runs {
            self.max_runs = max_runs;
        }
        let max_raised = match (old_max_runs, self.max_runs) {
            (Some(old), Some(new)) => new > old,
            (Some(_), None) => true,
            _ => false,
        };
        if was_completed && max_raised && !self.cap_reached() {
            // Otherwise eligible only if a run under the (possibly
            // new) cadence still lands at/before expiry.
            let candidate = self.cadence.next_after(now);
            let eligible =
                candidate.is_some_and(|next| self.expires_at.is_none_or(|expires| next <= expires));
            if eligible {
                if self.paused_at.is_some() {
                    self.status = ScheduleStatus::Paused;
                } else {
                    self.status = ScheduleStatus::Active;
                    self.last_run_at = Some(now);
                }
            }
        } else if cadence_changed && self.status == ScheduleStatus::Active && !self.cap_reached() {
            self.last_run_at = Some(now);
        }
        let from = self.baseline();
        self.refresh_completion(from);
    }

    /// Compute the next run after `from` (None when paused /
    /// completed / cap reached / expired).
    pub fn next_run_after(&self, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if self.status != ScheduleStatus::Active {
            return None;
        }
        if self.cap_reached() {
            return None;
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
    /// Structural validation for a cadence already persisted
    /// on disk. This preserves the pre-floor load contract:
    /// cron expressions/timezones must be executable, and a
    /// rolling interval must be nonzero and no larger than
    /// [`MAX_EVERY_MS`]. A legacy `everyMs` below
    /// [`MIN_EVERY_MS`] therefore still loads and fires.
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

    /// Admission validation for creating a schedule or
    /// replacing its cadence: structural validation plus the
    /// [`MIN_EVERY_MS`] floor. Persisted cadences use
    /// [`Self::validate`] instead so an upgrade does not
    /// quarantine a schedule that was valid when written.
    pub fn validate_admission(&self) -> Result<()> {
        self.validate()?;
        if let ScheduleCadence::Every { every_ms } = self {
            if *every_ms < MIN_EVERY_MS {
                return Err(AgentsError::InvalidConfig(format!(
                    "everyMs must be between {MIN_EVERY_MS} and {MAX_EVERY_MS}"
                )));
            }
        }
        Ok(())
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

    fn t0() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 11, 8, 0, 0).unwrap()
    }

    /// Every-60s schedule pinned to `t0` as its creation time.
    fn schedule_at_t0() -> Schedule {
        let mut s = Schedule::new(
            "hi".into(),
            ScheduleCadence::Every { every_ms: 60_000 },
            ScheduleTarget::Agent {
                agent_id: "a1".into(),
            },
        )
        .unwrap();
        s.created_at = t0();
        s.updated_at = t0();
        s.refresh_completion(t0());
        s
    }

    fn run(id: &str, at: DateTime<Utc>) -> ScheduleRun {
        ScheduleRun {
            id: id.into(),
            scheduled_for: at,
            started_at: Some(at),
            ended_at: Some(at),
            status: ScheduleRunStatus::Succeeded,
            agent_id: None,
            output: None,
            error: None,
        }
    }

    #[test]
    fn run_text_bounded_and_admission_headroom() {
        let mut s = schedule_at_t0();
        let mut r = run("r1", t0());
        r.error = Some("e".repeat(100_000));
        r.output = Some("o".repeat(100_000));
        s.record_run(r);
        let stored = &s.runs[0];
        assert!(stored.error.as_ref().unwrap().len() < 4200);
        assert!(stored.error.as_ref().unwrap().contains("truncated"));
        assert!(stored.output.as_ref().unwrap().len() < 4200);
        // Admission: a record near the state cap (huge prompt
        // within the prompt cap) leaves no run-history headroom.
        let mut big = schedule_at_t0();
        big.prompt = "x".repeat(MAX_SCHEDULE_PROMPT_BYTES);
        let err = validate_schedule_admission(&big).unwrap_err();
        assert!(
            err.to_string().contains("over the") && err.to_string().contains("admission limit"),
            "{err}"
        );
        assert!(validate_schedule_admission(&schedule_at_t0()).is_ok());
        // Cadence load validation shapes.
        assert!(ScheduleCadence::Every { every_ms: 0 }.validate().is_err());
        assert!(ScheduleCadence::Cron {
            expression: "0 9 * * *".into(),
            timezone: Some("Europe/Berlin".into()),
        }
        .validate()
        .is_err());
    }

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
        // Impossible dates are rejected at admission instead of
        // being stored and silently never firing; leap day and
        // the either-day form stay valid.
        assert!(cron("0 0 31 4 *").validate().is_err());
        assert!(cron("0 0 30 2 *").validate().is_err());
        assert!(cron("0 0 29 2 *").validate().is_ok());
        assert!(cron("0 0 31 4 1").validate().is_ok());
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
        // Leap day more than a year out, and across the non-leap
        // century year 2100 (2096 -> 2104): the next-run horizon
        // must cover at least 8 years.
        let leap = ScheduleCadence::Cron {
            expression: "0 0 29 2 *".into(),
            timezone: None,
        };
        assert_eq!(
            leap.next_after(Utc.with_ymd_and_hms(2025, 3, 1, 0, 0, 0).unwrap())
                .unwrap(),
            Utc.with_ymd_and_hms(2028, 2, 29, 0, 0, 0).unwrap()
        );
        assert_eq!(
            leap.next_after(Utc.with_ymd_and_hms(2096, 2, 29, 0, 0, 0).unwrap())
                .unwrap(),
            Utc.with_ymd_and_hms(2104, 2, 29, 0, 0, 0).unwrap()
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
    fn max_runs_above_history_bound_completes_via_total_counter() {
        // Regression: history trims to 50, so counting runs.len()
        // left a maxRuns=51 schedule active (and firing) forever.
        let mut s = schedule_at_t0();
        s.max_runs = Some(51);
        for i in 0..50 {
            s.record_run(run(&format!("run-{i}"), t0()));
        }
        assert_eq!(s.total_runs, 50);
        assert_eq!(s.runs.len(), MAX_SCHEDULE_RUNS_KEPT);
        s.refresh_completion(t0());
        assert_eq!(s.status, ScheduleStatus::Active);
        assert!(s.next_run_after(t0()).is_some());

        s.record_run(run("run-50", t0()));
        assert_eq!(s.total_runs, 51);
        assert_eq!(
            s.runs.len(),
            MAX_SCHEDULE_RUNS_KEPT,
            "history stays trimmed"
        );
        assert_eq!(s.runs[0].id, "run-1", "oldest history record trimmed");
        s.refresh_completion(t0());
        assert_eq!(s.status, ScheduleStatus::Completed);
        assert_eq!(s.next_run_at, None);
        assert!(s.next_run_after(t0()).is_none());
    }

    #[test]
    fn normalize_loaded_history_bounds_text_and_trims() {
        let mut s = schedule_at_t0();
        for i in 0..200 {
            let mut r = run(&format!("run-{i}"), t0());
            r.error = Some("x".repeat(100_000));
            s.runs.push(r);
        }
        s.total_runs = 0;
        s.normalize_loaded_history();
        assert_eq!(s.total_runs, 200);
        assert_eq!(s.runs.len(), MAX_SCHEDULE_RUNS_KEPT);
        assert_eq!(s.runs[0].id, "run-150");
        assert!(s
            .runs
            .iter()
            .all(|r| r.error.as_ref().unwrap().len() <= MAX_SCHEDULE_RUN_TEXT_BYTES + 64));
        let mut err = Some("y".repeat(1_000_000));
        Schedule::bound_run_error(&mut err);
        assert!(err.unwrap().contains("truncated"));
    }

    #[test]
    fn legacy_record_without_total_runs_seeds_from_retained_history() {
        // Records written before the counter existed load it as
        // 0 (serde default); the effective count seeds from the
        // retained runs and materializes on refresh. A history
        // already trimmed to the bound seeds at the bound — the
        // trimmed-away runs undercount (see total_runs docs).
        let mut s = schedule_at_t0();
        s.max_runs = Some(2);
        s.record_run(run("run-0", t0()));
        s.record_run(run("run-1", t0()));
        let mut value = serde_json::to_value(&s).unwrap();
        value.as_object_mut().unwrap().remove("totalRuns");
        let mut legacy: Schedule = serde_json::from_value(value).unwrap();
        assert_eq!(legacy.total_runs, 0, "serde default for old records");
        assert_eq!(legacy.run_count(), 2, "seeded from retained history");
        legacy.refresh_completion(t0());
        assert_eq!(legacy.total_runs, 2, "seed materialized");
        assert_eq!(legacy.status, ScheduleStatus::Completed);
        assert_eq!(legacy.next_run_at, None);

        // Already-trimmed legacy history: count seeds at the
        // retained bound, and the next recorded run continues
        // from there instead of restarting.
        let mut trimmed = schedule_at_t0();
        for i in 0..MAX_SCHEDULE_RUNS_KEPT {
            trimmed.runs.push(run(&format!("run-{i}"), t0()));
        }
        trimmed.total_runs = 0;
        assert_eq!(trimmed.run_count(), MAX_SCHEDULE_RUNS_KEPT as u64);
        trimmed.record_run(run("run-next", t0()));
        assert_eq!(trimmed.total_runs, MAX_SCHEDULE_RUNS_KEPT as u64 + 1);
    }

    #[test]
    fn max_runs_zero_settles_completed_without_firing() {
        let mut s = schedule_at_t0();
        s.max_runs = Some(0);
        s.refresh_completion(t0());
        assert_eq!(s.status, ScheduleStatus::Completed);
        assert_eq!(s.next_run_at, None);
        assert!(s.next_run_after(t0()).is_none());

        // Setting maxRuns=0 by update settles the same way.
        let mut s = schedule_at_t0();
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(0)),
                ..Default::default()
            },
            t0(),
        );
        assert_eq!(s.status, ScheduleStatus::Completed);
        assert_eq!(s.next_run_at, None);
    }

    #[test]
    fn update_lowering_max_runs_to_count_completes() {
        let mut s = schedule_at_t0();
        s.max_runs = Some(10);
        for i in 0..3 {
            s.record_run(run(&format!("run-{i}"), t0()));
        }
        s.last_run_at = Some(t0());
        // Lowering but still above the count: stays active.
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(4)),
                ..Default::default()
            },
            t0(),
        );
        assert_eq!(s.status, ScheduleStatus::Active);
        assert_eq!(s.next_run_at, Some(t0() + chrono::Duration::seconds(60)));
        // Lowering to the count: settles completed.
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(3)),
                ..Default::default()
            },
            t0(),
        );
        assert_eq!(s.status, ScheduleStatus::Completed);
        assert_eq!(s.next_run_at, None);

        // Paused schedules settle too, and raising the cap again
        // returns them to paused (paused_at is retained), not
        // straight to active.
        let mut s = schedule_at_t0();
        s.max_runs = Some(10);
        s.record_run(run("run-0", t0()));
        s.record_run(run("run-1", t0()));
        s.pause(t0());
        assert_eq!(s.status, ScheduleStatus::Paused);
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(2)),
                ..Default::default()
            },
            t0(),
        );
        assert_eq!(s.status, ScheduleStatus::Completed);
        assert_eq!(s.next_run_at, None);
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(5)),
                ..Default::default()
            },
            t0() + chrono::Duration::seconds(3600),
        );
        assert_eq!(s.status, ScheduleStatus::Paused);
        assert_eq!(s.next_run_at, None);
        s.resume(t0() + chrono::Duration::seconds(3600));
        assert_eq!(s.status, ScheduleStatus::Active);
        assert_eq!(s.next_run_at, Some(t0() + chrono::Duration::seconds(3660)));
    }

    #[test]
    fn completed_update_raising_max_runs_reactivates_if_eligible() {
        let completed = |total: u64, max: u32| {
            let mut s = schedule_at_t0();
            s.max_runs = Some(max);
            s.total_runs = total;
            s.last_run_at = Some(t0());
            s.refresh_completion(t0());
            // Force completed even when total < max (the
            // non-cap-update case below).
            s.status = ScheduleStatus::Completed;
            s.next_run_at = None;
            s
        };
        let later = t0() + chrono::Duration::seconds(3600);

        // Raising above the count reactivates, baseline reset to
        // the update instant (no immediate fire off the stale
        // last run), nextRunAt computed from there.
        let mut s = completed(3, 3);
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(5)),
                ..Default::default()
            },
            later,
        );
        assert_eq!(s.status, ScheduleStatus::Active);
        assert_eq!(s.last_run_at, Some(later));
        assert_eq!(s.next_run_at, Some(later + chrono::Duration::seconds(60)));

        // Clearing the cap also reactivates.
        let mut s = completed(1, 1);
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(None),
                ..Default::default()
            },
            later,
        );
        assert_eq!(s.status, ScheduleStatus::Active);
        assert_eq!(s.next_run_at, Some(later + chrono::Duration::seconds(60)));

        // Raising but still at/below the count stays completed;
        // a further raise above the count reactivates.
        let mut s = completed(5, 3);
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(4)),
                ..Default::default()
            },
            later,
        );
        assert_eq!(s.status, ScheduleStatus::Completed);
        assert_eq!(s.next_run_at, None);
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(6)),
                ..Default::default()
            },
            later,
        );
        assert_eq!(s.status, ScheduleStatus::Active);

        // A non-cap update never reactivates, even when the
        // count is below the cap.
        let mut s = completed(1, 5);
        s.apply_update(
            ScheduleUpdate {
                prompt: Some("new prompt".into()),
                ..Default::default()
            },
            later,
        );
        assert_eq!(s.status, ScheduleStatus::Completed);
        assert_eq!(s.next_run_at, None);

        // Expired before the next run could land: not eligible,
        // stays completed.
        let mut s = completed(1, 1);
        s.expires_at = Some(later + chrono::Duration::seconds(30));
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(5)),
                ..Default::default()
            },
            later,
        );
        assert_eq!(s.status, ScheduleStatus::Completed);
        assert_eq!(s.next_run_at, None);

        // Legacy record still active on disk with its cap
        // already reached: raising the cap reactivates with a
        // reset baseline, like a completed schedule.
        let mut s = schedule_at_t0();
        s.max_runs = Some(3);
        s.total_runs = 3;
        s.last_run_at = Some(t0());
        assert_eq!(s.status, ScheduleStatus::Active);
        s.apply_update(
            ScheduleUpdate {
                max_runs: Some(Some(5)),
                ..Default::default()
            },
            later,
        );
        assert_eq!(s.status, ScheduleStatus::Active);
        assert_eq!(s.last_run_at, Some(later));
        assert_eq!(s.next_run_at, Some(later + chrono::Duration::seconds(60)));
    }

    #[test]
    fn next_run_at_computed_on_create_pause_resume_update() {
        // Create: computed from creation, not left null.
        let mut s = schedule_at_t0();
        assert_eq!(s.next_run_at, Some(t0() + chrono::Duration::seconds(60)));
        // Pause: null.
        s.pause(t0() + chrono::Duration::seconds(10));
        assert_eq!(s.status, ScheduleStatus::Paused);
        assert_eq!(s.next_run_at, None);
        // Resume: baseline resets, next run one interval out.
        let resumed_at = t0() + chrono::Duration::seconds(3600);
        s.resume(resumed_at);
        assert_eq!(s.status, ScheduleStatus::Active);
        assert_eq!(s.last_run_at, Some(resumed_at));
        assert_eq!(
            s.next_run_at,
            Some(resumed_at + chrono::Duration::seconds(60))
        );
        // Non-cadence update: recomputed from the same baseline,
        // not deferred to the update instant.
        s.apply_update(
            ScheduleUpdate {
                prompt: Some("edited".into()),
                ..Default::default()
            },
            resumed_at + chrono::Duration::seconds(10),
        );
        assert_eq!(
            s.next_run_at,
            Some(resumed_at + chrono::Duration::seconds(60))
        );
        // Resume while active does not defer the next run.
        s.resume(resumed_at + chrono::Duration::seconds(20));
        assert_eq!(s.last_run_at, Some(resumed_at));
        assert_eq!(
            s.next_run_at,
            Some(resumed_at + chrono::Duration::seconds(60))
        );
    }

    #[test]
    fn cadence_update_resets_baseline_no_immediate_fire() {
        // Stale last_run_at: without a baseline reset the new
        // cadence's next run computes in the past and fires on
        // the next tick.
        let mut s = schedule_at_t0();
        s.last_run_at = Some(t0());
        let updated_at = t0() + chrono::Duration::seconds(3600);
        s.apply_update(
            ScheduleUpdate {
                cadence: Some(ScheduleCadence::Every {
                    every_ms: 3_600_000,
                }),
                ..Default::default()
            },
            updated_at,
        );
        assert_eq!(s.last_run_at, Some(updated_at));
        assert_eq!(
            s.next_run_at,
            Some(updated_at + chrono::Duration::seconds(3600))
        );
        assert!(
            s.next_run_after(s.baseline()).unwrap() > updated_at,
            "not due immediately after a cadence update"
        );

        // Re-setting the same cadence is not a change: the
        // baseline (and a due catch-up) is preserved.
        let mut s = schedule_at_t0();
        s.last_run_at = Some(t0());
        s.apply_update(
            ScheduleUpdate {
                cadence: Some(ScheduleCadence::Every { every_ms: 60_000 }),
                ..Default::default()
            },
            updated_at,
        );
        assert_eq!(s.last_run_at, Some(t0()));
        assert_eq!(s.next_run_at, Some(t0() + chrono::Duration::seconds(60)));

        // Cron cadence change: next slot after the update, not
        // a stale slot in the past.
        let mut s = schedule_at_t0();
        s.cadence = ScheduleCadence::Cron {
            expression: "0 9 * * *".into(),
            timezone: None,
        };
        s.last_run_at = Some(Utc.with_ymd_and_hms(2026, 12, 1, 9, 0, 0).unwrap());
        let updated_at = Utc.with_ymd_and_hms(2026, 12, 11, 8, 0, 0).unwrap();
        s.apply_update(
            ScheduleUpdate {
                cadence: Some(ScheduleCadence::Cron {
                    expression: "0 10 * * *".into(),
                    timezone: None,
                }),
                ..Default::default()
            },
            updated_at,
        );
        assert_eq!(s.last_run_at, Some(updated_at));
        assert_eq!(
            s.next_run_at,
            Some(Utc.with_ymd_and_hms(2026, 12, 11, 10, 0, 0).unwrap())
        );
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

        // Unknown keys are parse errors naming the field, on
        // the target and inside `config` alike: agent-creation
        // fields a schedule target does not carry must not be
        // silently dropped at admission (or on disk load).
        for (bad, field) in [
            (
                serde_json::json!({ "type": "new-agent", "config": {
                    "provider": "codex", "cwd": "/tmp", "workspaceId": "w1" } }),
                "workspaceId",
            ),
            (
                serde_json::json!({ "type": "new-agent", "config": {
                    "provider": "codex", "cwd": "/tmp", "background": true,
                    "autoArchive": true, "notifyOnFinish": false } }),
                "autoArchive",
            ),
            (
                serde_json::json!({ "type": "new-agent", "provider": "codex",
                    "cwd": "/tmp", "background": true }),
                "background",
            ),
            (
                serde_json::json!({ "type": "new-agent", "config": {
                    "provider": "codex", "cwd": "/tmp", "images": [{}] } }),
                "images",
            ),
            (
                serde_json::json!({ "type": "agent", "agentId": "a1",
                    "workspaceId": "w1" }),
                "workspaceId",
            ),
            (
                serde_json::json!({ "type": "agent", "agentId": "a1",
                    "config": { "provider": "codex" } }),
                "config",
            ),
        ] {
            let err = serde_json::from_value::<ScheduleTarget>(bad.clone()).unwrap_err();
            assert!(
                err.to_string().contains("does not accept field(s)")
                    && err.to_string().contains(field),
                "{bad}: {err}"
            );
        }
        // Unknown-key echo is bounded: many long keys collapse
        // to MAX_ECHO_KEYS truncated names plus `and N more`,
        // never a megabyte error from key names alone.
        let mut many = serde_json::Map::new();
        many.insert("type".into(), serde_json::json!("agent"));
        many.insert("agentId".into(), serde_json::json!("a1"));
        for i in 0..20 {
            many.insert(
                format!("unknown{i:02}-{}", "x".repeat(500)),
                serde_json::json!(1),
            );
        }
        let err = serde_json::from_value::<ScheduleTarget>(serde_json::Value::Object(many))
            .unwrap_err()
            .to_string();
        assert!(err.contains("and 4 more"), "{err}");
        assert!(err.contains("[truncated, 510 bytes total]"), "{err}");
        assert!(err.len() < 3000, "echo bounded: {} bytes", err.len());

        // Snake_case aliases inside `config` keep parsing
        // (accepted before strictness; only unknown keys go).
        let config_snake: ScheduleTarget = serde_json::from_value(serde_json::json!({
            "type": "new-agent",
            "config": { "provider": "codex", "cwd": "/tmp", "mode_id": "plan",
                "provider_options": { "sandbox_mode": "read-only" } }
        }))
        .unwrap();
        let ScheduleTarget::NewAgent {
            mode_id,
            provider_options,
            ..
        } = &config_snake
        else {
            panic!("expected new-agent target");
        };
        assert_eq!(mode_id.as_deref(), Some("plan"));
        assert!(provider_options.is_some());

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
    fn blank_optional_target_strings_refused_at_admission() {
        // Every optional new-agent string: present-but-blank is
        // InvalidConfig naming the field (MCP parity; CLI/RPC
        // previously stored it and every run failed or silently
        // fell back). Omission stays the absent form.
        let base = || ScheduleTarget::NewAgent {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            model: None,
            mode_id: None,
            provider_options: None,
            thinking_option_id: None,
            title: None,
            feature_values: None,
            system_prompt: None,
            mcp_servers: None,
        };
        for field in [
            "model",
            "modeId",
            "thinkingOptionId",
            "title",
            "systemPrompt",
        ] {
            for blank in ["", "  \t "] {
                let mut target = base();
                let ScheduleTarget::NewAgent {
                    model,
                    mode_id,
                    thinking_option_id,
                    title,
                    system_prompt,
                    ..
                } = &mut target
                else {
                    unreachable!()
                };
                match field {
                    "model" => *model = Some(blank.into()),
                    "modeId" => *mode_id = Some(blank.into()),
                    "thinkingOptionId" => *thinking_option_id = Some(blank.into()),
                    "title" => *title = Some(blank.into()),
                    _ => *system_prompt = Some(blank.into()),
                }
                let err = target.validate_admission().unwrap_err();
                assert!(
                    matches!(err, AgentsError::InvalidConfig(_)) && err.to_string().contains(field),
                    "{field} {blank:?}: {err}"
                );
                assert!(
                    Schedule::new(
                        "hi".into(),
                        ScheduleCadence::Every { every_ms: 60_000 },
                        target.clone(),
                    )
                    .is_err(),
                    "{field} {blank:?} admitted by Schedule::new"
                );
                // Load validation quarantines only the fields
                // that fail every run; blank title/systemPrompt
                // are filtered to absent at run time, so a
                // legacy record carrying one still loads.
                if matches!(field, "title" | "systemPrompt") {
                    assert!(target.validate().is_ok(), "{field} legacy load");
                } else {
                    assert!(target.validate().is_err(), "{field} legacy load");
                }
            }
        }
        // Non-blank values and nested opaque empties stay valid:
        // providerOptions/featureValues values and MCP env
        // values may legitimately be empty strings.
        let mut target = base();
        let ScheduleTarget::NewAgent {
            model,
            provider_options,
            feature_values,
            mcp_servers,
            ..
        } = &mut target
        else {
            unreachable!()
        };
        *model = Some("mock-1".into());
        *provider_options = Some(HashMap::from([("note".into(), serde_json::json!(""))]));
        *feature_values = Some(HashMap::from([("note".into(), serde_json::json!(""))]));
        *mcp_servers = Some(HashMap::from([(
            "docs".into(),
            McpServerConfig::Stdio {
                command: "docs-mcp".into(),
                args: None,
                env: Some(HashMap::from([("EMPTY".into(), String::new())])),
                always_load: None,
            },
        )]));
        assert!(target.validate_admission().is_ok());
        // Oversized durable config refuses at admission (the
        // same caps agent creation applies), while load
        // validation stays uncapped so a legacy record over
        // the caps still loads and only its runs refuse.
        let mut target = base();
        let ScheduleTarget::NewAgent { system_prompt, .. } = &mut target else {
            unreachable!()
        };
        *system_prompt = Some("x".repeat(crate::provider::MAX_SYSTEM_PROMPT_BYTES + 1));
        let err = target.validate_admission().unwrap_err();
        assert!(err.to_string().contains("'systemPrompt'"), "{err}");
        assert!(target.validate().is_ok(), "legacy load uncapped");
        let mut target = base();
        let ScheduleTarget::NewAgent {
            provider_options, ..
        } = &mut target
        else {
            unreachable!()
        };
        *provider_options = Some(
            (0..=crate::provider::MAX_PROVIDER_OPTIONS_ENTRIES)
                .map(|i| (format!("k{i}"), serde_json::Value::Null))
                .collect(),
        );
        let err = target.validate_admission().unwrap_err();
        assert!(err.to_string().contains("'providerOptions'"), "{err}");
        // Schedule name: blank refused, absent/non-blank fine.
        assert!(validate_schedule_name(None).is_ok());
        assert!(validate_schedule_name(Some("nightly")).is_ok());
        for blank in ["", "  "] {
            let err = validate_schedule_name(Some(blank)).unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)) && err.to_string().contains("'name'"),
                "{blank:?}: {err}"
            );
        }
    }

    #[test]
    fn every_ms_floor_is_admission_only() {
        let every = |every_ms: u64| ScheduleCadence::Every { every_ms };
        // Sub-second rolling intervals are pathological for a
        // new schedule: the daemon ticks every 15s and
        // coalesces, so they only manufacture a
        // permanently-due schedule.
        assert!(every(1).validate_admission().is_err());
        assert!(every(999).validate_admission().is_err());
        assert!(every(1_000).validate_admission().is_ok());
        assert!(Schedule::new(
            "below floor".into(),
            every(500),
            ScheduleTarget::Agent {
                agent_id: "a1".into(),
            },
        )
        .is_err());
        // The same values remain structurally valid when read
        // back from disk, so a schedule written before the
        // floor existed still loads and computes a next fire.
        assert!(every(1).validate().is_ok());
        assert!(every(500).validate().is_ok());
        assert!(every(999).validate().is_ok());
        let from = Utc.with_ymd_and_hms(2026, 12, 11, 9, 0, 0).unwrap();
        assert!(every(500).next_after(from).is_some());
    }

    #[test]
    fn every_ms_bound_and_checked_next_after() {
        let every = |every_ms: u64| ScheduleCadence::Every { every_ms };
        assert!(every(1).validate().is_ok());
        assert!(every(MIN_EVERY_MS).validate().is_ok());
        assert!(every(MAX_EVERY_MS).validate().is_ok());
        assert!(every(0).validate().is_err());
        assert!(every(0).validate_admission().is_err());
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
                "providerOptions": {"apiKey": "secret-3", "note": "Bearer abcdef123456"},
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
            !text.contains("secret-1")
                && !text.contains("secret-2")
                && !text.contains("secret-3")
                && !text.contains("abcdef123456"),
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
