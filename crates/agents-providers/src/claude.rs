//! Claude Code interactive sessions over the stable CLI surface.
//!
//! The Claude Agent SDK (`@anthropic-ai/claude-agent-sdk`) is a Node-only
//! library: there is no Rust binding and no wire protocol to speak to it
//! directly. What the SDK itself drives is the `claude` CLI in print mode,
//! and that CLI surface IS stable and documented:
//!
//! ```text
//! claude --print --output-format stream-json [--verbose] [--resume <session-id>] "<prompt>"
//! ```
//!
//! * `--print` / `-p` — non-interactive, one prompt, exit after.
//! * `--output-format stream-json` — one JSON object per line, live: a
//!   `system` init event carrying `session_id`, `assistant` messages whose
//!   `content` blocks are `text` / `tool_use` / `tool_result`, and a
//!   terminal `result` event carrying the final text, usage and cost.
//! * `--resume <id>` / `-r` — resume a previous session by id, which is
//!   how interactive resume works without the SDK.
//! * `--verbose` — included because Claude Code 2.1.x reports
//!   `stream-json` failing without it; it only adds events this parser
//!   already tolerates.
//!
//! This module is the pure, offline-testable half: the stream-json parser
//! and the argv builder. `CliSession` (`cli.rs`) drives it for the
//! `claude` spec, captures the `session_id` from the stream, and offers
//! it back as the persistence handle so `resume_session` can pass
//! `--resume` next time. Provider-native subagents (the SDK's Task tool
//! and sidechains) surface as nested `tool_use` blocks in the same
//! stream; the sidechain transcript tracking in
//! `providers/claude/subagents/` is a follow-up, not a protocol gap.
//!
//! TS sources: `providers/claude/query.ts` (SDK `query()` launch),
//! `providers/claude/agent.ts` (resume via SDK `Options.resume`,
//! `tool-call-mapper.ts` for the `assistant` message shapes).

use agents_core::provider::{AgentEventSink, AgentStreamEvent, AgentUsage};
use agents_core::TimelineKind;
use serde_json::Value;

/// One parsed stream-json event.
#[derive(Debug, Clone, PartialEq)]
pub enum ClaudeStreamEvent {
    System {
        session_id: Option<String>,
    },
    AssistantText {
        text: String,
    },
    Thinking {
        text: String,
    },
    ToolUse {
        id: String,
        name: String,
        input: Value,
    },
    ToolResult {
        tool_use_id: String,
        content: Value,
        is_error: bool,
    },
    /// A token-level text delta (only with `--include-partial-messages`).
    PartialAssistantText {
        text: String,
    },
    /// Claude task protocol frame (`system` subtype
    /// `task_started|task_updated|task_notification|task_progress`),
    /// raw object for the mapper's declaration table.
    TaskFrame {
        subtype: String,
        frame: Value,
    },
    TurnResult {
        session_id: Option<String>,
        text: Option<String>,
        is_error: bool,
        num_turns: Option<u64>,
        total_cost_usd: Option<f64>,
        usage: Option<AgentUsage>,
        /// Tool names Claude blocked on permission this turn
        /// (`result.permission_denials`); the result itself is
        /// often `is_error: false`, which read as fake success.
        permission_denials: Vec<String>,
    },
}

/// Caps for `result.permission_denials`: the array rides a
/// line that can be 100 MiB, and every retained name is
/// joined into the permission-blocked error — unbounded, a
/// hostile/broken stream pinned millions of names and built
/// a megabyte error string. Names past the cap collapse to
/// one `…and N more` entry; each name truncates like task
/// text.
const MAX_PERMISSION_DENIALS: usize = 64;
const MAX_PERMISSION_DENIAL_NAME_BYTES: usize = 256;

fn parse_permission_denials(value: &Value) -> Vec<String> {
    let Some(denials) = value.get("permission_denials").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut out: Vec<String> = Vec::new();
    let mut extra: u64 = 0;
    for denial in denials {
        let Some(name) = denial.get("tool_name").and_then(|t| t.as_str()) else {
            continue;
        };
        if out.len() < MAX_PERMISSION_DENIALS {
            out.push(truncate_task_text(name, MAX_PERMISSION_DENIAL_NAME_BYTES));
        } else {
            extra = extra.saturating_add(1);
        }
    }
    if extra > 0 {
        out.push(format!("\u{2026}and {extra} more"));
    }
    out
}

/// Parse one stream-json line into the events it carries.
/// Unparseable lines and unknown message types produce no events.
pub fn parse_stream_json_line(line: &str) -> Vec<ClaudeStreamEvent> {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return Vec::new();
    };
    parse_stream_json_value(&value)
}

fn parse_stream_json_value(value: &Value) -> Vec<ClaudeStreamEvent> {
    let Some(kind) = value.get("type").and_then(|t| t.as_str()) else {
        return Vec::new();
    };
    match kind {
        "system" => {
            let subtype = value.get("subtype").and_then(|v| v.as_str()).unwrap_or("");
            if matches!(
                subtype,
                "task_started" | "task_updated" | "task_notification" | "task_progress"
            ) {
                vec![ClaudeStreamEvent::TaskFrame {
                    subtype: subtype.to_string(),
                    frame: value.clone(),
                }]
            } else {
                vec![ClaudeStreamEvent::System {
                    // Over-cap reads as absent (stream capture
                    // has no error channel): never retained as
                    // the resume id or persisted.
                    session_id: value
                        .get("session_id")
                        .and_then(|v| v.as_str())
                        .filter(|id| agents_core::provider_id_within_cap(id))
                        .map(str::to_string),
                }]
            }
        }
        "assistant" | "user" => {
            let mut events = parse_message_blocks(value, kind == "user");
            if let Some(parent) = value
                .get("parent_tool_use_id")
                .and_then(|v| v.as_str())
                .filter(|p| !p.is_empty())
            {
                events.insert(
                    0,
                    ClaudeStreamEvent::TaskFrame {
                        subtype: "sidechain".to_string(),
                        frame: serde_json::json!({ "parent_tool_use_id": parent }),
                    },
                );
            }
            events
        }
        "result" => vec![ClaudeStreamEvent::TurnResult {
            session_id: value
                .get("session_id")
                .and_then(|v| v.as_str())
                .filter(|id| agents_core::provider_id_within_cap(id))
                .map(str::to_string),
            text: value
                .get("result")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            is_error: value
                .get("is_error")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            num_turns: value.get("num_turns").and_then(|v| v.as_u64()),
            total_cost_usd: value.get("total_cost_usd").and_then(|v| v.as_f64()),
            usage: parse_usage(value),
            permission_denials: parse_permission_denials(value),
        }],
        "stream_event" => parse_partial_event(value),
        _ => Vec::new(),
    }
}

/// `result.usage` (`input_tokens`, `cache_read_input_tokens`,
/// `cache_creation_input_tokens`, `output_tokens`) plus
/// `total_cost_usd` into core usage. Cached input counts both
/// cache reads and creations, matching the Codex mapping.
fn parse_usage(value: &Value) -> Option<AgentUsage> {
    let usage = value.get("usage")?;
    let get = |k: &str| usage.get(k).and_then(|v| v.as_u64());
    let cached = match (
        get("cache_read_input_tokens"),
        get("cache_creation_input_tokens"),
    ) {
        (None, None) => None,
        // Saturating: provider-reported counts near u64::MAX
        // must not overflow-panic (debug) or wrap to a small
        // cached count (release).
        (a, b) => Some(a.unwrap_or(0).saturating_add(b.unwrap_or(0))),
    };
    Some(AgentUsage {
        input_tokens: get("input_tokens"),
        cached_input_tokens: cached,
        output_tokens: get("output_tokens"),
        total_cost_usd: value.get("total_cost_usd").and_then(|v| v.as_f64()),
        context_window_max_tokens: None,
        context_window_used_tokens: None,
    })
}

fn parse_message_blocks(value: &Value, user: bool) -> Vec<ClaudeStreamEvent> {
    let mut out = Vec::new();
    let Some(blocks) = value
        .get("message")
        .and_then(|m| m.get("content"))
        .and_then(|c| c.as_array())
    else {
        return out;
    };
    for block in blocks {
        let Some(block_type) = block.get("type").and_then(|t| t.as_str()) else {
            continue;
        };
        match block_type {
            // User text blocks are prompt echoes (interactive
            // interrupt emits one); only tool results are events.
            "text" if user => {}
            "text" => {
                if let Some(text) = block.get("text").and_then(|t| t.as_str()) {
                    out.push(ClaudeStreamEvent::AssistantText {
                        text: text.to_string(),
                    });
                }
            }
            "thinking" => {
                if let Some(text) = block.get("thinking").and_then(|t| t.as_str()) {
                    if !text.is_empty() {
                        out.push(ClaudeStreamEvent::Thinking {
                            text: text.to_string(),
                        });
                    }
                }
            }
            "tool_use" => {
                let id = block
                    .get("id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let name = block
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("tool")
                    .to_string();
                out.push(ClaudeStreamEvent::ToolUse {
                    id,
                    name,
                    input: block.get("input").cloned().unwrap_or(Value::Null),
                });
            }
            "tool_result" => {
                let tool_use_id = block
                    .get("tool_use_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                out.push(ClaudeStreamEvent::ToolResult {
                    tool_use_id,
                    content: block.get("content").cloned().unwrap_or(Value::Null),
                    is_error: block
                        .get("is_error")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false),
                });
            }
            _ => {}
        }
    }
    out
}

fn parse_partial_event(value: &Value) -> Vec<ClaudeStreamEvent> {
    let event = value.get("event");
    if event.and_then(|e| e.get("type")).and_then(|t| t.as_str()) != Some("content_block_delta") {
        return Vec::new();
    }
    let delta = event.and_then(|e| e.get("delta"));
    if delta.and_then(|d| d.get("type")).and_then(|t| t.as_str()) != Some("text_delta") {
        return Vec::new();
    }
    match delta.and_then(|d| d.get("text")).and_then(|t| t.as_str()) {
        Some(text) => vec![ClaudeStreamEvent::PartialAssistantText {
            text: text.to_string(),
        }],
        None => Vec::new(),
    }
}

/// Argv for a Claude print-mode run (without the prompt, which is appended
/// last). `resume_session_id` adds `--resume <id>`.
pub fn print_args(
    resume_session_id: Option<&str>,
    model: Option<&str>,
    mode: Option<&str>,
) -> Vec<String> {
    print_args_with_options(resume_session_id, model, mode, None)
}

/// Claude `--effort` levels: the only thinking ids this
/// driver can deliver (same set `providerOptions.effort`
/// validation accepts, common.rs). A catalog may declare
/// other ids for a custom model; selecting one rejects
/// explicitly instead of passing an unknown level to argv.
pub const CLAUDE_EFFORT_LEVELS: &[&str] = &["low", "medium", "high", "xhigh", "max"];

/// Reject a thinking id outside [`CLAUDE_EFFORT_LEVELS`].
pub fn validate_claude_thinking(provider: &str, thinking: Option<&str>) -> Result<()> {
    match thinking {
        Some(id) if !id.trim().is_empty() && !CLAUDE_EFFORT_LEVELS.contains(&id) => {
            Err(AgentsError::InvalidConfig(format!(
                "thinkingOptionId '{}' is not supported by provider '{provider}' \
                 (Claude --effort levels: {})",
                agents_core::provider::bound_echo_key(id),
                CLAUDE_EFFORT_LEVELS.join(", ")
            )))
        }
        _ => Ok(()),
    }
}

/// Effective `--effort` value: explicit
/// `providerOptions.effort` wins (the provider-option
/// override pattern mode presets already follow), then the
/// `thinkingOptionId` selection, then `ultracode: true`
/// raising to `xhigh` (legacy thinking-option conversion).
pub fn claude_effective_effort(
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    thinking_option_id: Option<&str>,
) -> Option<String> {
    use crate::common::option_value;
    option_value(options, "effort")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| {
            thinking_option_id
                .filter(|id| !id.trim().is_empty())
                .map(str::to_string)
        })
        .or_else(|| {
            (option_value(options, "ultracode") == Some(&serde_json::Value::Bool(true)))
                .then(|| "xhigh".to_string())
        })
}

/// Launch argv from `providerOptions` (docs/custom-providers.md):
/// `effort` -> `--effort` (`ultracode: true` raises effort to
/// `xhigh` when no explicit effort is set, matching the legacy
/// thinking-option conversion), `permissionMode` ->
/// `--permission-mode` (overrides the mode preset),
/// `allowedTools`/`disallowedTools` -> comma-joined tool lists,
/// `maxTurns` -> `--max-turns`, `appendSystemPrompt` ->
/// `--append-system-prompt`, `settings` -> `--settings` (object
/// serialized, string passed through). `null` means unset.
/// Assumes validation already ran; ill-typed values are skipped
/// here because creation rejects them first.
pub fn claude_option_args(
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
) -> Vec<String> {
    claude_option_args_with_system_prompt(options, None)
}

/// [`claude_option_args`] plus the composed session system
/// prompt: one `--append-system-prompt` carrying the composed
/// prompt first and the `appendSystemPrompt` option after it
/// (blank-line separated), so `systemPrompt` /
/// `daemon.appendSystemPrompt` and the provider option merge
/// instead of one replacing the other.
pub fn claude_option_args_with_system_prompt(
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    system_prompt: Option<&str>,
) -> Vec<String> {
    claude_option_args_with_thinking(options, system_prompt, None)
}

/// [`claude_option_args_with_system_prompt`] plus the
/// thinking selection riding `--effort` (precedence:
/// [`claude_effective_effort`]).
pub fn claude_option_args_with_thinking(
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    system_prompt: Option<&str>,
    thinking_option_id: Option<&str>,
) -> Vec<String> {
    use crate::common::option_value;
    let mut args = Vec::new();
    let effort = claude_effective_effort(options, thinking_option_id);
    if let Some(effort) = effort {
        args.extend(["--effort".to_string(), effort]);
    }
    for (key, flag) in [
        ("allowedTools", "--allowedTools"),
        ("disallowedTools", "--disallowedTools"),
    ] {
        if let Some(tools) = option_value(options, key).and_then(|v| v.as_array()) {
            let joined = tools
                .iter()
                .filter_map(|tool| tool.as_str())
                .collect::<Vec<_>>()
                .join(",");
            if !joined.is_empty() {
                args.extend([flag.to_string(), joined]);
            }
        }
    }
    if let Some(max_turns) = option_value(options, "maxTurns").and_then(|v| v.as_u64()) {
        args.extend(["--max-turns".to_string(), max_turns.to_string()]);
    }
    if let Some(prompt) = crate::common::merge_system_prompt(
        system_prompt,
        option_value(options, "appendSystemPrompt").and_then(|v| v.as_str()),
    ) {
        args.extend(["--append-system-prompt".to_string(), prompt]);
    }
    if let Some(settings) = option_value(options, "settings") {
        let text = match settings {
            serde_json::Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        args.extend(["--settings".to_string(), text]);
    }
    args
}

pub fn print_args_with_options(
    resume_session_id: Option<&str>,
    model: Option<&str>,
    mode: Option<&str>,
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
) -> Vec<String> {
    print_args_with_system_prompt(resume_session_id, model, mode, options, None)
}

/// [`print_args_with_options`] carrying the composed session
/// system prompt into `--append-system-prompt` (merged with
/// the `appendSystemPrompt` option).
pub fn print_args_with_system_prompt(
    resume_session_id: Option<&str>,
    model: Option<&str>,
    mode: Option<&str>,
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    system_prompt: Option<&str>,
) -> Vec<String> {
    print_args_with_thinking(resume_session_id, model, mode, options, system_prompt, None)
}

/// [`print_args_with_system_prompt`] plus the thinking
/// selection riding `--effort`.
pub fn print_args_with_thinking(
    resume_session_id: Option<&str>,
    model: Option<&str>,
    mode: Option<&str>,
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    system_prompt: Option<&str>,
    thinking_option_id: Option<&str>,
) -> Vec<String> {
    let mut args = vec![
        "--print".to_string(),
        "--output-format".to_string(),
        "stream-json".to_string(),
        "--verbose".to_string(),
    ];
    if let Some(model) = model {
        args.push("--model".to_string());
        args.push(model.to_string());
    }
    // An explicit permissionMode option overrides the mode preset.
    let permission_mode = crate::common::option_value(options, "permissionMode")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| match mode {
            Some(mode @ ("plan" | "acceptEdits" | "bypassPermissions")) => Some(mode.to_string()),
            _ => None,
        });
    if let Some(permission_mode) = permission_mode {
        args.extend(["--permission-mode".into(), permission_mode]);
    }
    args.extend(claude_option_args_with_thinking(
        options,
        system_prompt,
        thinking_option_id,
    ));
    if let Some(id) = resume_session_id {
        args.push("--resume".to_string());
        args.push(id.to_string());
    }
    args
}

/// Feeds stream-json lines into core stream events, accumulating the final
/// text and capturing the provider session id for resume.
/// Session-scoped Claude task declaration table
/// (docs/agent-lifecycle.md "Claude provider subagents"): task
/// ids outlive turns, undeclared tasks get no descriptor, and
/// background shells are background work, not track rows.
#[derive(Debug, Clone, Default)]
pub struct ClaudeTaskState {
    /// task_id -> descriptor fields.
    tasks: std::collections::HashMap<String, TaskInfo>,
    /// tool_use_id -> task_id (routing aliases, incl. resumes).
    aliases: std::collections::HashMap<String, String>,
    /// tool_use_id of a launching sidechain tool -> owner task_id.
    owners: std::collections::HashMap<String, String>,
}

#[derive(Debug, Clone)]
struct TaskInfo {
    title: String,
    description: String,
    status: String,
    tool_call_id: Option<String>,
    parent_subagent_id: Option<String>,
    backgrounded: bool,
    track: bool,
}

/// Caps for the session-scoped task tables: a provider (or a
/// prompt-injected stream) declaring tasks forever otherwise
/// grows them without bound for the session's life, and every
/// task frame rebuilds the background-work list over all of
/// them (quadratic). Terminal tasks prune first; past the cap
/// with everything running, new declarations are refused
/// (undeclared tasks already get no descriptor).
const MAX_CLAUDE_TASKS: usize = 512;
const MAX_CLAUDE_TASK_ALIASES: usize = 1024;
const MAX_TASK_ID_BYTES: usize = 256;
const MAX_TASK_TEXT_BYTES: usize = 4096;

fn truncate_task_text(text: &str, cap: usize) -> String {
    if text.len() <= cap {
        return text.to_string();
    }
    let mut end = cap;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

impl ClaudeTaskState {
    /// Any declared task still running (background wakeup /
    /// idle-collection veto).
    pub fn has_running(&self) -> bool {
        self.tasks.values().any(|t| t.status == "running")
    }

    /// Make room for one new task: prune terminal tasks (and
    /// aliases/owners pointing at them). False when the cap is
    /// full of running tasks.
    fn admit_task(&mut self) -> bool {
        if self.tasks.len() < MAX_CLAUDE_TASKS {
            return true;
        }
        self.tasks.retain(|_, t| t.status == "running");
        let live = &self.tasks;
        self.aliases.retain(|_, task| live.contains_key(task));
        self.owners.retain(|_, task| live.contains_key(task));
        self.tasks.len() < MAX_CLAUDE_TASKS
    }

    fn insert_alias(&mut self, tool: String, task: String) {
        if tool.len() > MAX_TASK_ID_BYTES {
            return;
        }
        if !self.aliases.contains_key(&tool) && self.aliases.len() >= MAX_CLAUDE_TASK_ALIASES {
            let live = &self.tasks;
            self.aliases.retain(|_, t| live.contains_key(t));
            if self.aliases.len() >= MAX_CLAUDE_TASK_ALIASES {
                return;
            }
        }
        self.aliases.insert(tool, task);
    }

    fn insert_owner(&mut self, tool: String, task: String) {
        if tool.len() > MAX_TASK_ID_BYTES {
            return;
        }
        if !self.owners.contains_key(&tool) && self.owners.len() >= MAX_CLAUDE_TASK_ALIASES {
            let live = &self.tasks;
            self.owners.retain(|_, t| live.contains_key(t));
            if self.owners.len() >= MAX_CLAUDE_TASK_ALIASES {
                return;
            }
        }
        self.owners.insert(tool, task);
    }
}

pub struct ClaudeLineMapper {
    session_id: Option<String>,
    final_text: String,
    usage: Option<AgentUsage>,
    is_error: bool,
    error_text: Option<String>,
    permission_denials: Vec<String>,
    /// A tool result succeeded this turn: the agent got work
    /// done (possibly recovering from a denial via an allowed
    /// tool), so denials alone do not fail the turn.
    saw_successful_tool_result: bool,
    saw_result: bool,
    result_num_turns: Option<u64>,
    saw_unfinished_at_resume: bool,
    tasks: ClaudeTaskState,
    /// Malformed stream-json lines this mapper has seen
    /// (unparseable or not a JSON object). Counted with a
    /// consecutive threshold like the other transports:
    /// below it lines are discarded as banner noise, at it
    /// the turn fails instead of discarding a flood forever.
    malformed: crate::common::MalformedLineTracker,
}

impl ClaudeLineMapper {
    pub fn new(resume_session_id: Option<String>) -> Self {
        ClaudeLineMapper {
            session_id: resume_session_id,
            final_text: String::new(),
            usage: None,
            is_error: false,
            error_text: None,
            permission_denials: Vec::new(),
            saw_successful_tool_result: false,
            saw_result: false,
            result_num_turns: None,
            saw_unfinished_at_resume: false,
            tasks: ClaudeTaskState::default(),
            malformed: crate::common::MalformedLineTracker::default(),
        }
    }

    /// Seed the session-scoped task table (interactive session
    /// carries it across turns).
    pub fn with_task_state(mut self, tasks: ClaudeTaskState) -> Self {
        self.tasks = tasks;
        self
    }

    pub fn task_state(&self) -> ClaudeTaskState {
        self.tasks.clone()
    }

    pub fn has_running_tasks(&self) -> bool {
        self.tasks.has_running()
    }

    pub fn saw_result(&self) -> bool {
        self.saw_result
    }

    /// The malformed-line threshold tripped: callers fail
    /// the turn (and kill/respawn the child) instead of
    /// discarding further lines.
    pub fn malformed_exceeded(&self) -> bool {
        self.malformed.exceeded()
    }

    pub fn malformed_total(&self) -> u64 {
        self.malformed.total()
    }

    pub fn malformed_error(&self) -> Option<String> {
        self.malformed_exceeded().then(|| {
            format!(
                "Claude emitted {} consecutive malformed stream-json lines ({} total); treating the provider process as broken",
                crate::common::MAX_CONSECUTIVE_MALFORMED_LINES,
                self.malformed.total()
            )
        })
    }

    /// Clear per-turn accumulation for a queued steer turn in the
    /// same process; session id and usage carry over.
    pub fn reset_turn(&mut self) {
        self.final_text.clear();
        self.is_error = false;
        self.error_text = None;
        self.permission_denials.clear();
        self.saw_successful_tool_result = false;
        self.saw_result = false;
        self.result_num_turns = None;
        self.saw_unfinished_at_resume = false;
    }

    /// The segment ended in a `result` for a turn that never
    /// ran: resuming a session whose background tasks were
    /// still pending at crash/restart makes Claude emit
    /// `task_notification` (`unfinished_at_resume`) frames, an
    /// init, then a success `result` with `num_turns: 0`, zero
    /// usage and empty (or replayed previous) text before it
    /// processes the queued user prompt (proven real
    /// 2026-12-16, kill -9 daemon with a background shell
    /// pending). Counting that result as the new prompt's
    /// settles it empty with 0 tokens and leaves its real
    /// answer to be consumed by the next prompt, lagging every
    /// later turn by one. Error results stay terminal: a turn
    /// that failed before running must not hang waiting for a
    /// second result. A non-empty `num_turns: 0` result with
    /// no unfinished-at-resume notification is a local-command
    /// style answer and also stays terminal.
    pub fn saw_stale_result(&self) -> bool {
        self.saw_result
            && !self.is_error
            && self.result_num_turns == Some(0)
            && (self.final_text.is_empty() || self.saw_unfinished_at_resume)
    }

    /// Drop a stale/backlog segment: like `reset_turn`, plus
    /// its usage, which describes the discarded segment and
    /// must not be reported as this prompt's.
    pub fn discard_stale_result(&mut self) {
        self.reset_turn();
        self.usage = None;
    }

    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    pub fn final_text(&self) -> &str {
        &self.final_text
    }

    pub fn usage(&self) -> Option<AgentUsage> {
        self.usage.clone()
    }

    /// The terminal `result` said `is_error` (exit status can
    /// still be 0); the caller fails the turn with this text.
    pub fn error(&self) -> Option<&str> {
        if self.is_error {
            Some(self.error_text.as_deref().unwrap_or("claude result error"))
        } else {
            None
        }
    }

    /// Permission-blocked surface: tools Claude denied this
    /// turn. Denials with no successful tool result mean the
    /// turn did not do what was asked even when the result
    /// claims success; callers fail the turn with this instead
    /// of reporting fake success. A successful tool result
    /// this turn means the agent recovered through an allowed
    /// tool (dogfood loop 35: Bash denied, the edit then landed
    /// via Write) — that turn succeeded and must not be failed
    /// over the earlier denial.
    pub fn permission_blocked_error(&self) -> Option<String> {
        if self.permission_denials.is_empty() || self.saw_successful_tool_result {
            None
        } else {
            Some(format!(
                "permission blocked: Claude denied tool use ({}) — rerun with a mode/permissionMode that allows it, or grant the tool via allowedTools",
                self.permission_denials.join(", ")
            ))
        }
    }

    /// Map one stdout line to core events.
    pub fn feed(&mut self, line: &str, provider: &str, turn_id: &str) -> Vec<AgentStreamEvent> {
        let mut out = Vec::new();
        // Parse once here (not via parse_stream_json_line) so
        // malformed lines are counted: unparseable or
        // non-object lines are banner noise below the
        // consecutive threshold and a broken provider at it.
        // Empty lines count as neither. Valid JSON with an
        // unknown/absent type stays tolerated (forward
        // compatibility) and resets the streak.
        if line.trim().is_empty() {
            return out;
        }
        let events = match serde_json::from_str::<Value>(line) {
            Ok(value) if value.is_object() => {
                self.malformed.record_valid();
                parse_stream_json_value(&value)
            }
            _ => {
                self.malformed.record_malformed(provider);
                Vec::new()
            }
        };
        // Sidechain owner for this line's blocks, when the frame
        // carries parent_tool_use_id naming a declared task.
        let mut sidechain_task: Option<Option<String>> = None;
        for event in events {
            if let ClaudeStreamEvent::TaskFrame { subtype, frame } = &event {
                if subtype == "sidechain" {
                    let parent = frame["parent_tool_use_id"].as_str().unwrap_or("");
                    sidechain_task = Some(self.tasks.aliases.get(parent).cloned());
                    continue;
                }
            }
            // Sidechain blocks belong to the child timeline, never
            // the parent's final text; undeclared sidechains drop.
            if let Some(owner) = &sidechain_task {
                if let Some(task_id) = owner {
                    if let Some(item) = sidechain_item(&event, turn_id) {
                        out.push(AgentStreamEvent::ProviderSubagent {
                            provider: provider.to_string(),
                            event: serde_json::json!({
                                "kind": "timeline",
                                "subagentId": task_id,
                                "item": item,
                            }),
                        });
                    }
                    // A sidechain tool launch owns nested tasks.
                    if let ClaudeStreamEvent::ToolUse { id, .. } = &event {
                        self.tasks.insert_owner(id.clone(), task_id.clone());
                    }
                }
                continue;
            }
            match event {
                ClaudeStreamEvent::TaskFrame { subtype, frame } => {
                    out.extend(self.feed_task_frame(&subtype, &frame, provider));
                }
                ClaudeStreamEvent::System { session_id } => {
                    if session_id.is_some() {
                        self.session_id = session_id;
                    }
                }
                ClaudeStreamEvent::AssistantText { text }
                | ClaudeStreamEvent::PartialAssistantText { text } => {
                    agents_core::push_bounded_final_text(&mut self.final_text, &text);
                    out.push(timeline_event(
                        provider,
                        turn_id,
                        TimelineKind::AssistantMessage {
                            message_id: format!("{turn_id}-msg"),
                            text,
                        },
                    ));
                }
                ClaudeStreamEvent::Thinking { text } => {
                    out.push(timeline_event(
                        provider,
                        turn_id,
                        TimelineKind::Reasoning { text },
                    ));
                }
                ClaudeStreamEvent::ToolUse { id, name, input } => {
                    out.push(timeline_event(
                        provider,
                        turn_id,
                        TimelineKind::ToolCall {
                            call_id: id,
                            name,
                            input: Some(input),
                            status: Some("running".to_string()),
                            error: None,
                        },
                    ));
                }
                ClaudeStreamEvent::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                } => {
                    if !is_error {
                        self.saw_successful_tool_result = true;
                    }
                    out.push(timeline_event(
                        provider,
                        turn_id,
                        TimelineKind::ToolResult {
                            call_id: tool_use_id,
                            output: Some(content),
                            status: Some(if is_error {
                                "error".to_string()
                            } else {
                                "completed".to_string()
                            }),
                        },
                    ));
                }
                ClaudeStreamEvent::TurnResult {
                    session_id,
                    text,
                    is_error,
                    num_turns,
                    usage,
                    permission_denials,
                    ..
                } => {
                    self.permission_denials = permission_denials;
                    self.saw_result = true;
                    self.result_num_turns = num_turns;
                    if session_id.is_some() {
                        self.session_id = session_id;
                    }
                    if usage.is_some() {
                        self.usage = usage;
                    }
                    self.is_error = is_error;
                    if is_error {
                        self.error_text = text.clone();
                    }
                    // The result event carries the complete final answer;
                    // it supersedes the accumulated deltas.
                    if let Some(text) = text {
                        self.final_text = agents_core::bounded_final_text(text);
                    }
                }
            }
        }
        out
    }

    fn descriptor_event(&self, provider: &str, task_id: &str) -> Option<AgentStreamEvent> {
        let info = self.tasks.tasks.get(task_id)?;
        if !info.track {
            return None;
        }
        Some(AgentStreamEvent::ProviderSubagent {
            provider: provider.to_string(),
            event: serde_json::json!({
                "kind": "descriptor",
                "descriptor": {
                    "id": task_id,
                    "parentSubagentId": info.parent_subagent_id,
                    "provider": provider,
                    "title": info.title,
                    "description": info.description,
                    "status": info.status,
                    "toolCallId": info.tool_call_id,
                },
            }),
        })
    }

    fn background_event(&self, provider: &str) -> AgentStreamEvent {
        let items: Vec<serde_json::Value> = self
            .tasks
            .tasks
            .iter()
            .filter(|(_, t)| t.status == "running" && (t.backgrounded || !t.track))
            .map(|(id, t)| {
                serde_json::json!({
                    "id": format!("provider:{id}"),
                    "kind": if t.track { "subagent" } else { "shell" },
                    "description": t.description,
                    "canStop": false,
                })
            })
            .collect();
        AgentStreamEvent::BackgroundWork {
            provider: provider.to_string(),
            items: Some(items),
        }
    }

    fn feed_task_frame(
        &mut self,
        subtype: &str,
        frame: &Value,
        provider: &str,
    ) -> Vec<AgentStreamEvent> {
        let mut out = Vec::new();
        if frame.get("reason").and_then(|v| v.as_str()) == Some("unfinished_at_resume") {
            self.saw_unfinished_at_resume = true;
        }
        let task_id = frame
            .get("task_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if task_id.is_empty() || task_id.len() > MAX_TASK_ID_BYTES {
            return out;
        }
        match subtype {
            "task_started" => {
                let task_type = frame
                    .get("task_type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("local_agent");
                let skip = frame
                    .get("skip_transcript")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                if skip {
                    return out;
                }
                // Cap like the alias/owner keys: an oversize id
                // is not retained in TaskInfo (or re-emitted in
                // every descriptor) just because the alias
                // insert refused it.
                let tool_use_id = frame
                    .get("tool_use_id")
                    .and_then(|v| v.as_str())
                    .filter(|id| id.len() <= MAX_TASK_ID_BYTES)
                    .map(str::to_string);
                // Resumed task re-announced: alias the new tool id
                // to the existing descriptor, keep the first.
                if self.tasks.tasks.contains_key(&task_id) {
                    if let Some(tool) = &tool_use_id {
                        self.tasks.insert_alias(tool.clone(), task_id.clone());
                    }
                    if let Some(info) = self.tasks.tasks.get_mut(&task_id) {
                        info.status = "running".to_string();
                        info.backgrounded = true;
                    }
                } else {
                    if !self.tasks.admit_task() {
                        return out;
                    }
                    let description = truncate_task_text(
                        frame
                            .get("description")
                            .and_then(|v| v.as_str())
                            .unwrap_or(""),
                        MAX_TASK_TEXT_BYTES,
                    );
                    let track = matches!(task_type, "local_agent" | "local_workflow");
                    let title = if task_type == "local_workflow" {
                        "Workflow".to_string()
                    } else if description.is_empty() {
                        "Subagent".to_string()
                    } else {
                        description.clone()
                    };
                    let parent_subagent_id = tool_use_id
                        .as_ref()
                        .and_then(|tool| self.tasks.owners.get(tool).cloned());
                    if let Some(tool) = &tool_use_id {
                        self.tasks.insert_alias(tool.clone(), task_id.clone());
                    }
                    self.tasks.tasks.insert(
                        task_id.clone(),
                        TaskInfo {
                            title,
                            description,
                            status: "running".to_string(),
                            tool_call_id: tool_use_id,
                            parent_subagent_id,
                            backgrounded: frame
                                .get("is_backgrounded")
                                .and_then(|v| v.as_bool())
                                .unwrap_or(false),
                            track,
                        },
                    );
                }
                if let Some(event) = self.descriptor_event(provider, &task_id) {
                    out.push(event);
                }
                out.push(self.background_event(provider));
            }
            "task_updated" | "task_progress" => {
                // Undeclared tasks get no descriptor by any route.
                if !self.tasks.tasks.contains_key(&task_id) {
                    return out;
                }
                let patch = frame.get("patch").unwrap_or(frame);
                if let Some(info) = self.tasks.tasks.get_mut(&task_id) {
                    if let Some(status) = patch.get("status").and_then(|v| v.as_str()) {
                        info.status = normalize_task_status(status);
                    }
                    if let Some(bg) = patch.get("is_backgrounded").and_then(|v| v.as_bool()) {
                        info.backgrounded = bg;
                    }
                    if let Some(desc) = frame.get("description").and_then(|v| v.as_str()) {
                        if !desc.is_empty() {
                            info.description = truncate_task_text(desc, MAX_TASK_TEXT_BYTES);
                        }
                    }
                }
                if let Some(event) = self.descriptor_event(provider, &task_id) {
                    out.push(event);
                }
                out.push(self.background_event(provider));
            }
            "task_notification" => {
                if !self.tasks.tasks.contains_key(&task_id) {
                    return out;
                }
                let status = frame
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or("completed");
                if let Some(info) = self.tasks.tasks.get_mut(&task_id) {
                    info.status = normalize_task_status(status);
                    if let Some(summary) = frame.get("summary").and_then(|v| v.as_str()) {
                        if !summary.is_empty() && info.title == "Workflow" {
                            info.description = truncate_task_text(summary, MAX_TASK_TEXT_BYTES);
                        }
                    }
                }
                if let Some(event) = self.descriptor_event(provider, &task_id) {
                    out.push(event);
                }
                out.push(self.background_event(provider));
            }
            _ => {}
        }
        out
    }
}

fn normalize_task_status(status: &str) -> String {
    match status {
        "completed" | "complete" | "succeeded" | "success" => "completed",
        "failed" | "error" => "failed",
        "cancelled" | "canceled" | "stopped" | "killed" => "canceled",
        _ => "running",
    }
    .to_string()
}

/// One sidechain block as a child-timeline item value.
fn sidechain_item(event: &ClaudeStreamEvent, turn_id: &str) -> Option<serde_json::Value> {
    match event {
        ClaudeStreamEvent::AssistantText { text } => Some(serde_json::json!({
            "kind": "assistant_message",
            "messageId": format!("{turn_id}-child-msg"),
            "text": text,
        })),
        ClaudeStreamEvent::ToolUse { id, name, input } => Some(serde_json::json!({
            "kind": "tool_call", "callId": id, "name": name, "input": input,
            "status": "running",
        })),
        ClaudeStreamEvent::ToolResult {
            tool_use_id,
            content,
            is_error,
        } => Some(serde_json::json!({
            "kind": "tool_result", "callId": tool_use_id, "output": content,
            "status": if *is_error { "error" } else { "completed" },
        })),
        _ => None,
    }
}

fn timeline_event(provider: &str, turn_id: &str, kind: TimelineKind) -> AgentStreamEvent {
    crate::common::timeline_event(provider, turn_id, kind)
}

/// Argv for a persistent interactive Claude session: print mode with
/// stream-json in both directions. Proven real 2026-12-13 against
/// Claude Code 2.1.346 + custom Anthropic-compatible endpoint, model
/// `xxx`: multi-turn in one process, codeword recall, steer queued
/// as the next turn, `control_request` interrupt (terminal result
/// `is_error`, session stays alive), `--resume` in a new process.
pub fn interactive_args(
    resume_session_id: Option<&str>,
    model: Option<&str>,
    mode: Option<&str>,
) -> Vec<String> {
    interactive_args_with_options(resume_session_id, model, mode, None)
}

pub fn interactive_args_with_options(
    resume_session_id: Option<&str>,
    model: Option<&str>,
    mode: Option<&str>,
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
) -> Vec<String> {
    interactive_args_with_system_prompt(resume_session_id, model, mode, options, None)
}

/// [`interactive_args_with_options`] carrying the composed
/// session system prompt (see
/// [`print_args_with_system_prompt`]).
pub fn interactive_args_with_system_prompt(
    resume_session_id: Option<&str>,
    model: Option<&str>,
    mode: Option<&str>,
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    system_prompt: Option<&str>,
) -> Vec<String> {
    interactive_args_with_thinking(resume_session_id, model, mode, options, system_prompt, None)
}

/// [`interactive_args_with_system_prompt`] plus the thinking
/// selection riding `--effort` on every (re)spawn.
pub fn interactive_args_with_thinking(
    resume_session_id: Option<&str>,
    model: Option<&str>,
    mode: Option<&str>,
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    system_prompt: Option<&str>,
    thinking_option_id: Option<&str>,
) -> Vec<String> {
    let mut args = print_args_with_thinking(
        resume_session_id,
        model,
        mode,
        options,
        system_prompt,
        thinking_option_id,
    );
    args.extend(["--input-format".to_string(), "stream-json".to_string()]);
    args
}

use agents_core::parse_budget::{ParseBudget, ParseGuard};
use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentModelDefinition, AgentPermissionRequest,
    AgentPermissionResponse, AgentRunResult, AgentSession, AgentSessionConfig, ProviderCatalog,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::BufReader;
use tokio::process::{Child, ChildStdin, Command};

fn claude_caps() -> &'static AgentCapabilityFlags {
    static CAPS: std::sync::OnceLock<AgentCapabilityFlags> = std::sync::OnceLock::new();
    CAPS.get_or_init(|| AgentCapabilityFlags {
        supports_session_persistence: true,
        // set_mode is real: mode is launch argv, so a live
        // session respawns with --resume and the new mode on
        // the next turn (ClaudeSession::set_mode).
        supports_dynamic_modes: true,
        supports_reasoning_stream: true,
        // Composed system prompt rides --append-system-prompt
        // on every (re)spawn, merged with appendSystemPrompt.
        supports_system_prompt: Some(true),
        // Thinking selection rides `--effort` on every
        // (re)spawn; a live change respawns with --resume.
        supports_thinking_option: Some(true),
        // Known option set rides launch argv (claude_option_args);
        // unknown/ill-typed keys reject key-specific.
        supports_provider_options: Some(true),
        supports_rewind_conversation: Some(false),
        supports_fork_current: Some(false),
        // No file-restore rewind, session listing, or
        // native core-tools delivery is wired for any
        // built-in driver (rewind cuts conversation only;
        // core tools ride MCP injection): provable `false`,
        // not unknown (docs/providers.md).
        supports_rewind_files: Some(false),
        supports_rewind_both: Some(false),
        supports_session_listing: Some(false),
        supports_native_agents_tools: Some(false),
        ..Default::default()
    })
}

/// Interactive Claude Code client: one persistent
/// `--input-format stream-json` process per session.
/// How long an interrupted turn may take to produce its result
/// before the child is killed and respawned on the next turn
/// (Codex's interrupt drain uses the same scale). Without it a
/// wedged Claude that ignores the interrupt control request —
/// or never reads stdin — hangs the turn forever while the
/// orchestrator already reported the agent idle.
const DEFAULT_INTERRUPT_GRACE: std::time::Duration = std::time::Duration::from_secs(10);

/// After a turn result, how long to wait for a steered
/// follow-up turn to show activity before concluding Claude
/// folded the steer into the finished turn (or dropped it).
/// Real dogfood: a steer turn never settled (>207s) because
/// the run loop waited for one extra `result` per steer
/// forever. Any assistant/system/stream activity after the
/// result proves the queued turn started and clears the
/// deadline; silence past the grace settles the run with the
/// text already collected instead of hanging.
const DEFAULT_STEER_GRACE: std::time::Duration = std::time::Duration::from_secs(20);

/// Does this stream-json line prove a new turn started?
/// Assistant/stream frames and system init/task frames do;
/// control responses and results do not.
fn line_activity_starts_turn(line: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
        return false;
    };
    matches!(
        value.get("type").and_then(|v| v.as_str()),
        Some("assistant" | "stream_event" | "system" | "user")
    )
}

/// Does this line open a turn segment (as opposed to task
/// bookkeeping)? Used to tell a background-wakeup segment that
/// started before the prompt was sent from the prompt's own
/// segment: task notifications and init alone open no
/// segment (the next result is still the prompt's; a resume
/// reconcile segment is caught by its `num_turns: 0` result),
/// thinking/assistant/stream/tool-result frames do.
fn line_opens_turn_segment(line: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
        return false;
    };
    match value.get("type").and_then(|v| v.as_str()) {
        Some("assistant" | "stream_event" | "user") => true,
        Some("system") => matches!(
            value.get("subtype").and_then(|v| v.as_str()),
            Some("thinking_tokens")
        ),
        _ => false,
    }
}

pub struct ClaudeClient {
    interrupt_grace: std::time::Duration,
    steer_grace: std::time::Duration,
    /// Parse-expansion account for stdout lines (shared in
    /// production; tests inject a small one).
    parse_budget: Arc<ParseBudget>,
    /// Stdout line cap (100 MiB in production; tests shrink
    /// it so reader-death is reachable without a huge line).
    line_cap: usize,
    id: String,
    /// Resolved at construction; re-resolved while missing
    /// (installed since; bare-name misses negative-cached
    /// briefly) at is_available/create/resume.
    binary: crate::common::BinarySlot,
    binary_name: String,
    args: Vec<String>,
    env: HashMap<String, String>,
    models: Vec<AgentModelDefinition>,
    models_configured: bool,
    modes: Vec<AgentMode>,
}

impl ClaudeClient {
    pub fn from_spec(spec: crate::cli::ProviderSpec) -> Self {
        ClaudeClient {
            interrupt_grace: DEFAULT_INTERRUPT_GRACE,
            steer_grace: DEFAULT_STEER_GRACE,
            parse_budget: agents_core::parse_budget::shared_parse_budget(),
            line_cap: agents_core::line_reader::MAX_STDIO_LINE_BYTES,
            id: spec.id.to_string(),
            binary: crate::common::BinarySlot::new(
                crate::process::find_binary(&spec.binary),
                &spec.binary,
            ),
            binary_name: spec.binary.to_string(),
            args: spec.extra_args.clone(),
            env: spec.env.clone(),
            models: spec.models.clone(),
            models_configured: spec.models_configured,
            modes: if spec.modes.is_empty() {
                crate::cli::builtin_modes("claude")
            } else {
                spec.modes.clone()
            },
        }
    }

    pub fn with_command(binary: PathBuf, args: Vec<String>) -> Self {
        ClaudeClient {
            interrupt_grace: DEFAULT_INTERRUPT_GRACE,
            steer_grace: DEFAULT_STEER_GRACE,
            parse_budget: agents_core::parse_budget::shared_parse_budget(),
            line_cap: agents_core::line_reader::MAX_STDIO_LINE_BYTES,
            id: "claude".to_string(),
            binary_name: binary.to_string_lossy().to_string(),
            binary: crate::common::BinarySlot::resolved(binary),
            args,
            env: HashMap::new(),
            models: Vec::new(),
            models_configured: false,
            modes: crate::cli::builtin_modes("claude"),
        }
    }

    fn make_session(
        &self,
        config: &AgentSessionConfig,
        resume: Option<String>,
    ) -> Result<Arc<ClaudeSession>> {
        crate::common::validate_provider_options(
            "claude",
            &self.id,
            config.provider_options.as_ref(),
        )?;
        self.validate_system_prompt(config.system_prompt.as_deref())?;
        self.validate_mcp_servers(config.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            config.thinking_option_id.as_deref(),
            config.model.as_deref(),
            Some(&crate::common::models_catalog(&self.models)),
        )?;
        crate::common::validate_mode(&self.id, &self.modes, config.mode_id.as_deref())?;
        crate::common::validate_model_not_blank(&self.id, config.model.as_deref())?;
        let binary =
            crate::common::resolve_binary(&self.binary, &self.binary_name).ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "provider '{}' CLI binary '{}' not found on PATH",
                    self.id, self.binary_name
                ))
            })?;
        Ok(Arc::new(ClaudeSession {
            interrupt_grace: self.interrupt_grace,
            steer_grace: self.steer_grace,
            parse_budget: self.parse_budget.clone(),
            line_cap: self.line_cap,
            provider_id: self.id.clone(),
            binary,
            extra_args: self.args.clone(),
            env: self.env.clone(),
            modes: self.modes.clone(),
            cwd: config.cwd.clone(),
            mcp_servers: config.mcp_servers.clone(),
            provider_options: config.provider_options.clone(),
            system_prompt: config.system_prompt.clone(),
            thinking_option_id: Mutex::new(config.thinking_option_id.clone()),
            stdin: tokio::sync::Mutex::new(None),
            child: Arc::new(Mutex::new(None)),
            lines: Arc::new(Mutex::new(None)),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: AtomicBool::new(false),
            running: AtomicBool::new(false),
            respawn_needed: Arc::new(AtomicBool::new(false)),
            generation: Arc::new(AtomicU64::new(0)),
            write_poisoned_generation: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            writes_started: std::sync::atomic::AtomicUsize::new(0),
            reader_dead_generation: Arc::new(AtomicU64::new(0)),
            pending_steers: Arc::new(AtomicU64::new(0)),
            steer_gate: crate::common::SteerGate::new(),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(
                config
                    .model
                    .clone()
                    .or_else(|| crate::common::default_model(&self.models)),
            ),
            default_model: crate::common::default_model(&self.models),
            mode: Mutex::new(
                config
                    .mode_id
                    .clone()
                    .unwrap_or_else(|| "default".to_string()),
            ),
            session_id: Mutex::new(resume),
            task_state: Mutex::new(ClaudeTaskState::default()),
            mcp_config_file: Mutex::new(None),
            stderr_tail: Mutex::new(std::sync::Arc::new(Mutex::new(String::new()))),
        }))
    }
}

#[async_trait]
impl AgentClient for ClaudeClient {
    fn provider(&self) -> &str {
        &self.id
    }
    fn capabilities(&self) -> &AgentCapabilityFlags {
        claude_caps()
    }
    fn validate_provider_options(
        &self,
        options: Option<&HashMap<String, serde_json::Value>>,
    ) -> Result<()> {
        crate::common::validate_provider_options("claude", &self.id, options)
    }
    fn validate_set_mode(
        &self,
        mode_id: &str,
        options: Option<&HashMap<String, serde_json::Value>>,
    ) -> Result<()> {
        crate::common::validate_set_mode_overrides(&self.id, "claude", mode_id, options)
    }
    fn validate_mcp_servers(
        &self,
        servers: Option<&HashMap<String, agents_core::provider::McpServerConfig>>,
    ) -> Result<()> {
        // `--mcp-config` JSON carries every field, alwaysLoad
        // included (mcp_servers_claude_json).
        agents_core::provider::validate_mcp_servers_for_format(
            &self.id,
            agents_core::provider::McpServerFormat::Claude,
            servers,
        )
    }
    fn validate_thinking_option(
        &self,
        thinking_option_id: Option<&str>,
        model: Option<&str>,
        catalog: Option<&ProviderCatalog>,
    ) -> Result<()> {
        agents_core::provider::validate_thinking_option(
            &self.id,
            &self.capabilities_snapshot(),
            thinking_option_id,
        )?;
        if let Some(catalog) = catalog {
            agents_core::provider::validate_thinking_option_catalog(
                &self.id,
                catalog,
                model,
                thinking_option_id,
            )?;
        }
        validate_claude_thinking(&self.id, thinking_option_id)
    }
    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        Ok(self.make_session(config, None)?)
    }
    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        let id = crate::common::resume_handle_id(&self.id, Some("claude"), "Claude", handle, true)?;
        Ok(self.make_session(overrides, Some(id))?)
    }
    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        Ok(ProviderCatalog {
            // Static first-party + settings-discovered ids are
            // partial; only explicit user-configured models
            // (`agents.providers.<id>.models`) are complete.
            incomplete: Some(!self.models_configured),
            models: self.models.clone(),
            modes: self.modes.clone(),
            default_mode_id: Some("default".into()),
        })
    }
    async fn is_available(&self) -> bool {
        crate::common::resolve_binary(&self.binary, &self.binary_name).is_some()
    }
}

/// One stdout line with its parse-expansion charge: the
/// guard travels the lines channel and is held while the
/// turn loop parses the line (activity checks + mapper), so
/// queued backlog and the parse in flight are both charged.
struct ClaudeLine {
    text: String,
    _guard: ParseGuard,
}

pub struct ClaudeSession {
    interrupt_grace: std::time::Duration,
    steer_grace: std::time::Duration,
    parse_budget: Arc<ParseBudget>,
    line_cap: usize,
    /// Bounded stderr tail of the current child, shared with
    /// the drain task. Discarding it left process-death errors
    /// opaque ("ended mid-turn" with the real auth/CLI error
    /// only on stderr).
    stderr_tail: Mutex<std::sync::Arc<Mutex<String>>>,
    provider_id: String,
    binary: PathBuf,
    extra_args: Vec<String>,
    env: HashMap<String, String>,
    modes: Vec<AgentMode>,
    cwd: String,
    mcp_servers: Option<HashMap<String, agents_core::provider::McpServerConfig>>,
    /// Merged `providerOptions` from creation/resume, mapped to
    /// launch argv on every (re)spawn.
    provider_options: Option<HashMap<String, serde_json::Value>>,
    /// Composed system prompt from creation/resume, merged
    /// into `--append-system-prompt` on every (re)spawn.
    system_prompt: Option<String>,
    /// Thinking selection from creation/resume or a live
    /// `set_thinking_option`, riding `--effort` on every
    /// (re)spawn (explicit `effort` option wins).
    thinking_option_id: Mutex<Option<String>>,
    /// Stdin tagged with its spawn generation: a writer (or
    /// reader) from a superseded generation must never
    /// poison/kill the successor a respawn published while it
    /// was wedged (see `process::WriteGuard`).
    stdin: tokio::sync::Mutex<Option<(u64, ChildStdin)>>,
    /// Shared with the reader task and write guards, which
    /// kill the group on reader death / cancelled write
    /// without holding the session.
    child: Arc<Mutex<Option<Child>>>,
    lines: Arc<Mutex<Option<crate::transport_channel::ByteBoundedReceiver<ClaudeLine>>>>,
    cancelled: AtomicBool,
    interrupt_epoch: crate::common::InterruptEpoch,
    closed: AtomicBool,
    running: AtomicBool,
    respawn_needed: Arc<AtomicBool>,
    generation: Arc<AtomicU64>,
    /// Generation whose stdin a cancelled/failed write
    /// poisoned (0 = none; generations start at 1).
    write_poisoned_generation: Arc<AtomicU64>,
    /// Test-only count of writes started under the stdin
    /// lock, so abort-mid-write tests condition-wait on the
    /// writer actually being mid-frame (see `jsonrpc.rs`).
    #[cfg(test)]
    writes_started: std::sync::atomic::AtomicUsize,
    /// Generation whose stdout reader died (EOF / oversize /
    /// IO error / parse refusal / channel gone).
    reader_dead_generation: Arc<AtomicU64>,
    pending_steers: Arc<AtomicU64>,
    steer_gate: crate::common::SteerGate,
    turn_counter: AtomicU64,
    model: Mutex<Option<String>>,
    /// Catalog default a clear (`set_model(None)`) returns
    /// to, matching create/resume with no model; `None`
    /// means the CLI's own default (no `--model` argv).
    default_model: Option<String>,
    mode: Mutex<String>,
    session_id: Mutex<Option<String>>,
    task_state: Mutex<ClaudeTaskState>,
    mcp_config_file: Mutex<Option<crate::process::TempFileGuard>>,
}

/// Build the Claude child command. Inherited daemon/operator
/// secrets are stripped from the command itself: `launch_env`
/// only filters the map it returns, and keys absent from that map
/// would otherwise still be inherited from the parent process.
/// Explicitly configured env entries are applied after the strip,
/// so they still win.
fn spawn_command(
    binary: &std::path::Path,
    argv: &[String],
    cwd: &str,
    env: &HashMap<String, String>,
) -> Command {
    let mut cmd = Command::new(binary);
    cmd.args(argv)
        .current_dir(cwd)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    crate::process::strip_child_secret_env(&mut cmd);
    for (k, v) in env {
        cmd.env(k, v);
    }
    crate::process::configure_provider_child(&mut cmd);
    cmd
}

impl Drop for ClaudeSession {
    fn drop(&mut self) {
        // Session dropped without close (e.g. the run future
        // was aborted after a respawn published its
        // successor): dropping the child slot alone is
        // leader-only kill_on_drop and orphans grandchildren.
        crate::process::kill_child_slot(&self.child);
        // Taking the guard out removes the file on its drop.
        drop(
            self.mcp_config_file
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take(),
        );
    }
}

impl ClaudeSession {
    fn stderr_suffix(&self) -> String {
        let tail = self
            .stderr_tail
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        crate::process::stderr_suffix(&tail)
    }

    async fn ensure_process(&self) -> Result<()> {
        let stdin_generation = self
            .stdin
            .lock()
            .await
            .as_ref()
            .map(|(generation, _)| *generation);
        // Close may have landed while this waited on the
        // stdin lock (or before `run` claimed the turn):
        // never (re)spawn into a closed session. Rechecked
        // again before publish below, because close can also
        // land during the spawn itself and its kill only
        // reaches the child slot as it was then.
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                self.provider_id.clone(),
                "session is closed",
            ));
        }
        // Reader-dead / write-poisoned tags are checked here
        // as well as the respawn flag: the reader/writer sets
        // its tag before the flag/kill, and reusing the stream
        // in that window would sacrifice this turn to the
        // send_line refusal instead of respawning first.
        if let Some(generation) = stdin_generation.filter(|generation| {
            !self.respawn_needed.load(Ordering::SeqCst)
                && self.reader_dead_generation.load(Ordering::SeqCst) != *generation
                && self.write_poisoned_generation.load(Ordering::SeqCst) != *generation
        }) {
            let _ = generation;
            // Idle death: the child exited between turns
            // (crash, OOM kill, host suspend) while stdin/lines
            // still look usable. Reusing it sacrifices this
            // turn to a broken pipe / stdout EOF ("ended
            // mid-turn"); fall through and respawn with
            // --resume before the prompt is sent instead.
            let exited = match self.child.lock().unwrap().as_mut() {
                // No child (killed while a writer held the stdin
                // lock, so the slot could not be cleared): the
                // stdin slot is stale, respawn.
                None => true,
                Some(child) => matches!(child.try_wait(), Ok(Some(_))),
            };
            if !exited {
                return Ok(());
            }
        }
        self.kill_child().await;
        // A fresh process starts with an empty background-task
        // roster: tasks the dead/replaced child owned died with
        // it and will never report, so carrying their `running`
        // rows over would veto idle collection forever. The
        // resume reconcile frames (unfinished_at_resume) rebuild
        // whatever the new process still knows about.
        *self.task_state.lock().unwrap() = ClaudeTaskState::default();
        let resume = self.session_id.lock().unwrap().clone();
        let mut argv = interactive_args_with_thinking(
            resume.as_deref(),
            self.model.lock().unwrap().as_deref(),
            Some(&self.mode.lock().unwrap().clone()),
            self.provider_options.as_ref(),
            self.system_prompt.as_deref(),
            self.thinking_option_id.lock().unwrap().as_deref(),
        );
        argv.extend(self.extra_args.iter().cloned());
        // Local guard until the child slot publish below:
        // abort/spawn-error before then removes the 0600 MCP
        // config instead of leaving it in the session slot
        // until the next kill/ensure/drop. After publish the
        // session slot owns the guard (take/overwrite/drop
        // remove), matching the one-shot CLI path.
        let mut mcp_config_file = None;
        if let Some(servers) = &self.mcp_servers {
            if !servers.is_empty() {
                let json = agents_core::provider::mcp_servers_claude_json(servers);
                let path = crate::process::write_private_config_file(&json)
                    .map_err(|e| AgentsError::provider(self.provider_id.clone(), e.to_string()))?;
                argv.push("--mcp-config".to_string());
                argv.push(path.to_string_lossy().into_owned());
                mcp_config_file = Some(crate::process::TempFileGuard::new(path));
            }
        }
        let env = crate::process::launch_env(&self.env);
        let child = crate::process::spawn_retrying_etxtbsy(|| {
            spawn_command(&self.binary, &argv, &self.cwd, &env)
        })
        .await
        .map_err(|e| AgentsError::provider(self.provider_id.clone(), e.to_string()))?;
        // Guarded until published into the child slot:
        // aborting at the publish stdin lock, a missing
        // pipe, or the closed recheck below group-kills the
        // successor instead of orphaning its grandchildren
        // behind leader-only kill_on_drop.
        let mut guard = crate::process::SpawnGuard::new(child);
        let (_stderr_task, stderr_shared) = crate::process::drain_child_stderr(guard.child_mut());
        *self.stderr_tail.lock().unwrap() = stderr_shared;
        let stdin = guard.child_mut().stdin.take().ok_or_else(|| {
            AgentsError::provider(self.provider_id.clone(), "no stdin on Claude process")
        })?;
        let stdout = guard.child_mut().stdout.take().ok_or_else(|| {
            AgentsError::provider(self.provider_id.clone(), "no stdout on Claude process")
        })?;
        // Close raced the spawn: its kill took the old slot,
        // so publishing now would resurrect a successor in a
        // closed session and the turn would proceed. Refuse
        // before the reader/generation publish; the guard
        // group-kills the successor on drop.
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                self.provider_id.clone(),
                "session is closed",
            ));
        }
        // Publish a fresh generation before the reader starts:
        // a superseded generation's reader/writer can then
        // tell it must not kill or poison this successor.
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        // Bounded: lines await channel space, so an idle Claude
        // flooding stdout backpressures into its pipe instead of
        // accumulating lines in daemon memory; the next turn
        // drains the backlog and completes. Each line charges
        // its parse expansion before queueing; the guard
        // travels with it and is held while the turn loop
        // parses it.
        let (tx, rx) = crate::transport_channel::transport_incoming_channel::<ClaudeLine>();
        let parse_budget = self.parse_budget.clone();
        let line_cap = self.line_cap;
        let reader_child = self.child.clone();
        let reader_generation = self.generation.clone();
        let reader_dead = self.reader_dead_generation.clone();
        let reader_respawn = self.respawn_needed.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            // TooLong / EOF / IO or invalid-UTF8 error ends
            // the loop: reader death, handled below.
            while let Ok(agents_core::line_reader::BoundedLine::Line(line)) =
                agents_core::line_reader::read_line_bounded(&mut reader, line_cap).await
            {
                let bytes = line.len();
                // Refusal is reader death like an oversize
                // line (below): kill the child, mark respawn,
                // never queue a line whose parse was not
                // admitted.
                let Some(guard) = parse_budget.try_acquire_json(line.as_bytes()) else {
                    break;
                };
                let item = ClaudeLine {
                    text: line,
                    _guard: guard,
                };
                if tx.send(item, bytes).await.is_err() {
                    break;
                }
            }
            // Reader death while idle used to leave a live
            // child behind a dead lines channel: stdin still
            // looked usable, the child had not exited, so the
            // next turn was sacrificed to "ended mid-turn"
            // before respawn. Kill the group and flag respawn
            // now — but only if this generation is still
            // current; a superseded reader (respawn/close
            // dropped its receiver) must not kill the
            // successor. Mid-turn death settles the turn via
            // the closed channel and the same respawn flag.
            if reader_generation.load(Ordering::SeqCst) == generation {
                reader_dead.fetch_max(generation, Ordering::SeqCst);
                reader_respawn.store(true, Ordering::SeqCst);
                crate::process::take_and_kill_child_slot(&reader_child);
            }
        });
        // Child slot first (synchronous ownership transfer):
        // a close landing while the stdin publish waits on
        // its lock then kills this successor, and an abort
        // there leaves it owned by the session slot (close /
        // next ensure group-kills) instead of a local handle.
        *self.child.lock().unwrap() = Some(guard.into_child());
        *self.mcp_config_file.lock().unwrap() = mcp_config_file;
        // Until stdin/lines publish completes the session is
        // not reusable: an abort at the stdin lock must leave
        // respawn flagged, or the next ensure would reuse a
        // stale stdin generation against this successor.
        self.respawn_needed.store(true, Ordering::SeqCst);
        *self.stdin.lock().await = Some((generation, stdin));
        *self.lines.lock().unwrap() = Some(rx);
        self.respawn_needed.store(false, Ordering::SeqCst);
        // Close landed during the publish window above (its
        // kill may have preceded the slot publish): kill the
        // successor ourselves and refuse, so `run` never
        // sends the prompt into a closed session.
        if self.closed.load(Ordering::SeqCst) {
            self.kill_child().await;
            return Err(AgentsError::provider(
                self.provider_id.clone(),
                "session is closed",
            ));
        }
        Ok(())
    }

    async fn kill_child(&self) {
        // Kill the group FIRST: a wedged writer holding the
        // stdin lock (large write, child not reading, up to the
        // 30s progress deadline) must not stall kill/close
        // behind it. Clearing stdin is then try-lock only; if a
        // writer still holds it, its write errors against the
        // dead pipe and the next ensure_process overwrites the
        // stale slot (it treats a missing child as exited).
        crate::process::take_and_kill_child_slot(&self.child);
        if let Ok(mut guard) = self.stdin.try_lock() {
            *guard = None;
        }
        *self.lines.lock().unwrap() = None;
        drop(self.mcp_config_file.lock().unwrap().take());
    }

    async fn send_line(&self, value: serde_json::Value) -> Result<()> {
        // Dropping this future while it waits for the stdin
        // lock writes nothing and poisons nothing: the guard
        // arms only under the lock, once the stream is known
        // live and the write is about to start.
        let mut guard = self.stdin.lock().await;
        let (generation, stdin) = guard.as_mut().ok_or_else(|| {
            AgentsError::provider(self.provider_id.clone(), "Claude process not running")
        })?;
        let generation = *generation;
        if self.write_poisoned_generation.load(Ordering::SeqCst) == generation {
            return Err(AgentsError::provider(
                self.provider_id.clone(),
                "stdin poisoned by a cancelled write",
            ));
        }
        if self.reader_dead_generation.load(Ordering::SeqCst) == generation {
            return Err(AgentsError::provider(
                self.provider_id.clone(),
                "Claude process reader ended; respawn required",
            ));
        }
        #[cfg(test)]
        self.writes_started.fetch_add(1, Ordering::SeqCst);
        let poisoned = self.write_poisoned_generation.clone();
        let current_generation = self.generation.clone();
        let respawn = self.respawn_needed.clone();
        let child = self.child.clone();
        let mut write_guard = crate::process::WriteGuard::armed(move || {
            // Partial line in the pipe: poison this
            // generation synchronously, then — only if it is
            // still current — flag respawn and kill the
            // group. A superseded writer never kills the
            // successor a respawn published while it wedged.
            poisoned.fetch_max(generation, Ordering::SeqCst);
            if current_generation.load(Ordering::SeqCst) == generation {
                respawn.store(true, Ordering::SeqCst);
                crate::process::take_and_kill_child_slot(&child);
            }
        });
        // No-progress deadline (see process.rs): a child that
        // stops reading stdin parks every sender behind this
        // lock.
        let result = crate::process::write_with_progress_deadline(
            stdin,
            format!("{value}\n").as_bytes(),
            crate::process::SEND_PROGRESS_DEADLINE,
        )
        .await;
        match result {
            Ok(()) => {
                write_guard.disarm();
                Ok(())
            }
            // Guard stays armed: its drop poisons + kills, as
            // a timed-out/failed write may be partial. (The
            // interrupt timeout wrapper dropping this future
            // mid-write takes the same path.)
            Err(e) => Err(AgentsError::provider(
                self.provider_id.clone(),
                e.to_string(),
            )),
        }
    }

    fn user_message(prompt: &str) -> serde_json::Value {
        serde_json::json!({
            "type": "user",
            "message": {"role": "user", "content": [{"type": "text", "text": prompt}]},
            "parent_tool_use_id": null,
        })
    }
}

#[async_trait]
impl AgentSession for ClaudeSession {
    fn provider(&self) -> &str {
        &self.provider_id
    }
    fn id(&self) -> Option<String> {
        self.session_id.lock().unwrap().clone()
    }
    fn capabilities(&self) -> &AgentCapabilityFlags {
        claude_caps()
    }
    fn has_pending_wakeup(&self) -> bool {
        self.task_state.lock().unwrap().has_running()
    }
    fn is_turn_active(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(!self.is_turn_active() && !self.has_pending_wakeup())
    }

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                self.provider_id.clone(),
                "session is closed",
            ));
        }
        // Claim the turn slot before spawning/resetting shared
        // flags: a concurrent run must not clear `cancelled`
        // or the steer count under the turn in flight. The
        // guard releases `running` on every exit; the manual
        // clear after the outcome stays for steer visibility.
        let interrupt_epoch = self.interrupt_epoch.capture();
        let _turn_claim = crate::common::claim_turn(&self.running, &self.provider_id, "Claude")?;
        // Steer gate: setup until the turn loop owns the
        // lines receiver below; guard idles it on exit.
        let _steer_turn = self.steer_gate.begin_setup();
        self.ensure_process().await?;
        // Close raced ensure/respawn: do not clear the
        // `cancelled` close set, do not emit TurnStarted or
        // send the prompt; group-kill any successor the
        // respawn published after close's own kill.
        if self.closed.load(Ordering::SeqCst) {
            self.kill_child().await;
            return Err(AgentsError::provider(
                self.provider_id.clone(),
                "session is closed",
            ));
        }
        // Interrupt landed during setup (claim / spawn /
        // respawn): settle canceled without sending the
        // prompt. The epoch check must precede the
        // `cancelled` reset below, which would otherwise
        // swallow that interrupt and run the prompt anyway.
        // The spawned child stays idle and reusable.
        if self.interrupt_epoch.changed_since(interrupt_epoch) {
            self.pending_steers.store(0, Ordering::SeqCst);
            let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
            let turn_id = crate::unique_turn_id(&self.provider_id, turn_no);
            let _ = events.send(AgentStreamEvent::TurnStarted {
                provider: self.provider_id.clone(),
                turn_id: Some(turn_id.clone()),
            });
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider_id.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id: self.session_id.lock().unwrap().clone().unwrap_or_default(),
                final_text: String::new(),
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        self.cancelled.store(false, Ordering::SeqCst);
        // A steer count left over from a previous turn (e.g.
        // interrupt settle) must not make this turn wait for
        // results that will never arrive.
        self.pending_steers.store(0, Ordering::SeqCst);
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id(&self.provider_id, turn_no);
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.provider_id.clone(),
            turn_id: Some(turn_id.clone()),
        });
        // Abandon-posture guard: aborting the turn future
        // kills the child group and flags respawn (next turn
        // respawns with --resume and publishes fresh lines)
        // instead of dropping the receiver behind a live
        // child, which wedged every later turn as "already
        // running" while the reader parked on silence.
        let abandon_child = self.child.clone();
        let abandon_respawn = self.respawn_needed.clone();
        let abandon_steers = self.pending_steers.clone();
        let mut lines = crate::common::ReceiverGuard::take_abandon(&self.lines, move || {
            abandon_steers.store(0, Ordering::SeqCst);
            abandon_respawn.store(true, Ordering::SeqCst);
            crate::process::take_and_kill_child_slot(&abandon_child);
        })
        .ok_or_else(|| {
            AgentsError::provider(
                self.provider_id.clone(),
                "Claude session already has a running turn",
            )
        })?;
        // Turn loop owns the lines receiver and dispatches
        // the prompt inside the outcome block: steers may
        // enter from here.
        self.steer_gate.mark_active();
        let outcome = async {
            let mut mapper = ClaudeLineMapper::new(self.session_id.lock().unwrap().clone())
                .with_task_state(self.task_state.lock().unwrap().clone());
            let mut segments: Vec<String> = Vec::new();
            let mut interrupt_sent = false;
            let mut interrupt_deadline: Option<tokio::time::Instant> = None;
            let mut interrupt_expired = false;
            let mut drain_deadline: Option<tokio::time::Instant> = None;
            // Steer messages queue as their own Claude turns; fold
            // their results into this run so the next prompt does
            // not consume a steer reply as its own.
            let mut results_left = 1u64;
            let mut steer_deadline: Option<tokio::time::Instant> = None;
            // A turn segment that opened before this prompt was
            // sent (idle background-task wakeup, resume
            // reconcile) cannot be this prompt's answer: its
            // result is discarded and the loop keeps waiting
            // for the prompt's own segment. Counting it settles
            // the prompt with the stale segment (empty / replayed
            // previous text, 0 tokens after a crash) and leaves
            // the real answer for the next prompt. Bounded so a
            // child emitting endless stale results settles
            // instead of hanging the turn.
            let mut backlog_segment_open = false;
            let mut stale_discards = 0u32;
            const MAX_STALE_DISCARDS: u32 = 16;
            // Drain lines already queued before sending: they
            // predate the prompt by construction. Completed
            // backlog segments are discarded here; an open one
            // is remembered so its result is discarded below.
            // Capped (and interrupt-checked) so an idle stdout
            // flood cannot starve the send forever; the unified
            // loop below keeps draining while sending.
            for _ in 0..8192 {
                if self.cancelled.load(Ordering::SeqCst) {
                    return Err(AgentsError::provider(
                        self.provider_id.clone(),
                        "turn interrupted while sending prompt",
                    ));
                }
                let Ok(item) = lines.try_recv() else { break };
                // Parse guard held in `item` across the
                // activity check and mapper parse below.
                let line = &item.text;
                if line_opens_turn_segment(line) {
                    backlog_segment_open = true;
                }
                for event in mapper.feed(line, &self.provider_id, &turn_id) {
                    let _ = events.send(event);
                }
                if let Some(error) = mapper.malformed_error() {
                    return Err(AgentsError::provider(self.provider_id.clone(), error));
                }
                if mapper.saw_result() {
                    mapper.discard_stale_result();
                    backlog_segment_open = false;
                }
            }
            // Send concurrently with draining stdout: a prompt
            // larger than the stdin pipe buffer blocks until the
            // child reads, and a child flooding stdout while not
            // reading stdin deadlocks against a send-first loop.
            // One unified loop so every line's result is handled
            // exactly once, in order, whether it arrives before
            // or after the send completes.
            let mut send = Box::pin(self.send_line(Self::user_message(prompt)));
            let mut sent = false;
            loop {
                if self.cancelled.load(Ordering::SeqCst) && !sent {
                    // A wedged child that never reads stdin
                    // blocks the send on a full pipe; the
                    // interrupt must still land. Dropping the
                    // send may leave a partial line, so the
                    // Err path kills the child (cancelled
                    // outcome below) instead of reusing it.
                    return Err(AgentsError::provider(
                        self.provider_id.clone(),
                        "turn interrupted while sending prompt",
                    ));
                }
                if self.cancelled.load(Ordering::SeqCst) && sent && !interrupt_sent {
                    interrupt_sent = true;
                    interrupt_deadline = Some(tokio::time::Instant::now() + self.interrupt_grace);
                    // Bounded: a child not reading stdin must not
                    // park the run loop in the interrupt write
                    // itself. A timed-out write may be partial;
                    // the expired path kills the child.
                    let interrupt = tokio::time::timeout(
                        self.interrupt_grace,
                        self.send_line(serde_json::json!({
                            "type": "control_request",
                            "request_id": format!("interrupt-{turn_no}"),
                            "request": {"subtype": "interrupt"},
                        })),
                    )
                    .await;
                    if interrupt.is_err() {
                        interrupt_expired = true;
                        break;
                    }
                }
                if interrupt_deadline
                    .map(|d| tokio::time::Instant::now() >= d)
                    .unwrap_or(false)
                {
                    // Interrupt ignored (wedged tool / deadlocked
                    // child): settle as canceled and kill below
                    // instead of hanging the turn forever.
                    interrupt_expired = true;
                    break;
                }
                tokio::select! {
                    biased;
                    sent_result = &mut send, if !sent => {
                        sent_result?;
                        sent = true;
                    }
                    item = lines.recv() => {
                        let Some(item) = item else {
                            return Err(AgentsError::provider(
                                self.provider_id.clone(),
                                format!(
                                    "Claude process ended mid-turn{}",
                                    self.stderr_suffix()
                                ),
                            ));
                        };
                        // Parse guard held in `item` across
                        // the checks and mapper parse below.
                        let line = &item.text;
                        // Activity after a result proves a
                        // queued steer turn actually started;
                        // clear the folded-steer deadline.
                        if steer_deadline.is_some()
                            && line_activity_starts_turn(line)
                        {
                            steer_deadline = None;
                        }
                        if !sent && line_opens_turn_segment(line) {
                            backlog_segment_open = true;
                        }
                        for event in mapper.feed(line, &self.provider_id, &turn_id) {
                            let _ = events.send(event);
                        }
                        if let Some(error) = mapper.malformed_error() {
                            return Err(AgentsError::provider(
                                self.provider_id.clone(),
                                error,
                            ));
                        }
                        if mapper.saw_result() {
                            if (!sent
                                || backlog_segment_open
                                || mapper.saw_stale_result())
                                && stale_discards < MAX_STALE_DISCARDS
                            {
                                // Stale/backlog segment (see
                                // above): not this prompt's
                                // answer. Its timeline rows
                                // were already emitted; drop
                                // its text/usage and keep
                                // waiting for the own segment.
                                mapper.discard_stale_result();
                                backlog_segment_open = false;
                                stale_discards += 1;
                                continue;
                            }
                            backlog_segment_open = false;
                            // Bound retained segments in
                            // aggregate, not just per segment.
                            if segments.iter().map(|s| s.len()).sum::<usize>()
                                < agents_core::MAX_FINAL_TEXT_BYTES
                            {
                                segments.push(mapper.final_text().to_string());
                            }
                            if self.cancelled.load(Ordering::SeqCst) {
                                // Interrupt result is is_error; a
                                // success result means the turn beat
                                // the interrupt, whose error result
                                // may still follow -- drain briefly
                                // so it cannot poison the next turn.
                                if mapper.error().is_some()
                                    || drain_deadline.is_some()
                                {
                                    break;
                                }
                                drain_deadline = Some(
                                    tokio::time::Instant::now()
                                        + std::time::Duration::from_millis(500),
                                );
                                mapper.reset_turn();
                                continue;
                            }
                            results_left -= 1;
                            if results_left == 0 {
                                // Swap under the steer gate: a
                                // steer either incremented
                                // before the swap (counted,
                                // folded below) or arrives
                                // after the closing flip and
                                // refuses — never increments
                                // into a turn that already
                                // decided to settle.
                                let steers = {
                                    let _gate = self.steer_gate.lock().await;
                                    let steers =
                                        self.pending_steers.swap(0, Ordering::SeqCst);
                                    if steers == 0 {
                                        self.steer_gate.close();
                                    }
                                    steers
                                };
                                if steers == 0 {
                                    break;
                                }
                                results_left = steers;
                                // Bounded wait for the steer
                                // turn(s) to show activity: a
                                // folded/dropped steer produces
                                // no further result, and waiting
                                // forever hung the turn (>207s
                                // real dogfood).
                                steer_deadline = Some(
                                    tokio::time::Instant::now() + self.steer_grace,
                                );
                            }
                            mapper.reset_turn();
                        }
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                        if drain_deadline
                            .map(|d| tokio::time::Instant::now() >= d)
                            .unwrap_or(false)
                        {
                            break;
                        }
                        if steer_deadline
                            .map(|d| tokio::time::Instant::now() >= d)
                            .unwrap_or(false)
                        {
                            // No steer-turn activity: Claude
                            // folded the steer into the
                            // finished turn (its text is in
                            // the segments) or dropped it.
                            // Settle instead of hanging.
                            self.pending_steers.store(0, Ordering::SeqCst);
                            break;
                        }
                    }
                }
            }
            Ok::<_, AgentsError>((mapper, segments, interrupt_expired))
        }
        .await;
        // Settle flip through the gate (error/cancel exits
        // included): in-flight steer wire finishes first,
        // later steers refuse.
        self.steer_gate.begin_closing().await;
        self.running.store(false, Ordering::SeqCst);
        lines.restore();
        let (mapper, segments, interrupt_expired) = match outcome {
            Ok(triple) => triple,
            Err(e) => {
                // A dead process must not be reused for the next turn.
                self.kill_child().await;
                self.pending_steers.store(0, Ordering::SeqCst);
                if self.cancelled.load(Ordering::SeqCst) {
                    // The user interrupted and the process then
                    // died / never took the prompt: a canceled
                    // turn, not a provider failure.
                    let _ = events.send(AgentStreamEvent::TurnCanceled {
                        provider: self.provider_id.clone(),
                        reason: "cancelled".into(),
                        turn_id: Some(turn_id),
                    });
                    return Ok(AgentRunResult {
                        session_id: self.session_id.lock().unwrap().clone().unwrap_or_default(),
                        final_text: String::new(),
                        usage: None,
                        timeline_count: 0,
                        canceled: true,
                        error: None,
                        code: None,
                    });
                }
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.provider_id.clone(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                return Err(e);
            }
        };
        *self.task_state.lock().unwrap() = mapper.task_state();
        if let Some(captured) = mapper.session_id().map(str::to_string) {
            *self.session_id.lock().unwrap() = Some(captured);
        }
        let final_text = agents_core::bounded_final_text(
            segments
                .iter()
                .filter(|s| !s.is_empty())
                .cloned()
                .collect::<Vec<_>>()
                .join("\n"),
        );
        let session_id = self.session_id.lock().unwrap().clone().unwrap_or_default();
        if self.cancelled.load(Ordering::SeqCst) {
            // Steers queued into the interrupted turn are stale.
            self.pending_steers.store(0, Ordering::SeqCst);
            if interrupt_expired {
                // The wedged child still owns the old turn; kill
                // it so the next turn respawns (with --resume)
                // instead of consuming the stale result.
                self.kill_child().await;
            }
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider_id.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id,
                final_text,
                usage: mapper.usage(),
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        if let Some(error) = mapper
            .error()
            .map(str::to_string)
            .or_else(|| mapper.permission_blocked_error())
        {
            let _ = events.send(AgentStreamEvent::TurnFailed {
                provider: self.provider_id.clone(),
                error: error.clone(),
                code: error
                    .starts_with("permission blocked:")
                    .then(|| "permission_blocked".to_string()),
                turn_id: Some(turn_id),
            });
            return Err(AgentsError::provider(self.provider_id.clone(), error));
        }
        let _ = events.send(AgentStreamEvent::TurnCompleted {
            provider: self.provider_id.clone(),
            usage: mapper.usage(),
            turn_id: Some(turn_id),
            metrics: None,
        });
        Ok(AgentRunResult {
            session_id,
            final_text,
            usage: mapper.usage(),
            timeline_count: 0,
            canceled: false,
            error: None,
            code: None,
        })
    }

    async fn steer_active_turn(&self, prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        // Gate check + pending count + write under one
        // hold, against the result swap in the run loop:
        // idle/setup/closing refuse (setup is before the
        // turn loop owns the lines receiver, so the write
        // would race process startup), as do
        // cancelled/closed under the same hold.
        let Some(_gate) = self.steer_gate.lock_active().await else {
            return Ok(false);
        };
        if self.cancelled.load(Ordering::SeqCst) || self.closed.load(Ordering::SeqCst) {
            return Ok(false);
        }
        // Claude queues a user message sent mid-turn as the next
        // turn (proven real); the run loop folds its result in.
        self.pending_steers.fetch_add(1, Ordering::SeqCst);
        match self.send_line(Self::user_message(prompt)).await {
            Ok(()) => Ok(true),
            Err(_) => {
                self.pending_steers.fetch_sub(1, Ordering::SeqCst);
                // A failed/timed-out steer write may have left a
                // partial line in the pipe; kill so the next
                // turn respawns instead of appending to it. The
                // running turn settles via lines EOF.
                self.kill_child().await;
                Ok(false)
            }
        }
    }

    async fn interrupt(&self) -> Result<()> {
        self.steer_gate.close();
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.steer_gate.close();
        self.closed.store(true, Ordering::SeqCst);
        // A turn in flight (or still respawning) must settle
        // canceled, not proceed: the run loop's cancelled
        // checks are the prompt-send gate, and clearing is
        // rechecked against `closed` in `run`.
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        // Closing stdin lets Claude exit cleanly (proven); kill the
        // group as backstop so no child leaks.
        self.kill_child().await;
        Ok(())
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        Ok(crate::common::runtime_info(
            self.provider_id.clone(),
            self.session_id.lock().unwrap().clone(),
            self.model.lock().unwrap().clone(),
            // Effective --effort actually launched with, not
            // the raw selection an explicit option overrode.
            claude_effective_effort(
                self.provider_options.as_ref(),
                self.thinking_option_id.lock().unwrap().as_deref(),
            ),
            Some(self.mode.lock().unwrap().clone()),
        ))
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(self.modes.clone())
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some(self.mode.lock().unwrap().clone()))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        crate::common::validate_mode(&self.provider_id, &self.modes, Some(mode_id))?;
        // `permissionMode` wins over the mode preset on
        // every (re)spawn: a selection it would undo
        // refuses before the stamp or respawn flag moves.
        crate::common::validate_set_mode_overrides(
            &self.provider_id,
            "claude",
            mode_id,
            self.provider_options.as_ref(),
        )?;
        *self.mode.lock().unwrap() = mode_id.to_string();
        // Mode is launch argv; respawn with --resume on next turn.
        if self.stdin.lock().await.is_some() {
            self.respawn_needed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        crate::common::validate_model_not_blank(&self.provider_id, model_id)?;
        // Clear returns to the catalog default (respawn
        // argv), the same effective model create/resume
        // with no model launches — never bare `None` past
        // a configured default the CLI would not pick.
        *self.model.lock().unwrap() = model_id
            .map(str::to_string)
            .or_else(|| self.default_model.clone());
        if self.stdin.lock().await.is_some() {
            self.respawn_needed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn set_thinking_option(&self, thinking_option_id: Option<&str>) -> Result<()> {
        validate_claude_thinking(&self.provider_id, thinking_option_id)?;
        *self.thinking_option_id.lock().unwrap() = thinking_option_id.map(str::to_string);
        // Effort is launch argv; respawn with --resume on
        // next turn, like set_mode/set_model.
        if self.stdin.lock().await.is_some() {
            self.respawn_needed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest> {
        Vec::new()
    }

    async fn respond_to_permission(
        &self,
        _request_id: &str,
        _response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        self.session_id
            .lock()
            .unwrap()
            .clone()
            .map(|session_id| PersistenceHandle {
                provider: self.provider_id.clone(),
                session_id,
                native_handle: None,
                metadata: None,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversize_session_id_reads_as_absent() {
        // Stream capture has no error channel: an over-cap
        // session_id (init or result) is dropped, never
        // retained as the resume id or persisted.
        let over = "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1);
        for line in [
            format!(r#"{{"type":"system","subtype":"init","session_id":"{over}"}}"#),
            format!(
                r#"{{"type":"result","subtype":"success","session_id":"{over}","result":"done","is_error":false}}"#
            ),
        ] {
            let events = parse_stream_json_line(&line);
            let captured = events.iter().find_map(|event| match event {
                ClaudeStreamEvent::System { session_id } => Some(session_id.clone()),
                ClaudeStreamEvent::TurnResult { session_id, .. } => Some(session_id.clone()),
                _ => None,
            });
            assert_eq!(captured, Some(None), "{line:.80}");
        }
    }

    #[tokio::test]
    async fn clear_model_returns_to_catalog_default() {
        // Live clear lands on the same effective model as
        // create/resume with no model (the catalog
        // default, respawn argv), not bare None past a
        // configured default; with no catalog default the
        // clear is the CLI default (None, no --model).
        let mut client = ClaudeClient::with_command(PathBuf::from("/bin/true"), Vec::new());
        let mut default = crate::common::model("claude", "xxx", "xxx");
        default.is_default = Some(true);
        client.models = vec![default];
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        session.set_model(Some("yyy")).await.unwrap();
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        let client = ClaudeClient::with_command(PathBuf::from("/bin/true"), Vec::new());
        let session = client.make_session(&config, None).unwrap();
        session.set_model(Some("yyy")).await.unwrap();
        session.set_model(None).await.unwrap();
        assert_eq!(session.get_runtime_info().await.unwrap().model, None);
    }

    fn assistant_line(blocks: &str) -> String {
        format!(r#"{{"type":"assistant","message":{{"role":"assistant","content":{blocks}}}}}"#)
    }

    #[test]
    fn parses_system_assistant_tool_use_and_result() {
        let events = parse_stream_json_line(
            r#"{"type":"system","subtype":"init","session_id":"sess-1","tools":[],"slash_commands":[]}"#,
        );
        assert_eq!(
            events,
            vec![ClaudeStreamEvent::System {
                session_id: Some("sess-1".into())
            }]
        );

        let events = parse_stream_json_line(&assistant_line(
            r#"[{"type":"text","text":"Hello "},{"type":"tool_use","id":"toolu-1","name":"Read","input":{"file_path":"/x"}}]"#,
        ));
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0],
            ClaudeStreamEvent::AssistantText {
                text: "Hello ".into()
            }
        );
        assert_eq!(
            events[1],
            ClaudeStreamEvent::ToolUse {
                id: "toolu-1".into(),
                name: "Read".into(),
                input: serde_json::json!({"file_path": "/x"}),
            }
        );

        let events = parse_stream_json_line(
            r#"{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu-1","content":"ok"}]}}"#,
        );
        assert_eq!(
            events,
            vec![ClaudeStreamEvent::ToolResult {
                tool_use_id: "toolu-1".into(),
                content: serde_json::json!("ok"),
                is_error: false,
            }]
        );

        let events = parse_stream_json_line(
            r#"{"type":"result","subtype":"success","session_id":"sess-1","result":"done","is_error":false,"num_turns":2,"total_cost_usd":0.01}"#,
        );
        assert_eq!(
            events,
            vec![ClaudeStreamEvent::TurnResult {
                session_id: Some("sess-1".into()),
                text: Some("done".into()),
                is_error: false,
                num_turns: Some(2),
                total_cost_usd: Some(0.01),
                usage: None,
                permission_denials: Vec::new(),
            }]
        );
    }

    #[test]
    fn result_usage_and_error_and_thinking_parse() {
        let events = parse_stream_json_line(
            r#"{"type":"result","subtype":"success","session_id":"s","result":"done","is_error":false,"total_cost_usd":0.5,"usage":{"input_tokens":10,"cache_read_input_tokens":3,"cache_creation_input_tokens":2,"output_tokens":7}}"#,
        );
        let ClaudeStreamEvent::TurnResult { usage, .. } = &events[0] else {
            panic!("{events:?}");
        };
        let usage = usage.clone().unwrap();
        assert_eq!(usage.input_tokens, Some(10));
        assert_eq!(usage.cached_input_tokens, Some(5));
        assert_eq!(usage.output_tokens, Some(7));
        assert_eq!(usage.total_cost_usd, Some(0.5));

        let mut mapper = ClaudeLineMapper::new(None);
        let events = mapper.feed(
            &assistant_line(
                r#"[{"type":"thinking","thinking":"hmm"},{"type":"text","text":"hi"}]"#,
            ),
            "claude",
            "t-1",
        );
        assert_eq!(events.len(), 2);
        mapper.feed(
            r#"{"type":"result","subtype":"error","is_error":true,"result":"boom"}"#,
            "claude",
            "t-1",
        );
        assert_eq!(mapper.error(), Some("boom"));
        // Permission denials with is_error:false are not success.
        let mut mapper = ClaudeLineMapper::new(None);
        mapper.feed(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"done","permission_denials":[{"tool_name":"Bash","tool_use_id":"t1"}]}"#,
            "claude",
            "turn-1",
        );
        assert!(mapper.error().is_none());
        let blocked = mapper.permission_blocked_error().unwrap();
        assert!(blocked.contains("permission blocked"), "{blocked}");
        assert!(blocked.contains("Bash"), "{blocked}");
    }

    #[test]
    fn permission_denials_capped_and_usage_saturates() {
        // A result line can carry millions of denials with
        // huge names: retained list and joined error stay
        // bounded, with the overflow counted.
        let denials: Vec<Value> = (0..5000)
            .map(|i| serde_json::json!({ "tool_name": format!("Tool{i}-{}", "x".repeat(1000)) }))
            .collect();
        let line = serde_json::json!({
            "type": "result", "subtype": "success", "is_error": false,
            "result": "done", "permission_denials": denials,
            "usage": {
                "input_tokens": 1,
                "cache_read_input_tokens": u64::MAX,
                "cache_creation_input_tokens": u64::MAX,
                "output_tokens": 2
            }
        })
        .to_string();
        let mut mapper = ClaudeLineMapper::new(None);
        mapper.feed(&line, "claude", "turn-1");
        // Cached input saturates instead of overflowing.
        assert_eq!(mapper.usage().unwrap().cached_input_tokens, Some(u64::MAX));
        let blocked = mapper.permission_blocked_error().unwrap();
        assert!(blocked.contains("and 4936 more"), "{blocked:.200}");
        assert!(blocked.len() < 20_000, "{}", blocked.len());
    }

    #[test]
    fn malformed_lines_counted_with_consecutive_threshold() {
        let mut mapper = ClaudeLineMapper::new(None);
        // Banner noise below the threshold is discarded; a
        // valid frame resets the streak (total keeps count).
        for _ in 0..50 {
            assert!(mapper.feed("banner", "claude", "t").is_empty());
        }
        assert!(!mapper.malformed_exceeded());
        mapper.feed(r#"{"type":"system","session_id":"s"}"#, "claude", "t");
        for _ in 0..50 {
            mapper.feed("[1,2]", "claude", "t");
        }
        assert!(!mapper.malformed_exceeded(), "streak must reset on valid");
        assert_eq!(mapper.malformed_total(), 100);
        // Unknown-type valid JSON is forward compatibility,
        // not malformed.
        mapper.feed(r#"{"type":"future_frame"}"#, "claude", "t");
        assert_eq!(mapper.malformed_total(), 100);
        for _ in 0..100 {
            mapper.feed("garbage", "claude", "t");
        }
        assert!(mapper.malformed_exceeded());
        assert!(mapper.malformed_error().unwrap().contains("malformed"));
    }

    #[test]
    fn permission_denial_after_successful_tool_result_is_recovery_not_failure() {
        // Dogfood loop 35: Bash denied, the agent recovered via
        // an allowed Write edit, result success carried the
        // denial — the turn must not be failed over it.
        let mut mapper = ClaudeLineMapper::new(None);
        mapper.feed(
            r#"{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu-bash","content":"permission denied","is_error":true}]}}"#,
            "claude",
            "turn-1",
        );
        mapper.feed(
            r#"{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu-write","content":"edit applied"}]}}"#,
            "claude",
            "turn-1",
        );
        mapper.feed(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"done","permission_denials":[{"tool_name":"Bash","tool_use_id":"toolu-bash"}]}"#,
            "claude",
            "turn-1",
        );
        assert!(mapper.error().is_none());
        assert_eq!(mapper.permission_blocked_error(), None);

        // Per-turn: reset clears the recovery, so a denial-only
        // next turn still fails instead of fake-succeeding.
        mapper.reset_turn();
        mapper.feed(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"done","permission_denials":[{"tool_name":"Bash","tool_use_id":"t2"}]}"#,
            "claude",
            "turn-2",
        );
        let blocked = mapper.permission_blocked_error().unwrap();
        assert!(blocked.contains("Bash"), "{blocked}");

        // Denial-only fake success (only an error tool result)
        // still fails.
        let mut mapper = ClaudeLineMapper::new(None);
        mapper.feed(
            r#"{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu-bash","content":"permission denied","is_error":true}]}}"#,
            "claude",
            "turn-1",
        );
        mapper.feed(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"done","permission_denials":[{"tool_name":"Bash","tool_use_id":"toolu-bash"}]}"#,
            "claude",
            "turn-1",
        );
        assert!(mapper.permission_blocked_error().is_some());
    }

    #[test]
    fn ignores_bad_lines_and_unknown_types() {
        assert!(parse_stream_json_line("not json").is_empty());
        assert!(parse_stream_json_line("").is_empty());
        assert!(parse_stream_json_line(r#"{"type":"control","x":1}"#).is_empty());
        assert!(parse_stream_json_line(r#"{"no_type":true}"#).is_empty());
    }

    #[test]
    fn partial_text_deltas_parse() {
        let events = parse_stream_json_line(
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"Hel"}}}"#,
        );
        assert_eq!(
            events,
            vec![ClaudeStreamEvent::PartialAssistantText { text: "Hel".into() }]
        );
    }

    #[tokio::test]
    async fn thinking_option_rides_effort_argv_and_validates() {
        // thinkingOptionId -> --effort; explicit effort option
        // wins, thinking wins over ultracode.
        let args = interactive_args_with_thinking(None, None, None, None, None, Some("high"));
        assert!(args.join(" ").contains("--effort high"), "{args:?}");
        let options: HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "effort": "low", "ultracode": true }))
                .unwrap();
        assert_eq!(
            claude_effective_effort(Some(&options), Some("high")).as_deref(),
            Some("low")
        );
        let ultracode: HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "ultracode": true })).unwrap();
        assert_eq!(
            claude_effective_effort(Some(&ultracode), Some("medium")).as_deref(),
            Some("medium")
        );
        assert_eq!(
            claude_effective_effort(Some(&ultracode), None).as_deref(),
            Some("xhigh")
        );
        // Session: runtime reports the effective effort, a
        // live change updates it, an unknown level refuses
        // at creation and on the setter.
        let client = ClaudeClient::with_command(PathBuf::from("/bin/true"), vec![]);
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            thinking_option_id: Some("high".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(
            session
                .get_runtime_info()
                .await
                .unwrap()
                .thinking_option_id
                .as_deref(),
            Some("high")
        );
        session.set_thinking_option(Some("max")).await.unwrap();
        assert_eq!(
            session
                .get_runtime_info()
                .await
                .unwrap()
                .thinking_option_id
                .as_deref(),
            Some("max")
        );
        let err = session
            .set_thinking_option(Some("turbo"))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("thinkingOptionId 'turbo'"),
            "{err}"
        );
        assert!(err.to_string().contains("--effort levels"), "{err}");
        let bad = AgentSessionConfig {
            thinking_option_id: Some("turbo".into()),
            ..config.clone()
        };
        let err = client.create_session(&bad).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        // Unknown mode refuses on the setter too, current
        // mode unchanged (no silent default + stamped typo).
        let err = session.set_mode("paln").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err
                    .to_string()
                    .contains("unknown mode 'paln' for provider 'claude'"),
            "{err:?}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("default")
        );
        // Blank model rejects at create and on the setter,
        // stamp untouched (never an empty --model argv).
        let blank = AgentSessionConfig {
            model: Some("  ".into()),
            ..config.clone()
        };
        let err = client.create_session(&blank).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        let err = session.set_model(Some("")).await.unwrap_err();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        assert_eq!(session.get_runtime_info().await.unwrap().model, None);
        // Foreign/blank resume handles are stale, never
        // adopted under another provider's id or a blank id.
        for handle in [
            PersistenceHandle {
                provider: "codex".into(),
                session_id: "sess-1".into(),
                native_handle: None,
                metadata: None,
            },
            PersistenceHandle {
                provider: "claude".into(),
                session_id: " ".into(),
                native_handle: None,
                metadata: None,
            },
        ] {
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(err.is_stale_session_handle(), "{handle:?}: {err:?}");
        }
    }

    #[tokio::test]
    async fn set_mode_refuses_permission_mode_override() {
        // `permissionMode` wins over the mode preset on
        // every (re)spawn, so a live selection it would
        // undo refuses naming the key instead of stamping
        // the requested mode (bypassPermissions would
        // claim isUnattended while plan actually runs).
        // The matching mode is the same effective value
        // and passes; `null` is unset.
        let client = ClaudeClient::with_command(PathBuf::from("/bin/true"), vec![]);
        let options = |value: serde_json::Value| -> HashMap<String, serde_json::Value> {
            serde_json::from_value(value).unwrap()
        };
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            mode_id: Some("default".into()),
            provider_options: Some(options(serde_json::json!({ "permissionMode": "plan" }))),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let err = session.set_mode("bypassPermissions").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains("providerOptions.permissionMode"),
            "{err:?}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("default")
        );
        assert_eq!(
            session.get_runtime_info().await.unwrap().mode_id.as_deref(),
            Some("default"),
            "runtime stamp unchanged on refusal"
        );
        assert!(!session.respawn_needed.load(Ordering::SeqCst));
        // Same effective value passes, then leaving it refuses.
        session.set_mode("plan").await.unwrap();
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("plan")
        );
        assert!(session.set_mode("default").await.is_err());
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("plan")
        );
        // The offline client check (no live session) agrees.
        assert!(client
            .validate_set_mode("bypassPermissions", config.provider_options.as_ref())
            .is_err());
        assert!(client
            .validate_set_mode("plan", config.provider_options.as_ref())
            .is_ok());
        // A value no mode preset equals refuses every mode.
        let auto = AgentSessionConfig {
            provider_options: Some(options(serde_json::json!({ "permissionMode": "auto" }))),
            ..config.clone()
        };
        let session = client.make_session(&auto, None).unwrap();
        assert!(session.set_mode("default").await.is_err());
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("default")
        );
        // Null clears the override: any mode applies.
        let cleared = AgentSessionConfig {
            provider_options: Some(options(serde_json::json!({ "permissionMode": null }))),
            ..config
        };
        let session = client.make_session(&cleared, None).unwrap();
        session.set_mode("bypassPermissions").await.unwrap();
    }

    #[test]
    fn provider_options_map_to_argv_and_validate() {
        let options: HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({
                "ultracode": true,
                "permissionMode": "plan",
                "disallowedTools": ["WebSearch", "WebFetch"],
                "maxTurns": 5,
                "appendSystemPrompt": "be terse",
                "settings": { "theme": "dark" }
            }))
            .unwrap();
        // Mode preset bypassPermissions is overridden by the option.
        let args = print_args_with_options(None, None, Some("bypassPermissions"), Some(&options));
        let joined = args.join(" ");
        assert!(joined.contains("--permission-mode plan"), "{joined}");
        assert!(!joined.contains("bypassPermissions"), "{joined}");
        assert!(joined.contains("--effort xhigh"), "{joined}");
        assert!(
            joined.contains("--disallowedTools WebSearch,WebFetch"),
            "{joined}"
        );
        assert!(joined.contains("--max-turns 5"), "{joined}");
        assert!(
            joined.contains("--append-system-prompt be terse"),
            "{joined}"
        );
        assert!(
            joined.contains(r#"--settings {"theme":"dark"}"#),
            "{joined}"
        );
        // Explicit effort wins over ultracode.
        let explicit: HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "ultracode": true, "effort": "low" }))
                .unwrap();
        assert!(claude_option_args(Some(&explicit))
            .join(" ")
            .contains("--effort low"));

        // Composed systemPrompt merges ahead of the option in
        // one --append-system-prompt; either alone still rides.
        let merged = print_args_with_system_prompt(
            None,
            None,
            None,
            Some(&options),
            Some(" composed prompt "),
        );
        let flag_at = merged
            .iter()
            .position(|arg| arg == "--append-system-prompt")
            .expect("append flag present");
        assert_eq!(merged[flag_at + 1], "composed prompt\n\nbe terse");
        assert_eq!(
            merged
                .iter()
                .filter(|arg| *arg == "--append-system-prompt")
                .count(),
            1,
            "one merged flag, not two: {merged:?}"
        );
        let prompt_only =
            interactive_args_with_system_prompt(None, None, None, None, Some("only prompt"));
        assert!(
            prompt_only
                .windows(2)
                .any(|pair| pair == ["--append-system-prompt", "only prompt"]),
            "{prompt_only:?}"
        );
        let blank = print_args_with_system_prompt(None, None, None, None, Some("  "));
        assert!(!blank.iter().any(|arg| arg == "--append-system-prompt"));

        let client = ClaudeClient::with_command(PathBuf::from("/bin/true"), vec![]);
        let unknown: HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "bogus": 1 })).unwrap();
        let err = client
            .validate_provider_options(Some(&unknown))
            .unwrap_err();
        assert!(err.to_string().contains("providerOptions.bogus"), "{err}");
        let bad: HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "effort": "turbo" })).unwrap();
        let err = client.validate_provider_options(Some(&bad)).unwrap_err();
        assert!(err.to_string().contains("providerOptions.effort"), "{err}");
    }

    #[test]
    fn print_args_include_resume() {
        assert_eq!(
            print_args(None, None, None),
            vec!["--print", "--output-format", "stream-json", "--verbose"]
        );
        assert_eq!(
            print_args(Some("sess-9"), Some("xxx"), Some("bypassPermissions")),
            vec![
                "--print",
                "--output-format",
                "stream-json",
                "--verbose",
                "--model",
                "xxx",
                "--permission-mode",
                "bypassPermissions",
                "--resume",
                "sess-9"
            ]
        );
    }

    #[test]
    fn mapper_accumulates_text_tool_calls_and_session() {
        let mut mapper = ClaudeLineMapper::new(None);
        let events = mapper.feed(
            r#"{"type":"system","subtype":"init","session_id":"sess-1"}"#,
            "claude",
            "t-1",
        );
        assert!(events.is_empty());
        assert_eq!(mapper.session_id(), Some("sess-1"));

        let events = mapper.feed(
            &assistant_line(r#"[{"type":"text","text":"Hi "},{"type":"tool_use","id":"u1","name":"Bash","input":{}}]"#),
            "claude",
            "t-1",
        );
        assert_eq!(events.len(), 2);
        assert_eq!(mapper.final_text(), "Hi ");

        let events = mapper.feed(
            r#"{"type":"result","subtype":"success","session_id":"sess-1","result":"Hi there","is_error":false}"#,
            "claude",
            "t-1",
        );
        assert!(events.is_empty());
        assert_eq!(mapper.final_text(), "Hi there");
    }

    #[test]
    fn task_protocol_descriptors_background_and_sidechain() {
        let mut mapper = ClaudeLineMapper::new(None);
        // Declared local_agent -> descriptor + background (bg).
        let events = mapper.feed(
            r#"{"type":"system","subtype":"task_started","task_id":"task1","tool_use_id":"tu1","task_type":"local_agent","description":"explore repo","is_backgrounded":true}"#,
            "claude",
            "t-1",
        );
        assert!(matches!(
            &events[0],
            AgentStreamEvent::ProviderSubagent { event, .. }
                if event["descriptor"]["id"] == "task1"
                    && event["descriptor"]["status"] == "running"
        ));
        assert!(mapper.has_running_tasks());
        // Sidechain text goes to child timeline, not final_text.
        let events = mapper.feed(
            r#"{"type":"assistant","parent_tool_use_id":"tu1","message":{"content":[{"type":"text","text":"child says"}]}}"#,
            "claude",
            "t-1",
        );
        assert!(matches!(
            &events[0],
            AgentStreamEvent::ProviderSubagent { event, .. }
                if event["kind"] == "timeline" && event["subagentId"] == "task1"
        ));
        assert_eq!(mapper.final_text(), "");
        // Background shell: background work only, no descriptor.
        let events = mapper.feed(
            r#"{"type":"system","subtype":"task_started","task_id":"sh1","tool_use_id":"tu2","task_type":"local_bash","description":"sleep 9","is_backgrounded":true}"#,
            "claude",
            "t-1",
        );
        assert!(events
            .iter()
            .all(|e| !matches!(e, AgentStreamEvent::ProviderSubagent { .. })));
        assert!(matches!(
            &events[0],
            AgentStreamEvent::BackgroundWork { items: Some(items), .. }
                if items.iter().any(|i| i["kind"] == "shell")
        ));
        // Undeclared notification: nothing.
        let events = mapper.feed(
            r#"{"type":"system","subtype":"task_notification","task_id":"ghost","status":"completed"}"#,
            "claude",
            "t-1",
        );
        assert!(events.is_empty());
        // Completion updates descriptor and clears running for it.
        let events = mapper.feed(
            r#"{"type":"system","subtype":"task_notification","task_id":"task1","tool_use_id":"tu1","status":"completed","summary":"done"}"#,
            "claude",
            "t-1",
        );
        assert!(matches!(
            &events[0],
            AgentStreamEvent::ProviderSubagent { event, .. }
                if event["descriptor"]["status"] == "completed"
        ));
    }

    #[tokio::test]
    async fn interactive_session_turn_steer_interrupt_resume_mock() {
        use agents_core::provider::{AgentClient, AgentSessionConfig};
        let dir = std::env::temp_dir().join(format!("claude-mock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("claude");
        let argv_log = dir.join("argv.log");
        let marker = dir.join("slow-seen.log");
        std::fs::write(
            &script,
            format!(
                r#"#!/bin/sh
echo "$@" >> {}
while IFS= read -r line; do
  case "$line" in
    *'"subtype":"interrupt"'*|*'"subtype": "interrupt"'*)
      echo '{{"type":"control_response","response":{{"subtype":"success"}}}}'
      echo '{{"type":"result","subtype":"error","is_error":true,"result":"","session_id":"sess-7"}}'
      ;;
    *slow*)
      echo slow >> {marker}
      sleep 1
      echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"slow-done"}}]}}}}'
      echo '{{"type":"result","subtype":"success","is_error":false,"result":"slow-done","session_id":"sess-7"}}'
      ;;
    *steered*)
      echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"steered"}}]}}}}'
      echo '{{"type":"result","subtype":"success","is_error":false,"result":"steered","session_id":"sess-7"}}'
      ;;
    *)
      echo '{{"type":"system","subtype":"init","session_id":"sess-7"}}'
      echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"hello"}}]}}}}'
      echo '{{"type":"result","subtype":"success","is_error":false,"result":"hello","session_id":"sess-7"}}'
      ;;
  esac
done
"#,
                argv_log.display(),
                marker = marker.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "hello");
        assert_eq!(result.session_id, "sess-7");
        assert_eq!(session.describe_persistence().unwrap().session_id, "sess-7");

        // Steer folds the queued turn into the running one.
        let steer_session = session.clone();
        let run_fut = session.run("slow please", &tx);
        let steer_marker = marker.clone();
        let steer_fut = async move {
            crate::wait_until(
                || {
                    std::fs::read_to_string(&steer_marker)
                        .map(|seen| seen.lines().count() >= 1)
                        .unwrap_or(false)
                },
                "slow prompt never reached mock",
            )
            .await;
            steer_session.steer_active_turn("steered", "t").await
        };
        let (result, steered) = tokio::join!(run_fut, steer_fut);
        assert!(steered.unwrap());
        assert_eq!(result.unwrap().final_text, "slow-done\nsteered");

        // Interrupt: control_request ends the turn as canceled,
        // session stays usable.
        let int_session = session.clone();
        let run_fut = session.run("slow again", &tx);
        let int_marker = marker.clone();
        let int_fut = async move {
            crate::wait_until(
                || {
                    std::fs::read_to_string(&int_marker)
                        .map(|seen| seen.lines().count() >= 2)
                        .unwrap_or(false)
                },
                "second slow prompt never reached mock",
            )
            .await;
            int_session.interrupt().await
        };
        let (result, _) = tokio::join!(run_fut, int_fut);
        assert!(result.unwrap().canceled);
        let result = session.run("hi again", &tx).await.unwrap();
        assert_eq!(result.final_text, "hello");
        session.close().await.unwrap();

        // Resume spawns with --resume <id> + input-format.
        let handle = session.describe_persistence().unwrap();
        let resumed = client.resume_session(&handle, &config).await.unwrap();
        let result = resumed.run("hi", &tx).await.unwrap();
        assert_eq!(result.session_id, "sess-7");
        resumed.close().await.unwrap();
        let logged = std::fs::read_to_string(&argv_log).unwrap();
        assert!(logged.contains("--input-format stream-json"), "{logged}");
        assert!(logged.contains("--resume sess-7"), "{logged}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn spawn_command_strips_inherited_secrets_but_explicit_env_wins() {
        let sh = crate::process::find_binary("sh").expect("sh on PATH");
        // No process-global set_var: parallel tests in this
        // binary share the env. The strip records
        // unconditional removals, asserted on the command.
        let script = "echo \"paseo=${PASEO_PASSWORD:-absent} gh=${GH_TOKEN:-absent}\"";
        let argv = vec!["-c".to_string(), script.to_string()];
        let mut inherited_cmd = spawn_command(&sh, &argv, "/tmp", &HashMap::new());
        for key in ["PASEO_PASSWORD", "GH_TOKEN"] {
            assert!(
                inherited_cmd
                    .as_std()
                    .get_envs()
                    .any(|(k, v)| k == key && v.is_none()),
                "{key} removal not recorded"
            );
        }
        let inherited = inherited_cmd.output().await;
        // launch_env keeps an explicitly configured entry; the
        // command-level strip must not remove it again.
        let explicit_env =
            crate::process::launch_env(&[("GH_TOKEN".to_string(), "explicit".to_string())].into());
        let explicit = spawn_command(&sh, &argv, "/tmp", &explicit_env)
            .output()
            .await;
        assert_eq!(
            String::from_utf8_lossy(&inherited.unwrap().stdout).trim(),
            "paseo=absent gh=absent"
        );
        assert_eq!(
            String::from_utf8_lossy(&explicit.unwrap().stdout).trim(),
            "paseo=absent gh=explicit"
        );
    }

    #[tokio::test]
    async fn folded_steer_settles_and_stderr_surfaces() {
        use agents_core::provider::{AgentClient, AgentSessionConfig};
        let dir = std::env::temp_dir().join(format!("claude-folded-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // Steer line gets no separate result (folded into the
        // running turn); the run must settle after the grace,
        // not hang. A later prompt kills the child with a
        // stderr message that must surface in the error.
        let marker = dir.join("slow-seen");
        let script = crate::write_mock_script(
            &dir,
            "claude",
            &r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *die*) echo "auth exploded: token=sekrit" >&2; exit 3 ;;
    *steered*) : ;;
    *slow*)
      touch __MARKER__
      sleep 1
      echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"slow-done"}]}}'
      echo '{"type":"result","subtype":"success","is_error":false,"result":"slow-done","session_id":"sess-fold"}'
      ;;
  esac
done
"#
            .replace("__MARKER__", &marker.to_string_lossy()),
        );
        let mut client = ClaudeClient::with_command(script, Vec::new());
        client.steer_grace = std::time::Duration::from_millis(300);
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let steer_session = session.clone();
        let run_fut = session.run("slow please", &tx);
        let steer_fut = async move {
            crate::wait_until(|| marker.exists(), "slow prompt never reached mock").await;
            steer_session.steer_active_turn("steered", "t").await
        };
        let (result, steered) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(run_fut, steer_fut)
        })
        .await
        .expect("folded steer must settle, not hang");
        assert!(steered.unwrap());
        assert_eq!(result.unwrap().final_text, "slow-done");

        let err = session.run("die now", &tx).await.unwrap_err();
        let text = err.to_string();
        assert!(text.contains("auth exploded"), "stderr missing: {text}");
        assert!(!text.contains("sekrit"), "stderr not redacted: {text}");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn idle_line_flood_bounded_then_next_turn_completes() {
        // After the first turn the child floods stdout lines
        // while idle — more than the bounded lines channel
        // holds. The reader must backpressure instead of
        // accumulating, and the next turn drains the backlog and
        // completes with its own result.
        use agents_core::provider::AgentSessionConfig;
        let dir = std::env::temp_dir().join(format!("claude-flood-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "claude",
            r#"#!/bin/sh
n=0
while IFS= read -r line; do
  n=$((n+1))
  if [ $n -eq 1 ]; then
    echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"hello"}]}}'
    echo '{"type":"result","subtype":"success","is_error":false,"result":"hello","session_id":"sess-flood"}'
    i=0
    while [ $i -lt 2000 ]; do
      echo '{"type":"system","subtype":"tick"}'
      i=$((i+1))
    done
  else
    echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"hello2"}]}}'
    echo '{"type":"result","subtype":"success","is_error":false,"result":"hello2","session_id":"sess-flood"}'
  fi
done
"#,
        );
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "hello");
        // Idle flood fills the bounded lines channel.
        crate::wait_until(
            || {
                session
                    .lines
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|rx| rx.len() >= crate::TRANSPORT_INCOMING_CAPACITY)
                    .unwrap_or(false)
            },
            "idle flood never filled the lines channel",
        )
        .await;
        // A prompt far larger than the stdin pipe buffer: the
        // send must drain stdout concurrently or it deadlocks
        // against the flooding child that is not reading stdin.
        let big_prompt = "x".repeat(200_000);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            session.run(&big_prompt, &tx),
        )
        .await
        .expect("turn after idle flood must not hang")
        .unwrap();
        assert_eq!(result.final_text, "hello2");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn interrupt_ignored_by_wedged_child_settles_canceled_and_respawns() {
        // The child never answers the interrupt control request
        // (wedged tool): the turn must settle canceled after the
        // grace window, kill the child, and serve the next turn
        // from a respawn instead of hanging forever.
        use agents_core::provider::{AgentClient, AgentSessionConfig};
        let dir = std::env::temp_dir().join(format!("claude-wedged-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let marker = dir.join("slow-seen");
        let script = crate::write_mock_script(
            &dir,
            "claude",
            &r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *slow*)
      touch __MARKER__
      sleep 30
      echo '{"type":"result","subtype":"success","is_error":false,"result":"slow-done","session_id":"sess-wedged"}'
      ;;
    *)
      echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"hello"}]}}'
      echo '{"type":"result","subtype":"success","is_error":false,"result":"hello","session_id":"sess-wedged"}'
      ;;
  esac
done
"#
            .replace("__MARKER__", &marker.to_string_lossy()),
        );
        let mut client = ClaudeClient::with_command(script, Vec::new());
        client.interrupt_grace = std::time::Duration::from_millis(300);
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let int_session = session.clone();
        let run_fut = session.run("slow please", &tx);
        let int_fut = async move {
            crate::wait_until(|| marker.exists(), "slow prompt never reached mock").await;
            int_session.interrupt().await
        };
        let (result, _) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(run_fut, int_fut)
        })
        .await
        .expect("ignored interrupt must not hang the turn");
        assert!(result.unwrap().canceled);
        // Next turn respawns and completes normally.
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(5), session.run("hi", &tx))
                .await
                .expect("respawned turn must not hang")
                .unwrap();
        assert_eq!(result.final_text, "hello");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn interrupt_during_setup_settles_canceled_without_prompt() {
        // The turn claims, then blocks in setup
        // (`ensure_process` on the stdin lock held here)
        // when interrupt lands. The `cancelled` reset after
        // setup used to swallow it and send the prompt; the
        // epoch check must settle canceled with no prompt
        // written, and the session stays usable — including
        // after an idle interrupt, which must not cancel
        // the next turn.
        use agents_core::provider::AgentSessionConfig;
        let dir = std::env::temp_dir().join(format!("claude-setup-int-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let prompts = dir.join("prompts.log");
        let script = crate::write_mock_script(
            &dir,
            "claude",
            &r#"#!/bin/sh
while IFS= read -r line; do
  echo "$line" >> __PROMPTS__
  echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"hello"}]}}'
  echo '{"type":"result","subtype":"success","is_error":false,"result":"hello","session_id":"sess-setup"}'
done
"#
            .replace("__PROMPTS__", &prompts.to_string_lossy()),
        );
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let stdin_guard = session.stdin.lock().await;
        let run_session = session.clone();
        let run_tx = tx.clone();
        let run = tokio::spawn(async move { run_session.run("setup prompt", &run_tx).await });
        crate::wait_until(
            || session.running.load(Ordering::SeqCst),
            "turn never claimed",
        )
        .await;
        session.interrupt().await.unwrap();
        drop(stdin_guard);
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("setup-interrupted turn must settle")
            .unwrap()
            .unwrap();
        assert!(result.canceled, "{result:?}");
        assert!(
            !prompts.exists(),
            "prompt sent after setup interrupt: {:?}",
            std::fs::read_to_string(&prompts)
        );
        // Interrupt after settle (idle) does not cancel the
        // next turn.
        session.interrupt().await.unwrap();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(10), session.run("hi", &tx))
                .await
                .expect("next turn must settle")
                .unwrap();
        assert!(!result.canceled, "{result:?}");
        assert_eq!(result.final_text, "hello");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn idle_death_respawns_with_resume_before_next_turn() {
        // The child answers the first turn, then exits while
        // idle. The next turn must respawn (with --resume) and
        // succeed, not fail on the dead child's pipe/EOF.
        use agents_core::provider::AgentSessionConfig;
        let dir = std::env::temp_dir().join(format!("claude-idle-death-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let marker = dir.join("first-ran");
        let argv_log = dir.join("argv.log");
        let script = crate::write_mock_script(
            &dir,
            "claude",
            &format!(
                r#"#!/bin/sh
echo "$@" >> {argv}
while IFS= read -r line; do
  if [ -f {marker} ]; then
    echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"hello2"}}]}}}}'
    echo '{{"type":"result","subtype":"success","is_error":false,"result":"hello2","session_id":"sess-idle"}}'
  else
    touch {marker}
    echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"hello"}}]}}}}'
    echo '{{"type":"result","subtype":"success","is_error":false,"result":"hello","session_id":"sess-idle"}}'
    exit 0
  fi
done
"#,
                argv = argv_log.display(),
                marker = marker.display()
            ),
        );
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "hello");
        // The idle exit landed: the reader observed EOF.
        crate::wait_until(
            || session.reader_dead_generation.load(Ordering::SeqCst) != 0,
            "idle death never observed by the reader",
        )
        .await;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.run("hi again", &tx),
        )
        .await
        .expect("turn after idle death must not hang")
        .unwrap();
        assert_eq!(result.final_text, "hello2");
        assert_eq!(result.session_id, "sess-idle");
        session.close().await.unwrap();
        let logged = std::fs::read_to_string(&argv_log).unwrap();
        let spawns: Vec<&str> = logged.lines().collect();
        assert_eq!(spawns.len(), 2, "expected one respawn: {logged}");
        assert!(
            spawns[1].contains("--resume sess-idle"),
            "respawn must resume the session: {logged}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_result_criteria() {
        // Resume reconcile segment: unfinished-at-resume
        // notification, then a num_turns:0 success result.
        let mut mapper = ClaudeLineMapper::new(Some("sess-r".into()));
        mapper.feed(
            r#"{"type":"system","subtype":"task_notification","task_id":"bg1","status":"stopped","reason":"unfinished_at_resume","summary":"Background shell command didn't finish before the previous session ended","session_id":"sess-r"}"#,
            "claude",
            "t-1",
        );
        mapper.feed(
            r#"{"type":"result","subtype":"success","is_error":false,"num_turns":0,"result":"","session_id":"sess-r","usage":{"input_tokens":0,"output_tokens":0}}"#,
            "claude",
            "t-1",
        );
        assert!(mapper.saw_stale_result());
        mapper.discard_stale_result();
        assert!(!mapper.saw_result());
        assert!(mapper.usage().is_none());
        // Replayed previous text in the stale segment is stale too.
        let mut mapper = ClaudeLineMapper::new(Some("sess-r".into()));
        mapper.feed(
            r#"{"type":"system","subtype":"task_notification","task_id":"bg1","status":"stopped","reason":"unfinished_at_resume","session_id":"sess-r"}"#,
            "claude",
            "t-1",
        );
        mapper.feed(
            r#"{"type":"result","subtype":"success","is_error":false,"num_turns":0,"result":"previous","session_id":"sess-r"}"#,
            "claude",
            "t-1",
        );
        assert!(mapper.saw_stale_result());
        // A num_turns:0 result with text and no unfinished
        // notification is a local-command answer: terminal.
        let mut mapper = ClaudeLineMapper::new(None);
        mapper.feed(
            r#"{"type":"result","subtype":"success","is_error":false,"num_turns":0,"result":"local answer","session_id":"sess-r"}"#,
            "claude",
            "t-1",
        );
        assert!(!mapper.saw_stale_result());
        // Error results stay terminal even at num_turns:0.
        let mut mapper = ClaudeLineMapper::new(None);
        mapper.feed(
            r#"{"type":"result","subtype":"error","is_error":true,"num_turns":0,"result":"boom","session_id":"sess-r"}"#,
            "claude",
            "t-1",
        );
        assert!(!mapper.saw_stale_result());
        // A real turn result is never stale.
        let mut mapper = ClaudeLineMapper::new(None);
        mapper.feed(
            r#"{"type":"result","subtype":"success","is_error":false,"num_turns":1,"result":"","session_id":"sess-r","usage":{"input_tokens":10,"output_tokens":1}}"#,
            "claude",
            "t-1",
        );
        assert!(!mapper.saw_stale_result());
    }

    #[tokio::test]
    async fn resume_stale_result_does_not_swallow_first_prompt() {
        // Crash/restart with a background task pending: Claude
        // emits unfinished_at_resume notifications and a
        // num_turns:0 empty result before answering the queued
        // prompt. The first prompt must settle with its own
        // answer (not empty/0 tokens), and the next prompt must
        // not replay it (lag-by-one).
        use agents_core::provider::{AgentClient, AgentSessionConfig};
        let dir = std::env::temp_dir().join(format!("claude-resume-stale-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "claude",
            r#"#!/bin/sh
n=0
while IFS= read -r line; do
  n=$((n+1))
  if [ $n -eq 1 ]; then
    echo '{"type":"system","subtype":"task_notification","task_id":"bg1","status":"stopped","reason":"unfinished_at_resume","summary":"Background shell command did not finish","session_id":"sess-r"}'
    echo '{"type":"system","subtype":"init","session_id":"sess-r"}'
    echo '{"type":"result","subtype":"success","is_error":false,"num_turns":0,"result":"","session_id":"sess-r","usage":{"input_tokens":0,"output_tokens":0}}'
    echo '{"type":"system","subtype":"init","session_id":"sess-r"}'
    echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"charlie"}]}}'
    echo '{"type":"result","subtype":"success","is_error":false,"num_turns":1,"result":"charlie","session_id":"sess-r","usage":{"input_tokens":100,"output_tokens":2}}'
  else
    echo '{"type":"system","subtype":"init","session_id":"sess-r"}'
    echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"delta"}]}}'
    echo '{"type":"result","subtype":"success","is_error":false,"num_turns":1,"result":"delta","session_id":"sess-r","usage":{"input_tokens":110,"output_tokens":2}}'
  fi
done
"#,
        );
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let handle = agents_core::PersistenceHandle {
            provider: "claude".into(),
            session_id: "sess-r".into(),
            native_handle: None,
            metadata: None,
        };
        let session = client.resume_session(&handle, &config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.run("charlie please", &tx),
        )
        .await
        .expect("first prompt after resume must not hang")
        .unwrap();
        assert_eq!(result.final_text, "charlie");
        assert_eq!(result.usage.unwrap().input_tokens, Some(100));
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.run("delta please", &tx),
        )
        .await
        .expect("second prompt must not hang")
        .unwrap();
        assert_eq!(result.final_text, "delta");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn idle_background_wakeup_backlog_does_not_swallow_next_prompt() {
        // A background-task wakeup turn completes while idle;
        // its assistant+result sit in the lines channel. The
        // next prompt must settle with its own answer, not the
        // wakeup segment.
        use agents_core::provider::AgentSessionConfig;
        let dir = std::env::temp_dir().join(format!("claude-wakeup-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "claude",
            r#"#!/bin/sh
n=0
while IFS= read -r line; do
  n=$((n+1))
  if [ $n -eq 1 ]; then
    echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"hello"}]}}'
    echo '{"type":"result","subtype":"success","is_error":false,"num_turns":1,"result":"hello","session_id":"sess-w"}'
    echo '{"type":"system","subtype":"init","session_id":"sess-w"}'
    echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"wakeup"}]}}'
    echo '{"type":"result","subtype":"success","is_error":false,"num_turns":1,"result":"wakeup","session_id":"sess-w"}'
  else
    echo '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"hello2"}]}}'
    echo '{"type":"result","subtype":"success","is_error":false,"num_turns":1,"result":"hello2","session_id":"sess-w"}'
  fi
done
"#,
        );
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "hello");
        // The wakeup backlog (init + assistant + result)
        // landed in the lines channel.
        crate::wait_until(
            || {
                session
                    .lines
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|rx| rx.len() >= 3)
                    .unwrap_or(false)
            },
            "wakeup backlog never landed",
        )
        .await;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.run("hi again", &tx),
        )
        .await
        .expect("prompt after wakeup backlog must not hang")
        .unwrap();
        assert_eq!(result.final_text, "hello2");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn idle_reader_too_long_kills_child_and_next_turn_respawns() {
        // Reader death while idle (oversize line; child still
        // alive) must kill the group and flag respawn at once:
        // the next turn respawns and succeeds instead of being
        // sacrificed to "ended mid-turn" on a dead channel.
        use agents_core::provider::AgentSessionConfig;
        let dir = std::env::temp_dir().join(format!("claude-idle-toolong-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let marker = dir.join("first-ran");
        let pidfile = dir.join("grandchild.pid");
        let script = crate::write_mock_script(
            &dir,
            "claude",
            &format!(
                r#"#!/bin/sh
if [ -f {marker} ]; then
  while IFS= read -r line; do
    echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"hello2"}}]}}}}'
    echo '{{"type":"result","subtype":"success","is_error":false,"result":"hello2","session_id":"sess-tl"}}'
  done
else
  touch {marker}
  while IFS= read -r line; do
    echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"hello"}}]}}}}'
    echo '{{"type":"result","subtype":"success","is_error":false,"result":"hello","session_id":"sess-tl"}}'
    sleep 30 & echo $! > {pidfile}
    python3 -c 'print("x" * 70000, flush=True)'
    sleep 30
  done
fi
"#,
                marker = marker.display(),
                pidfile = pidfile.display()
            ),
        );
        let mut client = ClaudeClient::with_command(script, Vec::new());
        client.line_cap = 64 * 1024;
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "hello");
        // The grandchild pidfile lands before the oversize
        // line; reader death must then kill the group and
        // flag respawn while idle. Poll both outcomes instead
        // of sleeping past the marker window.
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        assert_pid_dead(grandchild, "reader-death kill").await;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !(session.respawn_needed.load(Ordering::SeqCst)
            && session.child.lock().unwrap().is_none())
        {
            assert!(
                std::time::Instant::now() < deadline,
                "reader death must flag respawn and take/kill the child while idle"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.run("hi again", &tx),
        )
        .await
        .expect("turn after idle reader death must not hang")
        .unwrap();
        assert_eq!(result.final_text, "hello2");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn dense_line_refused_kills_child_and_next_turn_respawns() {
        // A number-dense stdout line whose parse expansion
        // does not fit the budget is refused in the reader:
        // child killed, turn fails (never parsed), next turn
        // respawns and succeeds.
        use agents_core::provider::AgentSessionConfig;
        let dir = std::env::temp_dir().join(format!("claude-dense-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let marker = dir.join("first-ran");
        let script = crate::write_mock_script(
            &dir,
            "claude",
            &format!(
                r#"#!/usr/bin/env python3
import os, sys, json
marker = {marker:?}
if os.path.exists(marker):
    for line in sys.stdin:
        print(json.dumps({{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"hello2"}}]}}}}), flush=True)
        print(json.dumps({{"type":"result","subtype":"success","is_error":False,"result":"hello2","session_id":"sess-dense"}}), flush=True)
else:
    open(marker, "w").close()
    for line in sys.stdin:
        print(json.dumps([0] * 8000), flush=True)
"#,
                marker = marker.to_string_lossy().into_owned()
            ),
        );
        let mut client = ClaudeClient::with_command(script, Vec::new());
        let budget = ParseBudget::new(256 * 1024);
        client.parse_budget = budget.clone();
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), session.run("hi", &tx))
            .await
            .expect("dense refusal must not hang the turn")
            .unwrap_err();
        assert!(err.to_string().contains("ended mid-turn"), "{err}");
        assert_eq!(budget.used_bytes(), 0);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.run("hi again", &tx),
        )
        .await
        .expect("respawned turn must not hang")
        .unwrap();
        assert_eq!(result.final_text, "hello2");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn close_during_delayed_ensure_never_spawns_or_sends_prompt() {
        // Close lands while run/ensure is delayed (stdin
        // lock held, as by a wedged writer): the turn must
        // refuse as closed with `cancelled` left standing,
        // never spawn a successor into the closed session
        // or send the prompt.
        use agents_core::provider::AgentSessionConfig;
        let dir = std::env::temp_dir().join(format!("claude-close-ensure-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let spawns = dir.join("spawns.log");
        let prompts = dir.join("prompts.log");
        let script = crate::write_mock_script(
            &dir,
            "claude",
            &format!(
                "#!/bin/sh\necho spawn >> {spawns}\nwhile IFS= read -r line; do echo \"$line\" >> {prompts}; done\n",
                spawns = spawns.display(),
                prompts = prompts.display()
            ),
        );
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        // Hold the stdin lock so ensure_process is delayed
        // before any spawn/publish, then close under it.
        let stdin_guard = session.stdin.lock().await;
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        // Condition-wait until the turn claims `running`
        // (queued behind the held stdin lock), not a fixed
        // sleep that load can outrun or waste.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !session.running.load(Ordering::SeqCst) {
            assert!(
                std::time::Instant::now() < deadline,
                "turn never claimed running"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        session.close().await.unwrap();
        assert!(
            session.cancelled.load(Ordering::SeqCst),
            "close sets cancelled"
        );
        drop(stdin_guard);
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), run)
            .await
            .expect("closed turn must not hang")
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("session is closed"), "{err}");
        assert!(session.cancelled.load(Ordering::SeqCst));
        assert!(!session.running.load(Ordering::SeqCst));
        assert!(session.child.lock().unwrap().is_none());
        assert!(!spawns.exists(), "successor spawned into closed session");
        assert!(!prompts.exists(), "prompt sent into closed session");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn abort_mid_write_poisons_and_next_turn_respawns() {
        // A send dropped mid-frame poisons its generation,
        // kills the child, and flags respawn; the next turn
        // runs on a fresh process instead of appending to the
        // partial line.
        use agents_core::provider::AgentSessionConfig;
        let dir = std::env::temp_dir().join(format!("claude-abort-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let marker = dir.join("first-ran");
        let script = crate::write_mock_script(
            &dir,
            "claude",
            &format!(
                r#"#!/bin/sh
if [ -f {marker} ]; then
  while IFS= read -r line; do
    echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"hello2"}}]}}}}'
    echo '{{"type":"result","subtype":"success","is_error":false,"result":"hello2","session_id":"sess-abort"}}'
  done
else
  touch {marker}
  sleep 30
fi
"#,
                marker = marker.display()
            ),
        );
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        session.ensure_process().await.unwrap();
        let writes = session.writes_started.load(Ordering::SeqCst);
        let writer = {
            let session = session.clone();
            tokio::spawn(async move {
                session
                    .send_line(ClaudeSession::user_message(&"y".repeat(1024 * 1024)))
                    .await
            })
        };
        crate::wait_until(
            || session.writes_started.load(Ordering::SeqCst) > writes,
            "big write never started",
        )
        .await;
        writer.abort();
        assert!(writer.await.unwrap_err().is_cancelled());
        assert_eq!(
            session.write_poisoned_generation.load(Ordering::SeqCst),
            session.generation.load(Ordering::SeqCst)
        );
        assert!(session.respawn_needed.load(Ordering::SeqCst));
        assert!(session.child.lock().unwrap().is_none());
        // A further send on the poisoned generation refuses.
        let err = session
            .send_line(ClaudeSession::user_message("hi"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("poisoned"), "{err}");
        let (tx, _rx) = agents_core::agent_event_channel();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(5), session.run("hi", &tx))
                .await
                .expect("respawned turn must not hang")
                .unwrap();
        assert_eq!(result.final_text, "hello2");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn task_tables_capped_and_terminal_tasks_pruned() {
        let mut mapper = ClaudeLineMapper::new(None);
        for i in 0..(MAX_CLAUDE_TASKS + 50) {
            let line = format!(
                r#"{{"type":"system","subtype":"task_started","task_id":"t{i}","tool_use_id":"tu{i}","task_type":"local_agent","description":"{}"}}"#,
                "x".repeat(MAX_TASK_TEXT_BYTES + 100)
            );
            mapper.feed(&line, "claude", "turn-1");
        }
        assert_eq!(mapper.tasks.tasks.len(), MAX_CLAUDE_TASKS);
        assert!(mapper.tasks.aliases.len() <= MAX_CLAUDE_TASK_ALIASES);
        assert!(
            mapper
                .tasks
                .tasks
                .values()
                .all(|t| t.description.len() <= MAX_TASK_TEXT_BYTES),
            "descriptions truncated"
        );
        // Complete one, then a new declaration prunes the
        // terminal task instead of being refused forever.
        mapper.feed(
            r#"{"type":"system","subtype":"task_notification","task_id":"t0","status":"completed"}"#,
            "claude",
            "turn-1",
        );
        mapper.feed(
            r#"{"type":"system","subtype":"task_started","task_id":"fresh","tool_use_id":"tuf","task_type":"local_agent","description":"new"}"#,
            "claude",
            "turn-1",
        );
        assert!(mapper.tasks.tasks.contains_key("fresh"));
        assert!(!mapper.tasks.tasks.contains_key("t0"));
    }

    #[test]
    fn task_tool_call_id_capped_like_alias() {
        // A 1 MiB tool_use_id was refused as an alias key
        // but retained verbatim in TaskInfo and re-emitted
        // in every descriptor frame.
        let mut mapper = ClaudeLineMapper::new(None);
        let line = format!(
            r#"{{"type":"system","subtype":"task_started","task_id":"t1","tool_use_id":"{}","task_type":"local_agent","description":"work"}}"#,
            "x".repeat(1024 * 1024)
        );
        let events = mapper.feed(&line, "claude", "turn-1");
        assert_eq!(mapper.tasks.tasks["t1"].tool_call_id, None);
        assert!(mapper.tasks.aliases.is_empty());
        let descriptor = events.iter().find_map(|event| match event {
            AgentStreamEvent::ProviderSubagent { event, .. } if event["kind"] == "descriptor" => {
                Some(event)
            }
            _ => None,
        });
        let descriptor = descriptor.expect("descriptor emitted");
        assert!(
            descriptor["descriptor"]["toolCallId"].is_null(),
            "{descriptor}"
        );
        // At-cap ids still route and report.
        let at_cap = "y".repeat(MAX_TASK_ID_BYTES);
        let line = format!(
            r#"{{"type":"system","subtype":"task_started","task_id":"t2","tool_use_id":"{at_cap}","task_type":"local_agent","description":"work"}}"#
        );
        mapper.feed(&line, "claude", "turn-1");
        assert_eq!(
            mapper.tasks.tasks["t2"].tool_call_id.as_deref(),
            Some(at_cap.as_str())
        );
        assert_eq!(
            mapper.tasks.aliases.get(&at_cap).map(String::as_str),
            Some("t2")
        );
    }

    #[tokio::test]
    async fn abort_run_kills_group_and_next_turn_respawns() {
        // Aborting the turn future dropped the lines
        // receiver behind a live, silent child: every later
        // turn was refused as already-running. The receiver
        // guard group-kills and flags respawn instead, so
        // the next turn runs on a fresh process.
        use agents_core::provider::AgentSessionConfig;
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("first-ran");
        let pidfile = dir.path().join("grandchild.pid");
        let script = crate::write_mock_script(
            dir.path(),
            "claude",
            &format!(
                r#"#!/bin/sh
if [ -f {marker} ]; then
  while IFS= read -r line; do
    echo '{{"type":"assistant","message":{{"role":"assistant","content":[{{"type":"text","text":"hello2"}}]}}}}'
    echo '{{"type":"result","subtype":"success","is_error":false,"result":"hello2","session_id":"sess-abort-run"}}'
  done
else
  touch {marker}
  sleep 30 & echo $! > {pidfile}
  sleep 30
fi
"#,
                marker = marker.display(),
                pidfile = pidfile.display()
            ),
        );
        let client = ClaudeClient::with_command(script, Vec::new());
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.make_session(&config, None).unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let task = tokio::spawn(async move { run_session.run("hi", &tx).await });
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(session.respawn_needed.load(Ordering::SeqCst));
        assert!(session.child.lock().unwrap().is_none());
        assert!(!session.running.load(Ordering::SeqCst));
        assert_pid_dead(grandchild, "abort").await;
        let (tx, _rx) = agents_core::agent_event_channel();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(5), session.run("hi", &tx))
                .await
                .expect("respawned turn must not hang")
                .unwrap();
        assert_eq!(result.final_text, "hello2");
        session.close().await.unwrap();
    }
}
