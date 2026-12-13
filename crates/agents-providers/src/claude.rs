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

use agents_core::provider::{AgentStreamEvent, AgentUsage};
use agents_core::{TimelineItem, TimelineKind};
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
    TurnResult {
        session_id: Option<String>,
        text: Option<String>,
        is_error: bool,
        num_turns: Option<u64>,
        total_cost_usd: Option<f64>,
        usage: Option<AgentUsage>,
    },
}

/// Parse one stream-json line into the events it carries.
/// Unparseable lines and unknown message types produce no events.
pub fn parse_stream_json_line(line: &str) -> Vec<ClaudeStreamEvent> {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return Vec::new();
    };
    let Some(kind) = value.get("type").and_then(|t| t.as_str()) else {
        return Vec::new();
    };
    match kind {
        "system" => vec![ClaudeStreamEvent::System {
            session_id: value
                .get("session_id")
                .and_then(|v| v.as_str())
                .map(str::to_string),
        }],
        "assistant" | "user" => parse_message_blocks(&value),
        "result" => vec![ClaudeStreamEvent::TurnResult {
            session_id: value
                .get("session_id")
                .and_then(|v| v.as_str())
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
            usage: parse_usage(&value),
        }],
        "stream_event" => parse_partial_event(&value),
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
        (a, b) => Some(a.unwrap_or(0) + b.unwrap_or(0)),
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

fn parse_message_blocks(value: &Value) -> Vec<ClaudeStreamEvent> {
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
    match mode {
        Some("plan") => args.extend(["--permission-mode".into(), "plan".into()]),
        Some("acceptEdits") => args.extend(["--permission-mode".into(), "acceptEdits".into()]),
        Some("bypassPermissions") => {
            args.extend(["--permission-mode".into(), "bypassPermissions".into()])
        }
        _ => {}
    }
    if let Some(id) = resume_session_id {
        args.push("--resume".to_string());
        args.push(id.to_string());
    }
    args
}

/// Feeds stream-json lines into core stream events, accumulating the final
/// text and capturing the provider session id for resume.
pub struct ClaudeLineMapper {
    session_id: Option<String>,
    final_text: String,
    usage: Option<AgentUsage>,
    is_error: bool,
    error_text: Option<String>,
}

impl ClaudeLineMapper {
    pub fn new(resume_session_id: Option<String>) -> Self {
        ClaudeLineMapper {
            session_id: resume_session_id,
            final_text: String::new(),
            usage: None,
            is_error: false,
            error_text: None,
        }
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

    /// Map one stdout line to core events.
    pub fn feed(&mut self, line: &str, provider: &str, turn_id: &str) -> Vec<AgentStreamEvent> {
        let mut out = Vec::new();
        for event in parse_stream_json_line(line) {
            match event {
                ClaudeStreamEvent::System { session_id } => {
                    if session_id.is_some() {
                        self.session_id = session_id;
                    }
                }
                ClaudeStreamEvent::AssistantText { text }
                | ClaudeStreamEvent::PartialAssistantText { text } => {
                    self.final_text.push_str(&text);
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
                    usage,
                    ..
                } => {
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
                        self.final_text = text;
                    }
                }
            }
        }
        out
    }
}

fn timeline_event(provider: &str, turn_id: &str, kind: TimelineKind) -> AgentStreamEvent {
    AgentStreamEvent::Timeline {
        item: TimelineItem::new(Some(turn_id.to_string()), kind),
        provider: provider.to_string(),
        turn_id: Some(turn_id.to_string()),
        timestamp: None,
        turn_metrics: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
