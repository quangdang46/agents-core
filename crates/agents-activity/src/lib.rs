//! Activity/timeline kernel helpers.
//!
//! Split out of `agents-protocol` (Refs #4): pure move, no
//! behavior change. `agents-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod acp_tool_call_detail;
pub mod activity_curator;
pub mod agent_stream_coalescer;
pub mod agent_timeline_content;
pub mod claude_hook_activity;
pub mod provider_switch_handoff_context;
pub mod tool_call_parsers;
