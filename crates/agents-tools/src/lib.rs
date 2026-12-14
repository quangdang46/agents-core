//! Tool kernel helpers.
//!
//! Split out of `agents-protocol` as a kernel domain (issue #4):
//! pure move, no behavior change. `agents-protocol` re-exports
//! these modules so contract tests keep compiling unchanged. This
//! leaf depends only on `serde`/`serde_json`; `agent_labels` lives here
//! because the unattended-permission policy reads parent ids from
//! labels, and both are tool-policy surface.

pub mod agent_labels;
pub mod agents_tool_policy;
pub mod agents_tool_presentation_detail_sections;
pub mod tool_name_normalization;
pub mod tools_config;
pub mod unattended_permission_policy;
