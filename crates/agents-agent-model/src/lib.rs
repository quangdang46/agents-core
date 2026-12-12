//! Agent kernel helpers.
//!
//! Split out of `paseo-core-protocol` (Refs #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod agent_archive;
pub mod agent_attention_notification;
pub mod agent_attention_policy;
pub mod agent_configuration_validator;
pub mod agent_deep_link;
pub mod agent_hook_state;
pub mod agent_message_guidance;
pub mod agent_message_submitted;
pub mod agent_metrics;
pub mod agent_state_bucket;
pub mod agent_title_limits;
pub mod create_agent_intent;
pub mod create_agent_mode;
pub mod create_agent_title;
pub mod lifecycle_reasons;
