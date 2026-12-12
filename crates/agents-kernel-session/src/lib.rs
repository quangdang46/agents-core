//! Session/message kernel helpers.
//!
//! Split out of `paseo-core-protocol` (Refs #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod client_message_id;
pub mod finish_notification;
pub mod message_defaults;
pub mod notification_preferences;
pub mod prompt_attachments;
pub mod relationship_retry;
pub mod report_tracker;
pub mod sequence_state;
pub mod session_admission;
pub mod subscription_replies;
pub mod system_prompt;
