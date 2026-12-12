//! Timeline and message-queue kernel store.
//!
//! Split out of `paseo-core-protocol` as the first kernel domain
//! (issue #4): pure move, no behavior change. `paseo-core-protocol`
//! re-exports these modules so contract tests and existing consumers
//! keep compiling unchanged.

pub mod assistant_entry_merge;
pub mod assistant_message;
pub use agents_kernel_js::js_text;
pub mod queue_store;
pub mod source_row;
pub mod timeline_backend;
pub mod timeline_identity;
pub mod timeline_projection;
pub mod timeline_prompt_index;
pub mod timeline_turn;
pub mod tool_call_merge;
