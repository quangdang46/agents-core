//! Plugin kernel helpers.
//!
//! Split out of `paseo-core-protocol` as a kernel domain (issue #4):
//! pure move, no behavior change. `paseo-core-protocol` re-exports
//! these modules so contract tests keep compiling unchanged. The
//! only edits in moved files are import paths for sibling kernel
//! domains (forge git-remote parsing, host route frame budget, JS
//! text semantics).

pub mod plugin_frame;
pub mod plugin_overview;
pub mod plugin_provider_options;
pub mod plugin_refs;
pub mod plugin_registry;
pub mod plugin_session_identity;
pub mod plugin_source_reference;
pub mod plugin_update_preview;
