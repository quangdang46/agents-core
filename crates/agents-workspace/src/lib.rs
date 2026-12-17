//! Workspace kernel helpers.
//!
//! Split out of `agents-protocol` (Refs #4): pure move, no
//! behavior change. `agents-protocol` re-exports these
//! modules so contract tests keep compiling.

pub use agents_fs::sha256;
pub mod workspace_automation_gate;
pub mod workspace_bootstrap_dedupe;
pub mod workspace_git_metadata;
pub mod workspace_labels;
pub mod workspace_registry_model;
pub mod workspace_script_runtime_store;
pub mod workspace_service_env;
pub mod worktree_create_input;
pub mod worktree_errors;
