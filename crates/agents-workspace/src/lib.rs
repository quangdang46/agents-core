//! Workspace kernel helpers.
//!
//! Split out of `paseo-core-protocol` (Refs #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod sha256;
pub mod workspace_automation_gate;
pub mod workspace_bootstrap_dedupe;
pub mod workspace_git_metadata;
pub mod workspace_labels;
pub mod workspace_registry_model;
pub mod workspace_script_runtime_store;
pub mod workspace_service_env;
pub mod worktree_create_input;
pub mod worktree_errors;
