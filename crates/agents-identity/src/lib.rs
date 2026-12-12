//! Project/workspace identity kernel helpers.
//!
//! Split out of `paseo-core-protocol` (Refs #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod project_key;
pub mod repository_directory;
pub mod resolve_workspace_id;
