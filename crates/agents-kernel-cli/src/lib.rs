//! CLI kernel helpers.
//!
//! Split out of `paseo-core-protocol` (issue #4): pure move, no
//! behavior change; only the JS-text import paths point at the JS
//! kernel leaf. `paseo-core-protocol` re-exports these modules so
//! contract tests keep compiling.

pub mod cli_dispatch;
pub mod cli_duration;
pub mod cli_output;
pub mod cli_project_row;
pub mod cli_provider_model;
pub mod cli_table;
pub mod cli_workspace_row;
