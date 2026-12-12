//! Git kernel helpers.
//!
//! Split out of `paseo-core-protocol` (Refs #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod git_metadata_event_rules;
pub mod git_process_policy;
pub mod git_quoted_path;
pub mod git_rev_parse_path;
