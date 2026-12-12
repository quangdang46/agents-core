//! Legacy-compat and test-util kernel helpers.
//!
//! Split out of `paseo-core-protocol` (Refs #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod legacy_rewind_epoch;
pub mod send_while_running_stuck_test_utils;
pub mod temp_github_repo;
pub mod test_utils_platform;
