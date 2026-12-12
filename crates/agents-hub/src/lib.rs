//! Hub kernel helpers.
//!
//! Split out of `paseo-core-protocol` (issue #4): pure move, no
//! behavior change; only the JS-text import paths point at the JS
//! kernel leaf. `paseo-core-protocol` re-exports these modules so
//! contract tests keep compiling.

pub mod hub_failure_advice;
pub mod hub_origin;
pub mod hub_problem;
pub mod hub_run_inputs;
pub mod hub_starter_agent;
