//! Schedule kernel helpers.
//!
//! Split out of `paseo-core-protocol` as a kernel domain (issue #4):
//! pure move, no behavior change. `paseo-core-protocol` re-exports
//! these modules so contract tests keep compiling unchanged.
//! `schedule_cron` joined once `js_date` moved to the
//! `agents-kernel-js` leaf, so this crate depends only on that leaf
//! and other crates may depend on it directly when converging
//! duplicate cron logic.

pub mod cadence;
pub mod cron_expression;
pub mod schedule_cron;
