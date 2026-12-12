//! Provider kernel helpers.
//!
//! Split out of `paseo-core-protocol` (issue #4): pure move, no
//! behavior change; only the JS import paths point at the JS
//! kernel leaf. `provider_switch_handoff_context` stays in the
//! protocol kernel because it depends on `activity_curator`.
//! `paseo-core-protocol` re-exports these modules so contract
//! tests keep compiling.

pub mod provider_history_plan;
pub mod provider_history_timestamps;
pub mod provider_model_normalize;
pub mod provider_options;
pub mod provider_snapshot_codec;
pub mod provider_usage_env;
pub mod stale_provider_session_error;
