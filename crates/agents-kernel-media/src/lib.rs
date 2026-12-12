//! Media/usage kernel helpers.
//!
//! Split out of `paseo-core-protocol` (Refs #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod audio_utils;
pub mod image_dimensions;
pub mod legacy_usage_icons;
pub mod source_row;
pub mod usage_presentation;
