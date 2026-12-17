//! Text/data kernel helpers.
//!
//! Split out of `agents-protocol` (Refs #4): pure move, no
//! behavior change. `agents-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod base64_codec;
pub mod display_model;
pub mod duration;
pub mod error_utils;
pub mod js_scanner;
pub mod json_render;
pub mod json_sanitize;
pub mod log_sanitize;
pub mod scan_slice;
pub mod text_match;
pub mod yaml_stringify;
