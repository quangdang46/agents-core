//! Highlight kernel helpers.
//!
//! Split out of `agents-protocol` (issue #4): pure move, no
//! behavior change. `agents-protocol` re-exports these modules
//! so contract tests keep compiling. Pure data/resolve helpers
//! only; rendering stays a UI-consumer concern.

pub mod highlight_colors;
pub mod highlight_parsers;
pub mod highlight_themes;
