//! Binary frame kernel helpers.
//!
//! Split out of `agents-protocol` (Refs #4): pure move, no
//! behavior change. `agents-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod binary_frame_demux;
pub mod diff_batches;
pub mod diff_frame;
pub mod file_transfer_frame;
