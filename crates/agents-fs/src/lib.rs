//! Filesystem kernel helpers.
//!
//! Split out of `paseo-core-protocol` as a kernel domain (issue #4):
//! pure move, no behavior change. `paseo-core-protocol` re-exports
//! these modules so contract tests keep compiling, and `agents-core`
//! depends on this leaf crate directly (no bundled SQLite) for the
//! single atomic-write implementation.

pub mod atomic_file;
pub mod path_utils;
pub mod project_dir_name;
