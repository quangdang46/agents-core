//! Filesystem kernel helpers.
//!
//! Split out of `agents-protocol` as a kernel domain (issue #4):
//! pure move, no behavior change. `agents-protocol` re-exports
//! these modules so contract tests keep compiling, and `agents-core`
//! depends on this leaf crate directly (no bundled SQLite) for the
//! single atomic-write implementation. [`file_lock`] adds the
//! advisory-flock primitive (daemon home lock, locked JSON store
//! updates) on the same leaf.

pub mod atomic_file;
pub mod file_lock;
pub mod path_utils;
pub mod private_dir;
pub mod project_dir_name;
pub mod regular_file;
pub mod sha256;

pub use private_dir::{ensure_private_dir, ensure_private_parents};
