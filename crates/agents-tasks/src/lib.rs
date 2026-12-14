//! Task kernel helpers.
//!
//! Split out of `agents-protocol` as a kernel domain (issue #4):
//! pure move, no behavior change. `agents-protocol` re-exports
//! these modules so contract tests keep compiling unchanged. This
//! leaf has no SQLite dependency, so other crates may depend on it
//! directly when converging duplicate task logic.

pub mod background_work;
pub mod task_graph;
pub mod workflow_machine;
