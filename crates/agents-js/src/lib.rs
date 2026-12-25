//! JavaScript semantics kernel helpers.
//!
//! Split out as a leaf crate (only `serde_json`) (issue #4): `js_text` came
//! from `agents-timeline` and `js_date` from
//! `agents-protocol`, pure moves with no behavior change. The
//! old crates re-export both modules so contract tests and existing
//! `crate::js_text` / `crate::js_date` paths keep compiling
//! unchanged, and leaf crates such as `agents-schedule` can
//! depend on JS Date semantics without pulling in the SQLite store.

pub mod js_date;
pub mod js_text;
pub mod js_url;
pub mod parse_budget;
