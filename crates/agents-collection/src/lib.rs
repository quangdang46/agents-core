//! Collection/data kernel helpers.
//!
//! Split out of `paseo-core-protocol` (Refs #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod collection_query;
pub mod collection_reducer;
pub mod fetch_page;
pub mod pagination_cursor;
pub mod record_patch;
pub mod shallow_equal;
pub mod sortable_pager;
pub mod versioned_collection;
