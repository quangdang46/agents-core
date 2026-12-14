//! Checkout kernel helpers.
//!
//! Split out of `agents-protocol` (issue #4): pure move, no
//! behavior change. `agents-protocol` re-exports these modules
//! so contract tests keep compiling.

pub mod change_request_checkout;
pub mod checkout_error;
pub mod checkout_git_utils;
pub mod checkout_status_projection;
