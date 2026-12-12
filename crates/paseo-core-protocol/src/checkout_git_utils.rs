//! Pure subset of `packages/server/src/server/checkout-git-utils.ts`.
//!
//! `resolveCheckoutGitDir` is async git IO and stays TS. The pure/env/error
//! mapping surface is ported here (`READ_ONLY_GIT_ENV`, `toCheckoutError`
//! re-exported via existing `checkout_error`).

use serde_json::{json, Value};

pub fn read_only_git_env() -> Value {
    json!({ "GIT_OPTIONAL_LOCKS": "0" })
}

pub fn to_checkout_error(kind: Option<&str>, message: &str) -> Value {
    crate::checkout_error::to_checkout_error(kind, message)
}
