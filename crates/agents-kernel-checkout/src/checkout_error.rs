//! Port of `toCheckoutError` from
//! `packages/server/src/server/checkout-git-utils.ts`. TS discriminates by
//! `instanceof`; at the napi boundary the caller passes the class tag
//! explicitly (`not_git_repo`, `merge_conflict` — both TS conflict classes
//! map to `MERGE_CONFLICT` — or `None` for a plain `Error`/`unknown` value).

use serde_json::{json, Value};

/// `toCheckoutError(error)` with the instanceof tag made explicit.
pub fn to_checkout_error(kind: Option<&str>, message: &str) -> Value {
    let code = match kind {
        Some("not_git_repo") => "NOT_GIT_REPO",
        Some("merge_conflict") => "MERGE_CONFLICT",
        _ => "UNKNOWN",
    };
    json!({ "code": code, "message": message })
}
