//! Port of `toWorktreeWireError` from
//! `packages/server/src/server/worktree-errors.ts`. TS discriminates by
//! `instanceof` on error classes; at the napi boundary the caller passes the
//! class tag explicitly (`branch_already_checked_out`,
//! `missing_checkout_target`, `unknown_branch`, or `None` for a plain
//! `Error`/`unknown` value, whose message comes from
//! `agents_kernel_js::js_text::js_value_to_string`).

use serde_json::{json, Value};

/// `toWorktreeWireError(error)` with the instanceof tag made explicit.
pub fn to_worktree_wire_error(kind: Option<&str>, message: &str) -> Value {
    let code = match kind {
        Some("branch_already_checked_out") => "branch_already_checked_out",
        Some("missing_checkout_target") => "missing_checkout_target",
        Some("unknown_branch") => "unknown_branch",
        _ => "unknown",
    };
    json!({ "code": code, "message": message })
}
