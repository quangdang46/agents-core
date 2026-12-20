//! Port of the pure decision in
//! `packages/server/src/terminal/terminal-size-ownership.ts`.
//!
//! The owner identity itself lives in a `WeakMap<TerminalSession, WeakRef>`;
//! that object identity cannot cross the napi boundary. This port models
//! ownership as explicit booleans: whether the caller currently owns the
//! terminal, and whether the request is a claim or an update. The
//! `applyTerminalSize` decision (accept/reject + claim + resize needed) is
//! the pure part.

/// `resolveTerminalSizeIntent`; absent intent defaults to `"claim"`.
/// COMPAT(terminalSizeOwnership): added in v0.2.6, remove after
/// 2027-06-01.
pub fn resolve_terminal_size_intent(intent: Option<&str>) -> &'static str {
    match intent {
        Some("update") => "update",
        // "claim", undefined, or anything else -> TS returns intent verbatim
        // when truthy; only "claim"/"update" are in the type. Default claim.
        _ => "claim",
    }
}

/// Whether `applyTerminalSize` accepts the request.
/// `intent === "update"` requires current ownership; `"claim"` always accepts.
pub fn terminal_size_request_accepted(intent: Option<&str>, owns: bool) -> bool {
    if resolve_terminal_size_intent(intent) == "update" {
        owns
    } else {
        true
    }
}

/// Whether a resize must be sent: both rows and cols must be checked
/// against the current size.
pub fn terminal_size_needs_resize(
    current_rows: i64,
    current_cols: i64,
    rows: i64,
    cols: i64,
) -> bool {
    current_rows != rows || current_cols != cols
}

/// The full `applyTerminalSize` decision as (accepted, claims_ownership, send_resize).
pub fn terminal_size_decision(
    intent: Option<&str>,
    owns: bool,
    current_rows: i64,
    current_cols: i64,
    rows: i64,
    cols: i64,
) -> (bool, bool, bool) {
    let resolved = resolve_terminal_size_intent(intent);
    if resolved == "update" && !owns {
        return (false, false, false);
    }
    let send = terminal_size_needs_resize(current_rows, current_cols, rows, cols);
    (true, resolved == "claim", send)
}
