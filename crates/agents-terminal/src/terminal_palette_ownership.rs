//! Port of the pure decision in
//! `packages/server/src/terminal/terminal-palette-ownership.ts`.
//!
//! Ownership identity (WeakMap) cannot cross napi; the port takes
//! `owns: bool` explicitly, same shape as `terminal_size_ownership`.
//! Palette equality comes from the ported `terminal_palette` module.

use serde_json::Value;

/// `applyTerminalPalette` decision:
/// (accepted, claims_ownership, send_palette).
pub fn terminal_palette_decision(
    intent: Option<&str>,
    owns: bool,
    current_colors: Option<&Value>,
    request_colors: &Value,
) -> (bool, bool, bool) {
    let resolved = intent.unwrap_or("claim");
    if resolved == "update" && !owns {
        return (false, false, false);
    }
    let current = crate::terminal_palette::resolve_terminal_palette(current_colors);
    let next = crate::terminal_palette::resolve_terminal_palette(Some(request_colors));
    let send = !crate::terminal_palette::terminal_palettes_equal(&current, &next);
    (true, resolved == "claim", send)
}
