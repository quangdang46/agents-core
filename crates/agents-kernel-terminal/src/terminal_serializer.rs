//! Port of the pure string assembly in
//! `packages/server/src/terminal/terminal-serializer.ts`.
//!
//! The xterm SerializeAddon output is the transport, not ported here;
//! what is pure (and unit-testable) is the appended cursor-position
//! restore and the additional-modes suffix built from xterm's internal
//! services. Tail string in, tail string out.

/// `` `\x1b[{cursorY+1};{cursorX+1}H` `` when the cursor column is inside
/// the grid; empty when xterm clamped a pending-wrap column (x == cols).
pub fn terminal_cursor_position_restore(cursor_x: i64, cursor_y: i64, cols: i64) -> String {
    if cursor_x < cols {
        format!("\u{1b}[{};{}H", cursor_y + 1, cursor_x + 1)
    } else {
        String::new()
    }
}

/// `serializeAdditionalModes` over explicit internal-service facts:
/// mouse encoding ("" | "SGR" | "SGR_PIXELS" | other), cursor hidden,
/// cursor style ("block" | "underline" | "bar" | unset), cursor blink.
pub fn serialize_additional_modes(
    mouse_encoding: &str,
    cursor_hidden: bool,
    cursor_style: Option<&str>,
    cursor_blink: bool,
) -> String {
    let mouse = match mouse_encoding {
        "SGR" => "\u{1b}[?1006h",
        "SGR_PIXELS" => "\u{1b}[?1016h",
        _ => "",
    };
    let visibility = format!("{mouse}\u{1b}[?25{}", if cursor_hidden { "l" } else { "h" });
    let Some(style_name) = cursor_style else {
        return visibility;
    };
    let style = match style_name {
        "block" => 2,
        "underline" => 4,
        "bar" => 6,
        _ => return visibility,
    };
    format!(
        "{visibility}\u{1b}[{} q",
        style - if cursor_blink { 1 } else { 0 }
    )
}

/// The full pure tail the serializer appends after the addon output.
pub fn terminal_serialize_tail(
    cursor_x: i64,
    cursor_y: i64,
    cols: i64,
    mouse_encoding: &str,
    cursor_hidden: bool,
    cursor_style: Option<&str>,
    cursor_blink: bool,
) -> String {
    format!(
        "{}{}",
        terminal_cursor_position_restore(cursor_x, cursor_y, cols),
        serialize_additional_modes(mouse_encoding, cursor_hidden, cursor_style, cursor_blink)
    )
}
