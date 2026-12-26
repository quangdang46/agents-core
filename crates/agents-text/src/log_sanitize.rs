//! Terminal-injection-safe rendering for log/display fields.
//! Untrusted ids, paths, plugin/provider errors must not forge
//! log lines or drive the operator's terminal (ESC/OSC/CR,
//! C1 controls, bidi overrides). Escapes stay visible.

pub fn sanitize_log(input: &str, multiline: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for c in input.chars() {
        match c {
            '\n' if multiline => out.push('\n'),
            '\t' if multiline => out.push('\t'),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{1b}' => out.push_str("\\x1b"),
            c if c.is_control()
                || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}'
                    | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') =>
            {
                out.push_str(&format!("\\u{{{:x}}}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// Single-line field: newline/tab escaped too. Output is
/// capped: callers pass planted ids/errors that can be
/// megabytes, and a log field never needs more than a
/// bounded prefix plus a truncation marker.
pub fn sanitize_log_field(input: &str) -> String {
    sanitize_log_field_capped(input, 512)
}

/// [`sanitize_log_field`] with a caller-chosen prefix cap
/// (the truncation marker rides past it): human display
/// fields cap larger than log fields, body text does not
/// cap at all. The walk stops at the cap, so a megabyte
/// field costs a bounded prefix, not a full sanitized
/// copy.
pub fn sanitize_log_field_capped(input: &str, max_bytes: usize) -> String {
    let mut out = String::with_capacity(input.len().min(max_bytes));
    for c in input.chars() {
        let piece = match c {
            '\n' => "\\n".to_string(),
            '\r' => "\\r".to_string(),
            '\t' => "\\t".to_string(),
            '\u{1b}' => "\\x1b".to_string(),
            c if c.is_control()
                || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}'
                    | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') =>
            {
                format!("\\u{{{:x}}}", c as u32)
            }
            c => c.to_string(),
        };
        if out.len() + piece.len() > max_bytes {
            out.push_str("…[truncated]");
            return out;
        }
        out.push_str(&piece);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_terminal_injection() {
        let hostile = "a\u{1b}]8;;http://x\u{7}b\rc\nd\u{85}e\u{202e}f";
        let out = sanitize_log_field(hostile);
        assert!(!out.contains('\u{1b}'));
        assert!(!out.contains('\r'));
        assert!(!out.contains('\n'));
        assert!(out.contains("\\x1b"));
        assert!(out.contains("\\u{85}"));
        assert!(out.contains("\\u{202e}"));
        assert_eq!(sanitize_log("a\nb\tc", true), "a\nb\tc");
    }

    #[test]
    fn field_output_is_capped() {
        let out = sanitize_log_field(&"x".repeat(100_000));
        assert!(out.len() <= 512 + "…[truncated]".len(), "{}", out.len());
        assert!(out.ends_with("…[truncated]"));
        assert_eq!(sanitize_log_field("short"), "short");
        // Caller cap: exact fit carries no marker, one byte
        // over truncates with it, escapes count expanded.
        assert_eq!(
            sanitize_log_field_capped(&"x".repeat(8192), 8192).len(),
            8192
        );
        let out = sanitize_log_field_capped(&"x".repeat(8193), 8192);
        assert!(out.len() <= 8192 + "…[truncated]".len(), "{}", out.len());
        assert!(out.ends_with("…[truncated]"));
        let out = sanitize_log_field_capped(&"\u{1b}".repeat(3000), 8192);
        assert!(!out.contains('\u{1b}'));
        assert!(out.ends_with("…[truncated]"));
    }
}
