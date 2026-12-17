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

/// Single-line field: newline/tab escaped too.
pub fn sanitize_log_field(input: &str) -> String {
    sanitize_log(input, false)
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
}
