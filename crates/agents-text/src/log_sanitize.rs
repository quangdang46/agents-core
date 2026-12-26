//! Terminal-injection-safe rendering for log/display fields.
//! Untrusted ids, paths, plugin/provider errors must not forge
//! log lines or drive the operator's terminal (ESC/OSC/CR,
//! C1 controls, bidi overrides). Escapes stay visible.

use std::fmt::{self, Write as _};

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
                let _ = write!(out, "\\u{{{:x}}}", c as u32);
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
    log_field_capped(input, max_bytes).to_string()
}

/// Borrowed capped sink for one log/display field: renders
/// the sanitized prefix straight into the caller's formatter
/// (a `format!`/`eprintln!` argument, a list being built), so
/// a megabyte field is never cloned or fully sanitized just
/// to keep a bounded prefix. The walk stops at the cap.
#[derive(Debug, Clone, Copy)]
pub struct SanitizedLogField<'a> {
    input: &'a str,
    max_bytes: usize,
}

/// [`SanitizedLogField`] with the default log-field cap.
pub fn log_field(input: &str) -> SanitizedLogField<'_> {
    log_field_capped(input, 512)
}

/// [`SanitizedLogField`] with a caller-chosen prefix cap
/// (the truncation marker rides past it).
pub fn log_field_capped(input: &str, max_bytes: usize) -> SanitizedLogField<'_> {
    SanitizedLogField { input, max_bytes }
}

impl fmt::Display for SanitizedLogField<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        enum Piece {
            Static(&'static str),
            Char(char),
            Unicode(char),
        }
        impl Piece {
            fn len(&self) -> usize {
                match self {
                    Piece::Static(text) => text.len(),
                    Piece::Char(c) => c.len_utf8(),
                    // `\u{...}`: 4 fixed bytes plus hex digits.
                    Piece::Unicode(c) => {
                        let mut value = *c as u32;
                        let mut digits = 1;
                        while value >= 16 {
                            value /= 16;
                            digits += 1;
                        }
                        4 + digits
                    }
                }
            }
            fn write_to(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    Piece::Static(text) => f.write_str(text),
                    Piece::Char(c) => f.write_char(*c),
                    Piece::Unicode(c) => write!(f, "\\u{{{:x}}}", *c as u32),
                }
            }
        }
        let mut written = 0usize;
        for c in self.input.chars() {
            let piece = match c {
                '\n' => Piece::Static("\\n"),
                '\r' => Piece::Static("\\r"),
                '\t' => Piece::Static("\\t"),
                '\u{1b}' => Piece::Static("\\x1b"),
                c if c.is_control()
                    || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}'
                        | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') =>
                {
                    Piece::Unicode(c)
                }
                c => Piece::Char(c),
            };
            if written + piece.len() > self.max_bytes {
                return f.write_str("…[truncated]");
            }
            written += piece.len();
            piece.write_to(f)?;
        }
        Ok(())
    }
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

    #[test]
    fn borrowed_sink_matches_capped_string() {
        // The sink renders into a caller's formatter without
        // cloning the field first; output is byte-identical
        // to the owned capped form, escapes and marker
        // included, at exact-fit and over-cap sizes.
        for (input, cap) in [
            ("short", 512),
            ("a\u{1b}b\nc\u{85}d", 512),
            ("\u{1b}\u{1b}\u{1b}", 8),
            ("\u{1b}\u{1b}\u{1b}", 9),
        ] {
            assert_eq!(
                format!("[{}]", log_field_capped(input, cap)),
                format!("[{}]", sanitize_log_field_capped(input, cap)),
                "{input:?} cap {cap}"
            );
        }
        assert_eq!(log_field("x").to_string(), "x");
        let long = "x".repeat(100_000);
        assert_eq!(log_field(&long).to_string(), sanitize_log_field(&long));
    }
}
