//! Port of the pure line-range + ANSI decisions in
//! `packages/server/src/terminal/terminal-capture.ts`.
//!
//! The xterm buffer and the `strip-ansi` package are not ported; the
//! caller supplies the raw (already trimEnd'ed) line texts and the
//! stripAnsi flag, and this port resolves the index range and applies
//! the same ANSI stripping rules (ESC[..final-byte sequences, OSC,
//! and single-char escapes) that `strip-ansi` removes.

/// `resolveCaptureLineIndex`.
pub fn resolve_capture_line_index(
    line_number: Option<i64>,
    total_lines: i64,
    fallback_start: bool,
) -> i64 {
    if total_lines == 0 {
        return if fallback_start { 0 } else { -1 };
    }
    let default_index = if fallback_start { 0 } else { total_lines - 1 };
    let Some(line_number) = line_number else {
        return default_index;
    };
    let resolved = if line_number < 0 {
        total_lines + line_number
    } else {
        line_number
    };
    if resolved < 0 {
        0
    } else if resolved >= total_lines {
        total_lines - 1
    } else {
        resolved
    }
}

/// `strip-ansi` equivalent for the sequence shapes xterm emits:
/// CSI (`ESC[` ... final byte 0x40–0x7e), OSC (`ESC]` ... BEL or
/// `ESC\\`), and two-byte escapes (`ESC` + one intermediate/final).
pub fn strip_ansi_codes(s: &str) -> String {
    let bytes: Vec<char> = s.chars().collect();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if c != '\u{1b}' {
            out.push(c);
            i += 1;
            continue;
        }
        // ESC
        if i + 1 >= bytes.len() {
            break;
        }
        match bytes[i + 1] {
            '[' => {
                // CSI: consume until final byte in @..~
                i += 2;
                while i < bytes.len() {
                    let ch = bytes[i];
                    i += 1;
                    if ('@'..='~').contains(&ch) {
                        break;
                    }
                }
            }
            ']' => {
                // OSC: consume until BEL or ESC \
                i += 2;
                while i < bytes.len() {
                    if bytes[i] == '\u{7}' {
                        i += 1;
                        break;
                    }
                    if bytes[i] == '\u{1b}' && i + 1 < bytes.len() && bytes[i + 1] == '\\' {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
            }
            '(' | ')' | '*' | '+' | '-' | '.' | '/' => {
                // Character set designation: ESC + intermediate + final.
                i += 3;
            }
            _ => {
                i += 2;
            }
        }
    }
    out
}

/// Line-range selection + per-line processing of `captureTerminalLines`
/// over pre-extracted texts (`lines_data[i]` is row i's trimEnd'ed text).
pub fn capture_terminal_lines(
    lines_data: &[String],
    start: Option<i64>,
    end: Option<i64>,
    strip_ansi: bool,
) -> (Vec<String>, i64) {
    let total = lines_data.len() as i64;
    let start_index = resolve_capture_line_index(start, total, true);
    let end_index = resolve_capture_line_index(end, total, false);
    if total == 0 || start_index > end_index {
        return (Vec::new(), total);
    }
    let mut lines = Vec::new();
    for row in start_index..=end_index {
        let text = &lines_data[row as usize];
        lines.push(if strip_ansi {
            strip_ansi_codes(text)
        } else {
            text.clone()
        });
    }
    (lines, total)
}
