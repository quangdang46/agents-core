//! Port of `packages/highlight/src/js-scanner.ts`.
//!
//! JS string indices are UTF-16 code units; the TS scanner uses
//! `charCodeAt` throughout, so the port works over `Vec<u16>`
//! (`encode_utf16`) and returns code-unit indices. Text with astral
//! characters therefore cannot be handed back to Rust-indexed APIs
//! verbatim — matches TS position semantics exactly.

const MAX_TEMPLATE_NESTING: i32 = 32;
const REGEX_KEYWORDS: &[&str] = &[
    "return",
    "typeof",
    "instanceof",
    "in",
    "of",
    "new",
    "void",
    "delete",
    "yield",
    "await",
    "case",
    "do",
    "else",
    "throw",
    "extends",
    "assert",
    "with",
];

fn is_space(code: u16) -> bool {
    code == 32 || code == 9 || code == 10 || code == 13
}

fn char_at(text: &[u16], pos: i32) -> u16 {
    if pos < 0 || pos as usize >= text.len() {
        0
    } else {
        text[pos as usize]
    }
}

fn is_regex_start(text: &[u16], position: i32) -> bool {
    let mut previous = position - 1;
    while previous >= 0 && is_space(char_at(text, previous)) {
        previous -= 1;
    }
    if previous < 0 {
        return true;
    }
    let character = char_at(text, previous);
    if matches!(character, 0x29 | 0x5d | 0x7d | 0x3c | 0x22 | 0x27 | 0x60)
        || (0x30..=0x39).contains(&character)
    {
        return false;
    }
    if character == 62 {
        return previous > 0 && char_at(text, previous - 1) == 61;
    }
    let is_ident = (0x41..=0x5a).contains(&character)
        || (0x61..=0x7a).contains(&character)
        || character == 0x5f
        || character == 0x24;
    if !is_ident {
        return true;
    }
    let mut start = previous;
    while start >= 0 {
        let c = char_at(text, start);
        if (0x41..=0x5a).contains(&c)
            || (0x61..=0x7a).contains(&c)
            || (0x30..=0x39).contains(&c)
            || c == 0x5f
            || c == 0x24
        {
            start -= 1;
        } else {
            break;
        }
    }
    // keyword = text.slice(start + 1, previous + 1)
    let keyword: String = text[(start + 1) as usize..=(previous as usize)]
        .iter()
        .map(|&u| u as u32)
        .filter_map(char::from_u32)
        .collect();
    REGEX_KEYWORDS.contains(&keyword.as_str())
}

fn skip_quoted_text(text: &[u16], opening: i32, nesting: i32) -> i32 {
    let quote = char_at(text, opening);
    let mut position = opening + 1;
    while position >= 0 && (position as usize) < text.len() {
        let code = char_at(text, position);
        if code == 92 {
            position += 1;
        } else if code == quote {
            return position;
        } else if quote == 96 && code == 36 && char_at(text, position + 1) == 123 {
            position = skip_template_substitution(text, position + 2, nesting);
        }
        if position < (text.len() as i32) {
            position += 1;
        }
    }
    (text.len() as i32) - 1
}

fn skip_template_substitution(text: &[u16], start: i32, nesting: i32) -> i32 {
    if nesting >= MAX_TEMPLATE_NESTING {
        return (text.len() as i32) - 1;
    }
    let closing = find_closing_brace_units(text, start, -1, nesting + 1);
    if closing >= 0 {
        closing
    } else {
        (text.len() as i32) - 1
    }
}

fn skip_line_comment(text: &[u16], opening: i32) -> i32 {
    let mut position = opening + 2;
    while position >= 0 && (position as usize) < text.len() {
        if char_at(text, position) == 10 {
            return position;
        }
        position += 1;
    }
    (text.len() as i32) - 1
}

fn skip_block_comment(text: &[u16], opening: i32) -> i32 {
    let mut position = opening + 2;
    while position + 1 >= 0 && (position as usize) + 1 < text.len() {
        if char_at(text, position) == 42 && char_at(text, position + 1) == 47 {
            return position + 1;
        }
        position += 1;
    }
    (text.len() as i32) - 1
}

fn skip_regex(text: &[u16], opening: i32) -> i32 {
    let mut is_in_character_class = false;
    let mut position = opening + 1;
    while position >= 0 && (position as usize) < text.len() {
        let code = char_at(text, position);
        if code == 10 || code == 13 {
            return position;
        }
        if code == 92 {
            position += 1;
        } else if is_in_character_class && code == 93 {
            is_in_character_class = false;
        } else if !is_in_character_class && code == 91 {
            is_in_character_class = true;
        } else if !is_in_character_class && code == 47 {
            return position;
        }
        position += 1;
    }
    (text.len() as i32) - 1
}

fn find_closing_brace_units(text: &[u16], start: i32, is_end_at: i32, nesting: i32) -> i32 {
    // `is_end_at` >= 0 means "only position equal to this is an end";
    // -1 means unconditional (TS default `() => true`).
    let mut depth: i32 = 0;
    let mut position = start;
    while position >= 0 && (position as usize) < text.len() {
        let code = char_at(text, position);
        if code == 47 && char_at(text, position + 1) == 47 {
            position = skip_line_comment(text, position);
        } else if code == 47 && char_at(text, position + 1) == 42 {
            position = skip_block_comment(text, position);
        } else if code == 47 && is_regex_start(text, position) {
            position = skip_regex(text, position);
        } else if code == 34 || code == 39 || code == 96 {
            position = skip_quoted_text(text, position, nesting);
        } else if code == 123 {
            depth += 1;
        } else if code == 125 && depth == 0 {
            if is_end_at < 0 || position == is_end_at {
                return position;
            }
        } else if code == 125 {
            depth -= 1;
        }
        position += 1;
    }
    -1
}

/// `findClosingBrace(text, start)` with the default end predicate.
pub fn find_closing_brace(text: &str, start: i32) -> i32 {
    let units: Vec<u16> = text.encode_utf16().collect();
    find_closing_brace_units(&units, start, -1, 0)
}

/// `findClosingBrace` with an explicit end position (seam for the
/// `isEnd` callback, which the TS callers close over template state).
pub fn find_closing_brace_at(text: &str, start: i32, is_end_at: i32) -> i32 {
    let units: Vec<u16> = text.encode_utf16().collect();
    find_closing_brace_units(&units, start, is_end_at, 0)
}
