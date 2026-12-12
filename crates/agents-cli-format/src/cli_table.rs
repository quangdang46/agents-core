//! Pure table layout core for `packages/cli/src/output/table.ts`.
//! TS keeps chalk coloring and schema field accessors.

pub fn strip_ansi(s: &str) -> String {
    // Mirrors /\x1B\x9B[[()#;?]*(?:[0-9]{1,4}(?:;[0-9]{0,4})*)?[0-9A-ORZcf-nqry=><]/g
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == 0x1b || b == 0x9b {
            let start = i;
            i += 1;
            // optional [[()#;?]*
            while i < bytes.len() && matches!(bytes[i] as char, '[' | '(' | ')' | '#' | ';' | '?') {
                i += 1;
            }
            // (?:[0-9]{1,4}(?:;[0-9]{0,4})*)?
            let mut saw_digit_block = false;
            let mut j = i;
            let mut digits = 0usize;
            while j < bytes.len() && bytes[j].is_ascii_digit() && digits < 4 {
                j += 1;
                digits += 1;
                saw_digit_block = true;
            }
            if saw_digit_block {
                i = j;
                loop {
                    let mut k = i;
                    if k < bytes.len() && bytes[k] == b';' {
                        k += 1;
                        let mut d = 0usize;
                        while k < bytes.len() && bytes[k].is_ascii_digit() && d < 4 {
                            k += 1;
                            d += 1;
                        }
                        if k == i + 1 {
                            // semicolon with no digits is allowed by [0-9]{0,4}
                            // but only as part of pattern; keep consuming
                        }
                        i = k;
                        // continue to see another ;group? pattern allows chained groups via *
                        // but our loop structure handles one group; easiest to continue while
                        // Check if next is ';' again
                        if i < bytes.len() && bytes[i] == b';' {
                            continue;
                        }
                        break;
                    } else {
                        break;
                    }
                }
            }
            // final byte
            if i < bytes.len() {
                let c = bytes[i] as char;
                if c.is_ascii_digit()
                    || ('A'..='O').contains(&c)
                    || ('R'..='Z').contains(&c)
                    || ('a'..='o').contains(&c)
                    || "cf-nqry=><".contains(c)
                {
                    i += 1;
                    continue; // skip whole sequence
                }
            }
            // not a valid CSI/escape sequence; emit original byte(s) literally
            // (conservative: emit start byte and continue after it)
            out.push(bytes[start] as char);
            i = start + 1;
            continue;
        }
        // copy UTF-8 char
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

pub fn visible_len(s: &str) -> usize {
    strip_ansi(s).chars().count()
}

pub fn pad_cell(cell: &str, width: usize, align: &str) -> String {
    let visible = visible_len(cell);
    let padding = width.saturating_sub(visible);
    match align {
        "right" => format!("{}{}", " ".repeat(padding), cell),
        "center" => {
            let left = padding / 2;
            let right = padding - left;
            format!("{}{}{}", " ".repeat(left), cell, " ".repeat(right))
        }
        _ => format!("{}{}", cell, " ".repeat(padding)),
    }
}

pub fn calculate_widths(
    headers: &[String],
    rows: &[Vec<String>],
    width_hints: &[Option<i64>],
    include_headers: bool,
) -> Vec<usize> {
    let cols = headers.len();
    let mut widths: Vec<usize> = vec![0; cols];
    for (i, w) in widths.iter_mut().enumerate() {
        if include_headers {
            *w = headers.get(i).map(|h| h.chars().count()).unwrap_or(0);
        }
        if let Some(Some(hint)) = width_hints.get(i) {
            if *hint > 0 {
                *w = (*w).max(*hint as usize);
            }
        }
    }
    for row in rows {
        for (i, cell) in row.iter().enumerate().take(cols) {
            let v = visible_len(cell);
            if v > widths[i] {
                widths[i] = v;
            }
        }
        // apply width hints as minimum too (TS applies after loop as max(maxWidth,col.width))
        for (i, w) in widths.iter_mut().enumerate().take(cols) {
            if let Some(Some(hint)) = width_hints.get(i) {
                if *hint > 0 {
                    *w = (*w).max(*hint as usize);
                }
            }
        }
    }
    widths
}

pub fn render_plain_table(
    headers: &[String],
    rows: &[Vec<String>],
    aligns: &[String],
    width_hints: &[Option<i64>],
    include_headers: bool,
) -> String {
    if rows.is_empty() {
        return String::new();
    }
    let widths = calculate_widths(headers, rows, width_hints, include_headers);
    let mut lines: Vec<String> = Vec::new();
    if include_headers {
        let header: Vec<String> = headers
            .iter()
            .enumerate()
            .map(|(i, h)| {
                let align = aligns.get(i).map(|s| s.as_str()).unwrap_or("left");
                pad_cell(h, *widths.get(i).unwrap_or(&0), align)
            })
            .collect();
        lines.push(header.join("  "));
    }
    for row in rows {
        let line: Vec<String> = headers
            .iter()
            .enumerate()
            .map(|(i, _)| {
                let cell = row.get(i).cloned().unwrap_or_default();
                let align = aligns.get(i).map(|s| s.as_str()).unwrap_or("left");
                pad_cell(&cell, *widths.get(i).unwrap_or(&0), align)
            })
            .collect();
        lines.push(line.join("  "));
    }
    lines.join("\n")
}
