//! Pure text-building parts of `packages/protocol/src/agent-attention-notification.ts`.
//! State-lookup helpers that depend on JS iterators/Map identity stay TS.

use agents_kernel_js::js_text::js_trim;
use serde_json::{json, Value};

const NOTIFICATION_PREVIEW_LIMIT: usize = 220;

fn normalize_notification_text(text: &str) -> String {
    js_trim(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn truncate_notification_text(text: &str, limit: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= limit {
        return text.to_string();
    }
    let take = if limit >= 3 { limit - 3 } else { 0 };
    let trimmed: String = chars[..take].iter().collect();
    let trimmed_end = trimmed.trim_end().to_string();
    if !trimmed_end.is_empty() {
        format!("{trimmed_end}...")
    } else {
        chars[..limit].iter().collect()
    }
}

pub fn strip_markdown_to_text(markdown: &str) -> String {
    let mut text = markdown.replace("\r\n", "\n");
    // fenced code markers
    let mut out = String::new();
    for line in text.lines() {
        let t = line.trim_start();
        if t.starts_with("```") || t.starts_with("~~~") {
            out.push('\n');
            continue;
        }
        out.push_str(line);
        out.push('\n');
    }
    if !text.ends_with('\n') && out.ends_with('\n') {
        out.pop();
    }
    text = out;

    // images ![alt](url)
    text = regex_replace_simple(&text, r"!\[([^\]]*)\]\((?:[^()\\]|\\.)*\)", "$1");
    // links [text](url)
    text = regex_replace_simple(&text, r"\[([^\]]+)\]\((?:[^()\\]|\\.)*\)", "$1");
    // headings/quotes/lists/hr
    text = regex_replace_lines(&text, r"^\s{0,3}#{1,6}\s+", "");
    text = regex_replace_lines(&text, r"^\s{0,3}>+\s?", "");
    text = regex_replace_lines(&text, r"^\s{0,3}(?:[*+-]|\d+\.)\s+", "");
    text = regex_replace_lines(&text, r"^\s{0,3}(?:[-*_]\s*){3,}$", "");
    // inline markers
    text = replace_backtick(&text);
    text = replace_wrapped(&text, "**");
    text = replace_wrapped(&text, "__");
    text = replace_wrapped_char(&text, '*');
    text = replace_wrapped_char(&text, '_');
    text = replace_wrapped(&text, "~~");
    // autolinks <...>
    text = regex_replace_simple(&text, r"<([^>\n]+)>", "$1");
    text
}

// Minimal regex-less helpers (no regex crate in deps). Handle the specific patterns used.
fn regex_replace_simple(text: &str, pattern: &str, repl: &str) -> String {
    // Only handle the 3 patterns used above.
    if pattern == r"!\[([^\]]*)\]\((?:[^()\\]|\\.)*\)" {
        return replace_md_image(text);
    }
    if pattern == r"\[([^\]]+)\]\((?:[^()\\]|\\.)*\)" {
        return replace_md_link(text);
    }
    if pattern == r"<([^>\n]+)>" {
        return replace_autolink(text);
    }
    let _ = repl;
    text.to_string()
}
fn regex_replace_lines(text: &str, pattern: &str, repl: &str) -> String {
    let lines: Vec<&str> = text.split('\n').collect();
    let mut out: Vec<String> = Vec::new();
    for line in lines {
        let replaced = if pattern == r"^\s{0,3}#{1,6}\s+" {
            strip_heading(line)
        } else if pattern == r"^\s{0,3}>+\s?" {
            strip_blockquote(line)
        } else if pattern == r"^\s{0,3}(?:[*+-]|\d+\.)\s+" {
            strip_list_prefix(line)
        } else if pattern == r"^\s{0,3}(?:[-*_]\s*){3,}$" {
            strip_hr(line)
        } else {
            line.to_string()
        };
        let _ = repl;
        out.push(replaced);
    }
    out.join("\n")
}

fn strip_heading(line: &str) -> String {
    let b = line.as_bytes();
    let mut i = 0;
    while i < b.len() && i < 3 && b[i] == b' ' {
        i += 1;
    }
    let mut j = i;
    while j < b.len() && b[j] == b'#' {
        j += 1;
    }
    let count = j - i;
    if count >= 1 && count <= 6 && j < b.len() && b[j] == b' ' {
        return line[j + 1..].to_string();
    }
    line.to_string()
}
fn strip_blockquote(line: &str) -> String {
    let b = line.as_bytes();
    let mut i = 0;
    while i < b.len() && i < 3 && b[i] == b' ' {
        i += 1;
    }
    let mut j = i;
    while j < b.len() && b[j] == b'>' {
        j += 1;
    }
    if j > i {
        if j < b.len() && b[j] == b' ' {
            j += 1;
        }
        return line[j..].to_string();
    }
    line.to_string()
}
fn strip_list_prefix(line: &str) -> String {
    let b = line.as_bytes();
    let mut i = 0;
    while i < b.len() && i < 3 && b[i] == b' ' {
        i += 1;
    }
    if i < b.len()
        && (b[i] == b'*' || b[i] == b'+' || b[i] == b'-')
        && i + 1 < b.len()
        && b[i + 1] == b' '
    {
        return line[i + 2..].to_string();
    }
    // digit+.
    let mut j = i;
    while j < b.len() && b[j].is_ascii_digit() {
        j += 1;
    }
    if j > i && j < b.len() && b[j] == b'.' && j + 1 < b.len() && b[j + 1] == b' ' {
        return line[j + 2..].to_string();
    }
    line.to_string()
}
fn strip_hr(line: &str) -> String {
    let t = line.trim();
    if t.len() < 3 {
        return line.to_string();
    }
    let mut chars = t.chars().filter(|c| *c != ' ');
    let Some(first) = chars.next() else {
        return line.to_string();
    };
    if first != '-' && first != '*' && first != '_' {
        return line.to_string();
    }
    let mut count = 1usize;
    for c in chars {
        if c != first {
            return line.to_string();
        }
        count += 1;
    }
    if count >= 3 {
        String::new()
    } else {
        line.to_string()
    }
}

fn replace_md_image(text: &str) -> String {
    // ![alt](...)
    let mut out = String::new();
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if i + 1 < chars.len() && chars[i] == '!' && chars[i + 1] == '[' {
            if let Some((alt, end)) = parse_link_like(&chars, i + 1) {
                out.push_str(&alt);
                i = end;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}
fn replace_md_link(text: &str) -> String {
    let mut out = String::new();
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '[' {
            // not preceded by !
            let preceded_bang = i > 0 && chars[i - 1] == '!';
            if !preceded_bang {
                if let Some((label, end)) = parse_link_like(&chars, i) {
                    out.push_str(&label);
                    i = end;
                    continue;
                }
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}
fn parse_link_like(chars: &[char], start: usize) -> Option<(String, usize)> {
    // chars[start] == '['
    let mut i = start + 1;
    let mut label = String::new();
    while i < chars.len() && chars[i] != ']' {
        label.push(chars[i]);
        i += 1;
        if label.len() > 10000 {
            return None;
        }
    }
    if i >= chars.len() || chars[i] != ']' {
        return None;
    }
    i += 1;
    if i >= chars.len() || chars[i] != '(' {
        return None;
    }
    i += 1;
    // skip url allowing escaped chars
    let mut depth = 1i32;
    while i < chars.len() && depth > 0 {
        if chars[i] == '\\' {
            i += 2;
            continue;
        }
        if chars[i] == '(' {
            depth += 1;
        } else if chars[i] == ')' {
            depth -= 1;
            if depth == 0 {
                i += 1;
                break;
            }
        }
        i += 1;
    }
    if depth != 0 {
        return None;
    }
    Some((label, i))
}
fn replace_autolink(text: &str) -> String {
    let mut out = String::new();
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '<' {
            let mut j = i + 1;
            let mut inner = String::new();
            let mut ok = true;
            while j < chars.len() && chars[j] != '>' {
                if chars[j] == '\n' {
                    ok = false;
                    break;
                }
                inner.push(chars[j]);
                j += 1;
            }
            if ok && j < chars.len() && chars[j] == '>' && !inner.is_empty() {
                out.push_str(&inner);
                i = j + 1;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}
fn replace_backtick(text: &str) -> String {
    let mut out = String::new();
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '`' {
            let mut j = i + 1;
            while j < chars.len() && chars[j] != '`' {
                j += 1;
            }
            if j < chars.len() {
                for k in (i + 1)..j {
                    out.push(chars[k]);
                }
                i = j + 1;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}
fn replace_wrapped(text: &str, delim: &str) -> String {
    let d: Vec<char> = delim.chars().collect();
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i + d.len() * 2 <= chars.len() {
        if chars[i..].starts_with(&d) {
            let mut j = i + d.len();
            let mut found = None;
            while j + d.len() <= chars.len() {
                if chars[j..].starts_with(&d) {
                    found = Some(j);
                    break;
                }
                j += 1;
            }
            if let Some(end) = found {
                for k in (i + d.len())..end {
                    out.push(chars[k]);
                }
                i = end + d.len();
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    while i < chars.len() {
        out.push(chars[i]);
        i += 1;
    }
    out
}
fn replace_wrapped_char(text: &str, delim: char) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == delim {
            let mut j = i + 1;
            let mut found = None;
            while j < chars.len() {
                if chars[j] == '\n' {
                    break;
                }
                if chars[j] == delim {
                    found = Some(j);
                    break;
                }
                j += 1;
            }
            if let Some(end) = found {
                if end > i + 1 {
                    for k in (i + 1)..end {
                        out.push(chars[k]);
                    }
                    i = end + 1;
                    continue;
                }
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

pub fn build_notification_preview(text: Option<&str>) -> Option<String> {
    let text = text?;
    let normalized = normalize_notification_text(&strip_markdown_to_text(text));
    if normalized.is_empty() {
        return None;
    }
    Some(truncate_notification_text(
        &normalized,
        NOTIFICATION_PREVIEW_LIMIT,
    ))
}

pub fn resolve_agent_attention_title(reason: &str) -> &'static str {
    match reason {
        "permission" => "Agent needs permission",
        "error" => "Agent needs attention",
        _ => "Agent finished",
    }
}

pub fn resolve_agent_attention_fallback_body(reason: &str) -> &'static str {
    match reason {
        "permission" => "Permission requested.",
        "error" => "Encountered an error.",
        _ => "Finished working.",
    }
}

pub fn build_agent_attention_notification_payload(
    reason: &str,
    server_id: &str,
    workspace_id: &str,
    agent_id: &str,
    preview: Option<&str>,
) -> Value {
    let title = resolve_agent_attention_title(reason);
    let body = preview
        .map(|s| s.to_string())
        .unwrap_or_else(|| resolve_agent_attention_fallback_body(reason).to_string());
    json!({
        "title": title,
        "body": body,
        "data": {
            "serverId": server_id,
            "workspaceId": workspace_id,
            "agentId": agent_id,
            "reason": reason,
        }
    })
}
