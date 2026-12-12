//! Port of `packages/tool-call-parsers/src/tool-call-parsers.ts`.
//!
//! The TS file exports `stripShellWrapperPrefix`, `extractTodos`, the
//! `TodoItem` type, and a re-export of `stripCwdPrefix` from
//! `@agentcore/protocol/path-utils`. All three functions are pure; the Zod
//! `TodosSchema` is a plain structural check (no transforms) so it ports to a
//! JSON shape test without a schema runtime.
//!
//! Parity notes (hand-rolled matchers instead of a regex crate):
//! - The TS regexes are anchored (`^...`) and JS `.` inside them is limited,
//!   so both matchers below are byte scanners over the UTF-8 input.
//! - `strip_shell_wrapper_prefix` mirrors `String.prototype.trim()` — Rust
//!   `str::trim` uses `char::is_whitespace`, which differs from JS's
//!   whitespace set (e.g. U+FEFF is JS whitespace but not Rust). We use the
//!   explicit JS whitespace predicate from `timeline_projection.rs`.
//! - `cd X && ` stripping replicates `CD_AND_PATTERN` including its
//!   `[^"]+` / `[^']+` / `\S+` operand with regex backtracking
//!   (a failed quoted form falls through to `\S+`) and the requirement of
//!   exactly `\s+&&\s+` separator runs. The TS `replace` only strips a
//!   leading `cd ... && ` once, and only when the wrapper prefix matched
//!   (see `stripShellWrapperPrefix`).
//! - `strip_cwd_prefix` mirrors `path-utils.ts` exactly, including returning
//!   the *original* `filePath` (not the normalized copy) when no prefix
//!   matches.
//! - `extract_todos` mirrors `TodosSchema.safeParse`: the value must be an
//!   object with a `todos` array whose items have string `content`, a
//!   `status` in the enum, and optional string `activeForm`. Unknown keys are
//!   stripped on success (Zod default), and `activeForm` is emitted only when
//!   present. Any mismatch yields `[]`.

use serde_json::Value;

/// One validated todo (TS `TodoItem`).
#[derive(Clone, Debug, PartialEq)]
pub struct TodoItem {
    pub content: String,
    pub status: String,
    pub active_form: Option<String>,
}

/// JS `String.prototype.trim()` whitespace set (White_Space + U+FEFF),
/// matching the predicate documented in `timeline_projection.rs`.
fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\x0B' | '\x0C' | '\r' | ' ' | '\u{00A0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200A}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202F}'
                | '\u{205F}'
                | '\u{3000}'
                | '\u{FEFF}'
    )
}

fn js_trim(s: &str) -> &str {
    s.trim_matches(is_js_whitespace)
}

/// Length of the `^/bin/(zsh|bash|sh)\s+(?:-[a-zA-Z]+\s+)?` prefix, or None.
fn shell_wrapper_prefix_len(command: &str) -> Option<usize> {
    let rest = command.strip_prefix("/bin/")?;
    let mut end = 0usize;
    for name in ["zsh", "bash", "sh"] {
        if rest.starts_with(name) {
            end = name.len();
            break;
        }
    }
    if end == 0 {
        return None;
    }
    let after_name = &rest[end..];
    // \s+ after the shell name (at least one whitespace char).
    let ws_len: usize = after_name
        .chars()
        .take_while(|&c| is_js_whitespace(c))
        .map(char::len_utf8)
        .sum();
    if ws_len == 0 {
        return None;
    }
    let mut pos = "/bin/".len() + end + ws_len;
    // Optional flag group: -[a-zA-Z]+\s+
    let tail = &command[pos..];
    if let Some(flag) = tail.strip_prefix('-') {
        let flag_len: usize = flag
            .chars()
            .take_while(|c| c.is_ascii_alphabetic())
            .map(char::len_utf8)
            .sum();
        if flag_len > 0 {
            let after_flag = &flag[flag_len..];
            let flag_ws: usize = after_flag
                .chars()
                .take_while(|&c| is_js_whitespace(c))
                .map(char::len_utf8)
                .sum();
            if flag_ws > 0 {
                pos += 1 + flag_len + flag_ws;
            }
        }
    }
    Some(pos)
}

/// Replicates `String.replace(/^cd\s+(?:"[^"]+"|'[^']+'|\S+)\s+&&\s+/, "")`.
/// Returns the input unchanged when the pattern does not match at position 0.
fn strip_cd_and_prefix(s: &str) -> &str {
    let Some(after_cd) = s.strip_prefix("cd") else {
        return s;
    };
    let ws_len: usize = after_cd
        .chars()
        .take_while(|&c| is_js_whitespace(c))
        .map(char::len_utf8)
        .sum();
    if ws_len == 0 {
        return s;
    }
    let operand_start = 2 + ws_len;
    let operand = &s[operand_start..];
    // Operand alternatives, tried in TS order: "..." | '...' | \S+. Regex
    // alternation backtracks: when the quoted alternative fails (unclosed or
    // empty), the engine falls through to \S+, which matches the quoted run
    // itself — so `cd "" && x` still strips. Mirror that here by trying the
    // quoted form first and falling back to \S+ on failure.
    let quoted_len = |quote: char| -> Option<usize> {
        let close = operand[1..].find(quote)?;
        if close == 0 {
            return None; // "" is not [^"]+
        }
        Some(close + 2)
    };
    let operand_len = if operand.starts_with('"') {
        quoted_len('"')
    } else if operand.starts_with('\'') {
        quoted_len('\'')
    } else {
        None
    }
    .unwrap_or_else(|| {
        // \S+ — greedy run of non-whitespace. JS \S uses the same whitespace
        // set as \s, so the run stops at the first JS-whitespace char.
        operand
            .chars()
            .take_while(|&c| !is_js_whitespace(c))
            .map(char::len_utf8)
            .sum()
    });
    if operand_len == 0 {
        return s;
    }
    let after_operand = &s[operand_start + operand_len..];
    let ws2: usize = after_operand
        .chars()
        .take_while(|&c| is_js_whitespace(c))
        .map(char::len_utf8)
        .sum();
    if ws2 == 0 {
        return s;
    }
    let Some(after_amp) = after_operand[ws2..].strip_prefix("&&") else {
        return s;
    };
    let ws3: usize = after_amp
        .chars()
        .take_while(|&c| is_js_whitespace(c))
        .map(char::len_utf8)
        .sum();
    if ws3 == 0 {
        return s;
    }
    &s[operand_start + operand_len + ws2 + 2 + ws3..]
}

/// JS `stripShellWrapperPrefix`.
pub fn strip_shell_wrapper_prefix(command: &str) -> String {
    let Some(prefix_len) = shell_wrapper_prefix_len(command) else {
        return command.to_string();
    };
    let mut rest = js_trim(&command[prefix_len..]);
    if rest.len() >= 2 {
        let first = rest.chars().next().unwrap();
        let last = rest.chars().last().unwrap();
        if (first == '"' || first == '\'') && last == first {
            // TS slices one UTF-16 code unit from each end; both quotes are
            // ASCII so byte-slicing 1..len-1 is equivalent.
            rest = &rest[1..rest.len() - 1];
        }
    }
    strip_cd_and_prefix(rest).to_string()
}

/// JS `stripCwdPrefix(filePath, cwd?)` from `@agentcore/protocol/path-utils`.
pub fn strip_cwd_prefix(file_path: &str, cwd: Option<&str>) -> String {
    let Some(cwd) = cwd else {
        return file_path.to_string();
    };
    if cwd.is_empty() || file_path.is_empty() {
        return file_path.to_string();
    }
    let normalized_cwd = cwd.replace('\\', "/");
    let normalized_cwd = normalized_cwd.trim_end_matches('/');
    let normalized_path = file_path.replace('\\', "/");
    let prefix = format!("{normalized_cwd}/");
    if let Some(stripped) = normalized_path.strip_prefix(&prefix) {
        return stripped.to_string();
    }
    if normalized_path == normalized_cwd {
        return ".".to_string();
    }
    file_path.to_string()
}

/// JS `extractTodos`: Zod `safeParse` of `{ todos: TodoItem[] }`; any
/// mismatch yields an empty vec. On success unknown keys are stripped and
/// `activeForm` is kept only when present (and a string).
pub fn extract_todos(value: &Value) -> Vec<TodoItem> {
    let Some(obj) = value.as_object() else {
        return Vec::new();
    };
    let Some(todos) = obj.get("todos").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(todos.len());
    for item in todos {
        let Some(item_obj) = item.as_object() else {
            return Vec::new();
        };
        let Some(content) = item_obj.get("content").and_then(Value::as_str) else {
            return Vec::new();
        };
        let Some(status) = item_obj.get("status").and_then(Value::as_str) else {
            return Vec::new();
        };
        if !matches!(status, "pending" | "in_progress" | "completed") {
            return Vec::new();
        }
        let active_form = match item_obj.get("activeForm") {
            None => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(_) => return Vec::new(),
        };
        out.push(TodoItem {
            content: content.to_string(),
            status: status.to_string(),
            active_form,
        });
    }
    out
}

/// TodoItems as JSON objects (`content`, `status`, optional `activeForm`),
/// matching the TS return shape after Zod key-stripping.
pub fn extract_todos_json(value: &Value) -> Value {
    let items: Vec<Value> = extract_todos(value)
        .iter()
        .map(|t| {
            let mut obj = serde_json::Map::new();
            obj.insert("content".to_string(), Value::String(t.content.clone()));
            obj.insert("status".to_string(), Value::String(t.status.clone()));
            if let Some(active) = &t.active_form {
                obj.insert("activeForm".to_string(), Value::String(active.clone()));
            }
            Value::Object(obj)
        })
        .collect();
    Value::Array(items)
}
