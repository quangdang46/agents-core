//! Pure `TerminalInputModeTracker` transition core (`packages/protocol/src/terminal-input-mode.ts`).
//!
//! The TS class keeps mutable wrapper state; here state is explicit JSON-safe
//! data: kitty flags, win32/appCursor/bracketed booleans, kitty stack, pending
//! incomplete CSI tail. `feed(data)` combines pending + new text, consumes all
//! complete CSI input-mode/private-mode sequences exactly like the TS regex
//! `ESC [ ( [<>=?]? [0-9;]* u | ? [0-9;]* [hl] )`, then retains a trailing
//! incomplete `ESC [ [<>=?]? [0-9;]*` tail as pending.
//!
//! Ponytail: no regex crate; byte/string scanning mirrors TS regex semantics:
//! `u` matches with optional prefix `<>=?` (absent prefix -> no-op key input),
//! `h/l` only in `?params h/l` private form. JS number parsing for kitty
//! params is digit-only with empty/invalid handling like TS helpers below.

use serde::{Deserialize, Serialize};

const ESC: char = '\u{1b}';
const APPLICATION_CURSOR_KEYS_MODE: i64 = 1;
const WIN32_INPUT_MODE: i64 = 9001;
const BRACKETED_PASTE_MODE: i64 = 2004;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalInputModeStateInternal {
    pub kitty_keyboard_flags: i64,
    pub win32_input_mode: bool,
    pub application_cursor_keys: bool,
    pub bracketed_paste: bool,
    pub kitty_keyboard_stack: Vec<i64>,
    pub pending: String,
}

impl Default for TerminalInputModeStateInternal {
    fn default() -> Self {
        Self {
            kitty_keyboard_flags: 0,
            win32_input_mode: false,
            application_cursor_keys: false,
            bracketed_paste: false,
            kitty_keyboard_stack: Vec::new(),
            pending: String::new(),
        }
    }
}

/// External state shape exactly as TS `TerminalInputModeState`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalInputModePublicState {
    #[serde(rename = "kittyKeyboardFlags")]
    pub kitty_keyboard_flags: i64,
    #[serde(rename = "win32InputMode")]
    pub win32_input_mode: bool,
    #[serde(rename = "applicationCursorKeys")]
    pub application_cursor_keys: bool,
    #[serde(rename = "bracketedPaste")]
    pub bracketed_paste: bool,
}

pub fn public_state(state: &TerminalInputModeStateInternal) -> TerminalInputModePublicState {
    TerminalInputModePublicState {
        kitty_keyboard_flags: state.kitty_keyboard_flags,
        win32_input_mode: state.win32_input_mode,
        application_cursor_keys: state.application_cursor_keys,
        bracketed_paste: state.bracketed_paste,
    }
}

pub fn terminal_input_mode_supports_modified_enter(state: &TerminalInputModePublicState) -> bool {
    state.kitty_keyboard_flags > 0 || state.win32_input_mode
}

pub fn terminal_input_mode_states_equal(
    left: &TerminalInputModePublicState,
    right: &TerminalInputModePublicState,
) -> bool {
    left == right
}

pub fn terminal_input_mode_preamble(state: &TerminalInputModePublicState) -> String {
    let mut parts = String::new();
    if state.kitty_keyboard_flags > 0 {
        parts.push_str(&format!("\x1b[={};1u", state.kitty_keyboard_flags));
    }
    if state.win32_input_mode {
        parts.push_str("\x1b[?9001h");
    }
    if state.application_cursor_keys {
        parts.push_str("\x1b[?1h");
    }
    if state.bracketed_paste {
        parts.push_str("\x1b[?2004h");
    }
    parts
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalInputModeFeedResult {
    pub changed: bool,
    pub responses: Vec<String>,
    pub state: TerminalInputModeStateInternal,
}

fn parse_param(params: &str, index: usize) -> Option<i64> {
    let first = params.split(';').nth(index)?;
    if first.is_empty() || !first.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    first.parse::<i64>().ok()
}

fn parse_first_param(params: &str) -> Option<i64> {
    parse_param(params, 0)
}

fn parse_second_param(params: &str) -> Option<i64> {
    parse_param(params, 1)
}

fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// TS `applyKittyKeyboardSequence`. Mutates `state` like the class fields.
fn apply_kitty(
    state: &mut TerminalInputModeStateInternal,
    prefix: &str,
    params: &str,
) -> (bool, Vec<String>) {
    let previous = state.kitty_keyboard_flags;
    match prefix {
        ">" => {
            state.kitty_keyboard_stack.push(state.kitty_keyboard_flags);
            state.kitty_keyboard_flags = parse_first_param(params).unwrap_or(1);
        }
        "=" => {
            let mode = parse_second_param(params).unwrap_or(1);
            state.kitty_keyboard_flags = if mode == 0 {
                0
            } else {
                parse_first_param(params).unwrap_or(0)
            };
        }
        "<" => {
            let count = parse_first_param(params).unwrap_or(1).max(1);
            for _ in 0..count {
                state.kitty_keyboard_flags = state.kitty_keyboard_stack.pop().unwrap_or(0);
            }
        }
        "?" => {
            return (
                false,
                vec![format!("\x1b[?{}u", state.kitty_keyboard_flags)],
            );
        }
        _ => return (false, Vec::new()),
    }
    (state.kitty_keyboard_flags != previous, Vec::new())
}

fn apply_private(
    state: &mut TerminalInputModeStateInternal,
    params: &str,
    final_byte: char,
) -> bool {
    let mut changed = false;
    let mut modes: Vec<i64> = Vec::new();
    for param in params.split(';') {
        if is_digits(param) {
            if let Ok(n) = param.parse::<i64>() {
                if !modes.contains(&n) {
                    modes.push(n);
                }
            }
        }
    }
    let set = final_byte == 'h';
    if modes.contains(&WIN32_INPUT_MODE) {
        let prev = state.win32_input_mode;
        state.win32_input_mode = set;
        changed = changed || state.win32_input_mode != prev;
    }
    if modes.contains(&APPLICATION_CURSOR_KEYS_MODE) {
        let prev = state.application_cursor_keys;
        state.application_cursor_keys = set;
        changed = changed || state.application_cursor_keys != prev;
    }
    if modes.contains(&BRACKETED_PASTE_MODE) {
        let prev = state.bracketed_paste;
        state.bracketed_paste = set;
        changed = changed || state.bracketed_paste != prev;
    }
    changed
}

fn is_param_char(c: char) -> bool {
    c.is_ascii_digit() || c == ';'
}

/// Feed one chunk (TS `data`). Empty chunk is a no-op in TS (`feed` returns
/// early before consuming pending); keep that exact behavior.
pub fn feed_terminal_input_mode(
    mut state: TerminalInputModeStateInternal,
    data: &str,
) -> TerminalInputModeFeedResult {
    if data.is_empty() {
        return TerminalInputModeFeedResult {
            changed: false,
            responses: Vec::new(),
            state,
        };
    }
    let text = format!("{}{}", state.pending, data);
    state.pending = String::new();
    let mut changed = false;
    let mut responses: Vec<String> = Vec::new();
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0usize;
    let mut consumed_until = 0usize;
    while i + 1 < chars.len() {
        if chars[i] == ESC && chars[i + 1] == '[' {
            let mut j = i + 2;
            // Optional prefix for `u` form: one of <>=? ; for private ? is only valid with h/l.
            let mut prefix = String::new();
            if j < chars.len() && matches!(chars[j], '<' | '>' | '=' | '?') {
                prefix.push(chars[j]);
                j += 1;
            }
            let param_start = j;
            while j < chars.len() && is_param_char(chars[j]) {
                j += 1;
            }
            if j < chars.len() {
                let fin = chars[j];
                let params: String = chars[param_start..j].iter().collect();
                if prefix == "?" {
                    if fin == 'h' || fin == 'l' {
                        let c = apply_private(&mut state, &params, fin);
                        changed = c || changed;
                        consumed_until = j + 1;
                        i = j + 1;
                        continue;
                    }
                    if fin == 'u' {
                        let (c, r) = apply_kitty(&mut state, "?", &params);
                        changed = c || changed;
                        responses.extend(r);
                        consumed_until = j + 1;
                        i = j + 1;
                        continue;
                    }
                } else if fin == 'u' {
                    // prefix may be "", ">", "=", "<"
                    let (c, r) = apply_kitty(&mut state, &prefix, &params);
                    changed = c || changed;
                    responses.extend(r);
                    consumed_until = j + 1;
                    i = j + 1;
                    continue;
                }
            }
        }
        i += 1;
        // consumed_until only advances on matches (matches TS lastIndex behavior:
        // tail = text.slice(consumedUntil) where consumedUntil is last match end).
    }

    // Pending tail: TS takes tail = text.slice(consumedUntil), finds last ESC[,
    // and if that slice matches incomplete regex ^ESC[ [<>=?]? [0-9;]*$ retains it.
    let tail: String = chars.iter().skip(consumed_until).collect();
    if let Some(pending_start) = tail.rfind(&format!("{}[", ESC)) {
        let pending = &tail[pending_start..];
        if is_incomplete_csi(pending) {
            state.pending = pending.to_string();
        }
    }

    TerminalInputModeFeedResult {
        changed,
        responses,
        state,
    }
}

fn is_incomplete_csi(s: &str) -> bool {
    let mut it = s.chars();
    if it.next() != Some(ESC) {
        return false;
    }
    if it.next() != Some('[') {
        return false;
    }
    let rest: String = it.collect();
    let rest = rest.strip_prefix(['<', '>', '=', '?']).unwrap_or(&rest);
    rest.chars().all(is_param_char)
}

pub fn default_terminal_input_mode_state() -> TerminalInputModePublicState {
    TerminalInputModePublicState {
        kitty_keyboard_flags: 0,
        win32_input_mode: false,
        application_cursor_keys: false,
        bracketed_paste: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn smoke() {
        let s = TerminalInputModeStateInternal::default();
        let out = feed_terminal_input_mode(s, "\x1b[>7u");
        assert!(out.changed);
        assert_eq!(out.state.kitty_keyboard_flags, 7);
        assert_eq!(
            terminal_input_mode_preamble(&public_state(&out.state)),
            "\x1b[=7;1u"
        );
    }
}
