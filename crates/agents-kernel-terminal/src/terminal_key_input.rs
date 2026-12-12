//! Port of `packages/protocol/src/terminal-key-input.ts`:
//! `encodeTerminalKeyInput` and its helpers.
//!
//! `ponytail:` inputs cross as JSON values (JSON-normalized seam) —
//! `TerminalKeyInput`/`TerminalInputModeState` fields are read with JS
//! truthiness, a missing/null field reads as absent, and key length is
//! measured in UTF-16 code units like JS `string.length`. The stateful
//! `TerminalInputModeTracker` (terminal-input-mode.ts) stays TS-side;
//! here the mode state is caller-supplied JSON. Upgrade path: typed
//! structs in the binding layer if a host needs them.

use serde_json::Value;

const WIN32_LEFT_ALT_PRESSED: u32 = 0x0002;
const WIN32_LEFT_CTRL_PRESSED: u32 = 0x0008;
const WIN32_SHIFT_PRESSED: u32 = 0x0010;

fn js_truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0 && !f.is_nan()),
        Some(Value::String(s)) => !s.is_empty(),
        Some(_) => true,
    }
}

fn flag(input: &Value, name: &str) -> bool {
    js_truthy(input.get(name))
}

fn modifier_param(input: &Value) -> u32 {
    let mut value = 1;
    if flag(input, "shift") {
        value += 1;
    }
    if flag(input, "alt") {
        value += 2;
    }
    if flag(input, "ctrl") {
        value += 4;
    }
    if flag(input, "meta") {
        value += 8;
    }
    value
}

fn win32_control_key_state(input: &Value) -> u32 {
    let mut value = 0;
    if flag(input, "shift") {
        value += WIN32_SHIFT_PRESSED;
    }
    if flag(input, "ctrl") {
        value += WIN32_LEFT_CTRL_PRESSED;
    }
    if flag(input, "alt") {
        value += WIN32_LEFT_ALT_PRESSED;
    }
    value
}

fn input_mode<'a>(options: Option<&'a Value>) -> Option<&'a Value> {
    options.and_then(|o| o.get("inputMode"))
}

fn should_use_win32_input_mode(input: &Value, options: Option<&Value>) -> bool {
    if !js_truthy(input_mode(options).and_then(|m| m.get("win32InputMode"))) {
        return false;
    }
    flag(input, "shift") || flag(input, "ctrl") || flag(input, "alt")
}

fn should_use_kitty_keyboard_mode(input: &Value, options: Option<&Value>) -> bool {
    let flags = input_mode(options)
        .and_then(|m| m.get("kittyKeyboardFlags"))
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    if flags <= 0.0 {
        return false;
    }
    flag(input, "shift") || flag(input, "ctrl") || flag(input, "alt") || flag(input, "meta")
}

fn encode_win32_enter_key_input(input: &Value) -> String {
    let control_key_state = win32_control_key_state(input);
    // ConPTY Win32 input mode: CSI Vk;Sc;Uc;Kd;Cs;Rc _
    format!("\x1b[13;28;13;1;{control_key_state};1_")
}

fn apply_alt_like_prefix(sequence: &str, input: &Value) -> String {
    if flag(input, "alt") {
        format!("\x1b{sequence}")
    } else {
        sequence.to_string()
    }
}

fn ctrl_symbol_code(char: &str) -> Option<&'static str> {
    match char {
        " " | "@" | "2" => Some("\x00"),
        "[" | "3" => Some("\x1b"),
        "\\" | "4" => Some("\x1c"),
        "]" | "5" => Some("\x1d"),
        "^" | "6" => Some("\x1e"),
        "_" | "/" | "7" => Some("\x1f"),
        "8" | "?" => Some("\x7f"),
        _ => None,
    }
}

fn utf16_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn encode_ctrl_char(char: &str, input: &Value) -> String {
    let upper: String = char.chars().flat_map(char::to_uppercase).collect();
    if utf16_len(&upper) == 1 {
        let c = upper.chars().next().unwrap();
        if ('A'..='Z').contains(&c) {
            let code = (c as u32) - 64;
            return apply_alt_like_prefix(&char::from_u32(code).unwrap().to_string(), input);
        }
    }
    if let Some(symbol) = ctrl_symbol_code(char) {
        return apply_alt_like_prefix(symbol, input);
    }
    if utf16_len(char) == 1 {
        let code = char.encode_utf16().next().unwrap() & 0x1f;
        return apply_alt_like_prefix(&char::from_u32(code as u32).unwrap().to_string(), input);
    }
    apply_alt_like_prefix(char, input)
}

fn encode_printable_key(input: &Value, raw: &str) -> String {
    let char: String = if flag(input, "shift") {
        raw.chars().flat_map(char::to_uppercase).collect()
    } else {
        raw.to_string()
    };
    if flag(input, "ctrl") {
        return encode_ctrl_char(&char, input);
    }
    apply_alt_like_prefix(&char, input)
}

fn csi_with_modifier(final_byte: &str, input: &Value) -> String {
    let module = modifier_param(input);
    if module == 1 {
        format!("\x1b[{final_byte}")
    } else {
        format!("\x1b[1;{module}{final_byte}")
    }
}

fn ss3_with_modifier(final_byte: &str, input: &Value) -> String {
    if modifier_param(input) == 1 {
        format!("\x1bO{final_byte}")
    } else {
        csi_with_modifier(final_byte, input)
    }
}

fn csi_tilde(base: u32, input: &Value) -> String {
    let module = modifier_param(input);
    if module == 1 {
        format!("\x1b[{base}~")
    } else {
        format!("\x1b[{base};{module}~")
    }
}

fn encode_function_key(key: &str, input: &Value) -> Option<String> {
    match key {
        "F1" => {
            return Some(if modifier_param(input) == 1 {
                "\x1bOP".to_string()
            } else {
                csi_with_modifier("P", input)
            })
        }
        "F2" => {
            return Some(if modifier_param(input) == 1 {
                "\x1bOQ".to_string()
            } else {
                csi_with_modifier("Q", input)
            })
        }
        "F3" => {
            return Some(if modifier_param(input) == 1 {
                "\x1bOR".to_string()
            } else {
                csi_with_modifier("R", input)
            })
        }
        "F4" => {
            return Some(if modifier_param(input) == 1 {
                "\x1bOS".to_string()
            } else {
                csi_with_modifier("S", input)
            })
        }
        "F5" => return Some(csi_tilde(15, input)),
        "F6" => return Some(csi_tilde(17, input)),
        "F7" => return Some(csi_tilde(18, input)),
        "F8" => return Some(csi_tilde(19, input)),
        "F9" => return Some(csi_tilde(20, input)),
        "F10" => return Some(csi_tilde(21, input)),
        "F11" => return Some(csi_tilde(23, input)),
        "F12" => return Some(csi_tilde(24, input)),
        _ => {}
    }
    None
}

fn encode_arrow_key(final_byte: &str, input: &Value, options: Option<&Value>) -> String {
    if js_truthy(input_mode(options).and_then(|m| m.get("applicationCursorKeys"))) {
        return ss3_with_modifier(final_byte, input);
    }
    csi_with_modifier(final_byte, input)
}

fn encode_navigation_key(key: &str, input: &Value, options: Option<&Value>) -> Option<String> {
    match key {
        "ArrowUp" => Some(encode_arrow_key("A", input, options)),
        "ArrowDown" => Some(encode_arrow_key("B", input, options)),
        "ArrowRight" => Some(encode_arrow_key("C", input, options)),
        "ArrowLeft" => Some(encode_arrow_key("D", input, options)),
        "Home" => Some(csi_with_modifier("H", input)),
        "End" => Some(csi_with_modifier("F", input)),
        "Insert" => Some(csi_tilde(2, input)),
        "Delete" => Some(csi_tilde(3, input)),
        "PageUp" => Some(csi_tilde(5, input)),
        "PageDown" => Some(csi_tilde(6, input)),
        _ => None,
    }
}

/// `encodeTerminalKeyInput(input, options = {})`.
pub fn encode_terminal_key_input(input: &Value, options: Option<&Value>) -> String {
    let key = match input.get("key").and_then(Value::as_str) {
        Some(k) if !k.is_empty() => k,
        _ => return String::new(),
    };

    if utf16_len(key) == 1 {
        return encode_printable_key(input, key);
    }

    match key {
        "Enter" => {
            let module = modifier_param(input);
            if module > 1 && should_use_win32_input_mode(input, options) {
                return encode_win32_enter_key_input(input);
            }
            if module > 1 && should_use_kitty_keyboard_mode(input, options) {
                return format!("\x1b[13;{module}u");
            }
            return "\r".to_string();
        }
        "Tab" => {
            if flag(input, "shift")
                && !flag(input, "ctrl")
                && !flag(input, "alt")
                && !flag(input, "meta")
            {
                return "\x1b[Z".to_string();
            }
            return apply_alt_like_prefix("\t", input);
        }
        "Backspace" => return apply_alt_like_prefix("\x7f", input),
        "Escape" => return "\x1b".to_string(),
        _ => {}
    }

    if let Some(nav) = encode_navigation_key(key, input, options) {
        return nav;
    }
    if let Some(function) = encode_function_key(key, input) {
        return function;
    }
    String::new()
}
