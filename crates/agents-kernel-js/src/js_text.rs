//! Shared JS-string primitives for the small pure ports: the
//! `String.prototype.trim` whitespace set (WhiteSpace + LineTerminator +
//! U+FEFF), which differs from Rust `char::is_whitespace` (no U+FEFF, but
//! U+0085 NEL counts in Rust and not in JS).

pub fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

/// JS `String.prototype.trim`.
pub fn js_trim(s: &str) -> &str {
    s.trim_matches(is_js_whitespace)
}

/// JS `String.prototype.trimEnd`.
pub fn js_trim_end(s: &str) -> &str {
    s.trim_end_matches(is_js_whitespace)
}

/// JS `encodeURIComponent`: unescaped set is
/// `A-Za-z0-9-_.!~*'()`; every other UTF-8 byte is `%XX` uppercase.
/// Note `*` stays literal — copies that escaped it diverged from JS.
pub fn encode_uri_component(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// JS string length in UTF-16 code units.
pub fn js_len(s: &str) -> usize {
    s.encode_utf16().count()
}

/// JS `String(value)` semantics for JSON-shaped values (the shapes that
/// reach `String(error)` fallbacks after the instanceof checks fail).
/// `Error` instances are handled by callers via their `message` field;
/// this covers the remaining primitives, arrays (`Array#toString`), and
/// plain objects (`"[object Object]"`).
pub fn js_value_to_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "null".to_string(),
        serde_json::Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        serde_json::Value::Number(n) => {
            let f = n.as_f64().unwrap_or(0.0);
            if f == f.trunc() && f.abs() < 1e21 {
                format!("{}", f as i64)
            } else {
                format!("{f}")
            }
        }
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Array(items) => items
            .iter()
            .map(|item| match item {
                serde_json::Value::Null => String::new(),
                other => js_value_to_string(other),
            })
            .collect::<Vec<_>>()
            .join(","),
        serde_json::Value::Object(_) => "[object Object]".to_string(),
    }
}

#[cfg(test)]
mod trim_tests {
    use super::{encode_uri_component, is_js_whitespace, js_trim, js_trim_end};

    #[test]
    fn nel_is_not_js_whitespace() {
        // U+0085 NEL is Rust whitespace but not JS whitespace.
        assert!(!is_js_whitespace('\u{85}'));
        assert_eq!(js_trim("\u{85}x\u{85}"), "\u{85}x\u{85}");
        assert_eq!(js_trim_end("x\u{85}"), "x\u{85}");
        assert_eq!(js_trim("\u{feff} x "), "x");
    }

    #[test]
    fn encode_uri_component_keeps_js_unescaped_set() {
        assert_eq!(encode_uri_component("a!~*'()z"), "a!~*'()z");
        assert_eq!(encode_uri_component("srv*test"), "srv*test");
        assert_eq!(encode_uri_component("a b/c?d"), "a%20b%2Fc%3Fd");
        assert_eq!(encode_uri_component("é"), "%C3%A9");
    }
}
