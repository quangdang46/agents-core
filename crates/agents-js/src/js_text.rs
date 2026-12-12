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

fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// JS `decodeURIComponent`: strict percent-decoding — malformed `%`
/// escapes or non-UTF-8 results are errors (`None`); `+` stays literal.
/// The single canonical copy; per-crate hand-rolled decoders diverged
/// (one form variant skipped decoding entirely when no `+` was present).
pub fn decode_uri_component(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            out.push((hex_value(bytes[i + 1])? << 4) | hex_value(bytes[i + 2])?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// `application/x-www-form-urlencoded` decoding as `URLSearchParams`
/// does it: `+` is a space, invalid `%` escapes stay literal, and the
/// result is lossy UTF-8. Distinct from strict `decode_uri_component`.
pub fn decode_form_component_lossy(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len()
                && hex_value(bytes[i + 1]).is_some()
                && hex_value(bytes[i + 2]).is_some() =>
            {
                out.push(
                    (hex_value(bytes[i + 1]).unwrap() << 4) | hex_value(bytes[i + 2]).unwrap(),
                );
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// ECMAScript `String(number)`: shortest round-trip digits (Rust `{:e}`
/// yields the same digits JS uses) re-rendered per the ECMAScript
/// Number-to-String rules — decimal notation inside `[1e-6, 1e21)`,
/// JS-style exponential (`1e+21`, `1e-7`) outside it. Copies that used
/// Rust `Display` diverged: it never emits an exponent, and an
/// `as i64` cast saturates above `i64::MAX`.
pub fn js_number_to_string(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    if value == 0.0 {
        return "0".to_string();
    }
    let sign = if value < 0.0 { "-" } else { "" };
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let mut digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    while digits.len() > 1 && digits.ends_with('0') {
        digits.pop();
    }
    let exponent: i64 = exponent.parse().unwrap();
    // value = digits * 10^(point - digits.len()); point is one past the
    // first digit's place.
    let k = digits.len() as i64;
    let point = exponent + 1;
    let mut out = String::from(sign);
    if k <= point && point <= 21 {
        out.push_str(&digits);
        out.push_str(&"0".repeat((point - k) as usize));
    } else if 0 < point && point <= 21 {
        let point = point as usize;
        out.push_str(&digits[..point]);
        out.push('.');
        out.push_str(&digits[point..]);
    } else if -6 < point && point <= 0 {
        out.push_str("0.");
        out.push_str(&"0".repeat((-point) as usize));
        out.push_str(&digits);
    } else {
        out.push_str(&digits[..1]);
        if k > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        if exponent >= 0 {
            out.push('+');
        }
        out.push_str(&exponent.to_string());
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
        serde_json::Value::Number(n) => js_number_to_string(n.as_f64().unwrap_or(0.0)),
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
    use super::{
        decode_form_component_lossy, decode_uri_component, encode_uri_component, is_js_whitespace,
        js_number_to_string, js_trim, js_trim_end,
    };

    #[test]
    fn nel_is_not_js_whitespace() {
        // U+0085 NEL is Rust whitespace but not JS whitespace.
        assert!(!is_js_whitespace('\u{85}'));
        assert_eq!(js_trim("\u{85}x\u{85}"), "\u{85}x\u{85}");
        assert_eq!(js_trim_end("x\u{85}"), "x\u{85}");
        assert_eq!(js_trim("\u{feff} x "), "x");
    }

    #[test]
    fn js_number_to_string_matches_ecmascript() {
        assert_eq!(js_number_to_string(42.0), "42");
        assert_eq!(js_number_to_string(1.5), "1.5");
        assert_eq!(js_number_to_string(-0.0), "0");
        assert_eq!(js_number_to_string(1e21), "1e+21");
        assert_eq!(js_number_to_string(1.5e21), "1.5e+21");
        assert_eq!(js_number_to_string(1e-7), "1e-7");
        assert_eq!(js_number_to_string(0.000001), "0.000001");
        assert_eq!(
            js_number_to_string(1.2345678901234568e20),
            "123456789012345680000"
        );
        assert_eq!(js_number_to_string(f64::NAN), "NaN");
        assert_eq!(js_number_to_string(f64::INFINITY), "Infinity");
        assert_eq!(js_number_to_string(f64::NEG_INFINITY), "-Infinity");
    }

    #[test]
    fn decode_uri_component_is_strict() {
        assert_eq!(decode_uri_component("a%20b%2Fc"), Some("a b/c".into()));
        assert_eq!(decode_uri_component("a+b"), Some("a+b".into()));
        assert_eq!(decode_uri_component("%C3%A9"), Some("é".into()));
        assert_eq!(decode_uri_component("%zz"), None);
        // `u8::from_str_radix` copies accepted a leading `+` here.
        assert_eq!(decode_uri_component("%+1"), None);
        assert_eq!(decode_uri_component("%2"), None);
        assert_eq!(decode_uri_component("%FF"), None);
    }

    #[test]
    fn decode_form_component_lossy_matches_urlsearchparams() {
        assert_eq!(decode_form_component_lossy("a+b%20c"), "a b c");
        assert_eq!(decode_form_component_lossy("%zz"), "%zz");
        assert_eq!(decode_form_component_lossy("100%"), "100%");
    }

    #[test]
    fn encode_uri_component_keeps_js_unescaped_set() {
        assert_eq!(encode_uri_component("a!~*'()z"), "a!~*'()z");
        assert_eq!(encode_uri_component("srv*test"), "srv*test");
        assert_eq!(encode_uri_component("a b/c?d"), "a%20b%2Fc%3Fd");
        assert_eq!(encode_uri_component("é"), "%C3%A9");
    }
}
