//! Minimal YAML emitter matching the default `yaml` package
//! `stringify` output for JSON-shaped values (block mappings/sequences,
//! 2-space indent, `[]`/`{}` flow for empties, `|-` block scalars for
//! multiline strings, double-quoted style for strings that would
//! otherwise re-parse as another type or break the grammar).
//!
//! Used by the CLI output renderers (`renderYaml`/`renderYamlDoc` are
//! thin wrappers that pick the document; the serializer callback itself
//! cannot cross napi, so the harness supplies the serialized value).

use serde_json::Value;

fn needs_quotes(s: &str) -> bool {
    if s.is_empty() {
        return true;
    }
    let lower = s.to_lowercase();
    if matches!(
        lower.as_str(),
        "true"
            | "false"
            | "null"
            | "~"
            | "yes"
            | "no"
            | "on"
            | "off"
            | ".inf"
            | "-.inf"
            | "+.inf"
            | ".nan"
    ) {
        return true;
    }
    // Number-like (JS Number(s) finite and s trimmed): quoted by the yaml pkg.
    if !s.trim().is_empty() && s.parse::<f64>().is_ok() {
        return true;
    }
    let trimmed = s.trim();
    if trimmed != s || s.starts_with(|c: char| "!&*?|>%@`\"'#,[]{}:.-".contains(c)) {
        // '-' only needs quotes when followed by space/end; handled below.
        if !(s.starts_with('-') && s.len() > 1 && !s[1..].starts_with(' ')) {
            return true;
        }
    }
    if s.contains(": ") || s.ends_with(':') || s.contains(" #") || s.contains('\t') {
        return true;
    }
    if s.chars().any(|c| (c as u32) < 0x20 && c != '\n') {
        return true;
    }
    false
}

fn is_multiline_plain(s: &str) -> bool {
    // yaml pkg uses |- block style for strings containing \n when they
    // do not need double-quoting for other reasons.
    s.contains('\n')
        && !s.chars().any(|c| (c as u32) < 0x20 && c != '\n')
        && !needs_quotes(&s.replace('\n', " "))
}

fn scalar(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        Value::Number(n) => agents_js::js_text::js_number_to_string(n.as_f64().unwrap_or(0.0)),
        Value::String(s) => {
            if needs_quotes(s) {
                double_quote(s)
            } else {
                s.clone()
            }
        }
        // Non-empty containers reaching scalar position (deeply nested
        // arrays the block emitter does not unroll) render as JSON flow,
        // which is valid YAML, instead of panicking.
        other => serde_json::to_string(other).unwrap_or_else(|_| "null".to_string()),
    }
}

fn double_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\x{:02X}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn write_block_scalar(out: &mut String, s: &str, indent: usize) {
    // |- (strip): final newline of the source is dropped by the clip.
    let pad = " ".repeat(indent);
    out.push_str("|-\n");
    for (i, line) in s.split('\n').enumerate() {
        if i > 0 || !line.is_empty() {
            out.push_str(&pad);
            out.push_str(line);
        }
        out.push('\n');
    }
}

fn emit(value: &Value, indent: usize, out: &mut String) {
    match value {
        Value::Object(map) => {
            if map.is_empty() {
                out.push_str("{}\n");
                return;
            }
            let pad = " ".repeat(indent);
            for (key, val) in map {
                out.push_str(&pad);
                out.push_str(&scalar(&Value::String(key.clone())));
                out.push(':');
                match val {
                    Value::Object(m) if !m.is_empty() => {
                        out.push('\n');
                        emit(val, indent + 2, out);
                    }
                    Value::Array(a) if !a.is_empty() => {
                        out.push('\n');
                        emit(val, indent + 2, out);
                    }
                    Value::String(s) if is_multiline_plain(s) => {
                        out.push(' ');
                        write_block_scalar(out, s, indent + 2);
                    }
                    _ => {
                        out.push(' ');
                        out.push_str(&scalar_or_empty(val));
                        out.push('\n');
                    }
                }
            }
        }
        Value::Array(items) => {
            if items.is_empty() {
                out.push_str("[]\n");
                return;
            }
            let pad = " ".repeat(indent);
            for item in items {
                out.push_str(&pad);
                out.push_str("- ");
                match item {
                    Value::Object(m) if !m.is_empty() => {
                        // First pair shares the "- " line.
                        let mut first = true;
                        for (key, val) in m {
                            if !first {
                                out.push_str(&" ".repeat(indent + 2));
                            }
                            first = false;
                            out.push_str(&scalar(&Value::String(key.clone())));
                            out.push(':');
                            match val {
                                Value::Object(mm) if !mm.is_empty() => {
                                    out.push('\n');
                                    emit(val, indent + 4, out);
                                }
                                Value::Array(aa) if !aa.is_empty() => {
                                    out.push('\n');
                                    emit(val, indent + 4, out);
                                }
                                Value::String(s) if is_multiline_plain(s) => {
                                    out.push(' ');
                                    write_block_scalar(out, s, indent + 4);
                                }
                                _ => {
                                    out.push(' ');
                                    out.push_str(&scalar_or_empty(val));
                                    out.push('\n');
                                }
                            }
                        }
                    }
                    Value::Array(a) if !a.is_empty() => {
                        // Nested sequence shares the "- " line ("- - 1"):
                        // emit the inner items at indent+2, first prefixed
                        // by the outer "- " already written.
                        let inner_pad = " ".repeat(indent + 2);
                        for (j, sub) in a.iter().enumerate() {
                            if j > 0 {
                                out.push_str(&inner_pad);
                            }
                            out.push_str("- ");
                            match sub {
                                Value::Object(mm) if !mm.is_empty() => {
                                    let mut first = true;
                                    for (key, val) in mm {
                                        if !first {
                                            out.push_str(&" ".repeat(indent + 4));
                                        }
                                        first = false;
                                        out.push_str(&scalar(&Value::String(key.clone())));
                                        out.push(':');
                                        match val {
                                            Value::Object(mmm) if !mmm.is_empty() => {
                                                out.push('\n');
                                                emit(val, indent + 6, out);
                                            }
                                            Value::Array(aaa) if !aaa.is_empty() => {
                                                out.push('\n');
                                                emit(val, indent + 6, out);
                                            }
                                            Value::String(s) if is_multiline_plain(s) => {
                                                out.push(' ');
                                                write_block_scalar(out, s, indent + 6);
                                            }
                                            _ => {
                                                out.push(' ');
                                                out.push_str(&scalar_or_empty(val));
                                                out.push('\n');
                                            }
                                        }
                                    }
                                }
                                Value::String(s) if is_multiline_plain(s) => {
                                    write_block_scalar(out, s, indent + 4);
                                }
                                _ => {
                                    out.push_str(&scalar_or_empty(sub));
                                    out.push('\n');
                                }
                            }
                        }
                    }
                    Value::String(s) if is_multiline_plain(s) => {
                        write_block_scalar(out, s, indent + 2);
                    }
                    _ => {
                        out.push_str(&scalar_or_empty(item));
                        out.push('\n');
                    }
                }
            }
        }
        Value::String(s) if is_multiline_plain(s) => {
            write_block_scalar(out, s, indent);
        }
        _ => {
            out.push_str(&scalar_or_empty(value));
            out.push('\n');
        }
    }
}

fn scalar_or_empty(value: &Value) -> String {
    match value {
        Value::Object(m) if m.is_empty() => "{}".to_string(),
        Value::Array(a) if a.is_empty() => "[]".to_string(),
        _ => scalar(value),
    }
}

/// `YAML.stringify(value)` for JSON-shaped values.
pub fn yaml_stringify(value: &Value) -> String {
    let mut out = String::new();
    emit(value, 0, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deeply_nested_arrays_do_not_panic() {
        assert!(yaml_stringify(&serde_json::json!([[[1]]])).contains("[1]"));
        assert!(yaml_stringify(&serde_json::json!([{"a": [[1]]}])).contains('1'));
    }
}
