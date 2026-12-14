//! Port of `packages/protocol/src/binary-frames/diff.ts` (opcodes
//! 0x40–0x42) plus `runsToTokens`/`materializeDiffFile`.
//!
//! Error messages mirror `InvalidDiffFrameError` strings. Numbers are
//! validated as safe integers: non-finite, negative, fractional, or
//! > 2^53-1 inputs reject exactly where the TS `Writer` rejects.

use serde_json::{json, Map, Value};

pub const DIFF_OPCODE_BEGIN: u8 = 0x40;
pub const DIFF_OPCODE_BODIES: u8 = 0x41;
pub const DIFF_OPCODE_END: u8 = 0x42;

const CHANGES: [&str; 4] = ["added", "modified", "deleted", "renamed"];
const CONTENTS: [&str; 2] = ["text", "binary"];
const KINDS: [&str; 4] = ["context", "add", "remove", "header"];
// Mirrors TS ERRORS = [null, ...codes]: index 0 is the null slot.
const ERRORS: [&str; 6] = [
    "",
    "NOT_GIT_REPO",
    "REF_NOT_FOUND",
    "INVALID_COMPARE",
    "TOO_MANY_SUBSCRIPTIONS",
    "UNKNOWN",
];

pub const DIFF_HIGHLIGHT_STYLES: [Option<&str>; 23] = [
    None,
    Some("keyword"),
    Some("comment"),
    Some("string"),
    Some("number"),
    Some("literal"),
    Some("function"),
    Some("definition"),
    Some("class"),
    Some("type"),
    Some("tag"),
    Some("attribute"),
    Some("property"),
    Some("variable"),
    Some("operator"),
    Some("punctuation"),
    Some("regexp"),
    Some("escape"),
    Some("meta"),
    Some("heading"),
    Some("link"),
    Some("diffAddition"),
    Some("diffDeletion"),
];

type DResult<T> = Result<T, String>;

fn err(msg: &str) -> String {
    msg.to_string()
}

struct Writer {
    bytes: Vec<u8>,
}

impl Writer {
    fn byte(&mut self, value: u8) -> DResult<()> {
        self.bytes.push(value);
        Ok(())
    }
    fn uint(&mut self, value: i64) -> DResult<()> {
        if value < 0 {
            return Err(err("Invalid unsigned integer"));
        }
        let mut v = value as u64;
        loop {
            let next = (v % 128) as u8;
            v /= 128;
            self.bytes.push(next + if v > 0 { 128 } else { 0 });
            if v == 0 {
                return Ok(());
            }
        }
    }
    fn str(&mut self, value: &str) {
        self.uint(value.len() as i64).expect("len fits");
        self.bytes.extend_from_slice(value.as_bytes());
    }
}

fn get_str<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("")
}

fn get_uint(v: &Value, key: &str) -> DResult<i64> {
    match v.get(key) {
        Some(Value::Number(n)) => match n.as_i64() {
            Some(i) if (0..=9_007_199_254_740_991).contains(&i) => Ok(i),
            _ => Err(err("Invalid unsigned integer")),
        },
        _ => Err(err("Invalid unsigned integer")),
    }
}

fn get_byte(v: &Value, key: &str) -> DResult<i64> {
    match get_uint(v, key) {
        Ok(n) if n <= 255 => Ok(n),
        _ => Err(err("Invalid byte")),
    }
}

fn get_array<'a>(v: &'a Value, key: &str) -> Vec<&'a Value> {
    v.get(key)
        .and_then(Value::as_array)
        .map(|a| a.iter().collect())
        .unwrap_or_default()
}

fn validate_runs(line: &Value) -> DResult<()> {
    let Some(runs) = line.get("runs").and_then(Value::as_array) else {
        return Ok(());
    };
    let mut length: i64 = 0;
    for run in runs {
        let n = match run.get("length") {
            Some(Value::Number(num)) => match num.as_i64() {
                Some(i) if i > 0 && i <= 9_007_199_254_740_991 => i,
                _ => return Err(err("Invalid run length")),
            },
            _ => return Err(err("Invalid run length")),
        };
        // Checked: many max-safe-integer runs must reject, not wrap
        // (release) or panic (debug) into a covering total.
        length = match length.checked_add(n) {
            Some(total) => total,
            None => return Err(err("Runs do not cover line")),
        };
    }
    let content = get_str(line, "content");
    if length != agents_js::js_text::js_len(content) as i64 {
        return Err(err("Runs do not cover line"));
    }
    Ok(())
}

fn write_line(w: &mut Writer, line: &Value) -> DResult<()> {
    validate_runs(line)?;
    let type_idx = KINDS
        .iter()
        .position(|k| *k == get_str(line, "type"))
        .unwrap_or(usize::MAX);
    if type_idx == usize::MAX {
        // TS: indexOf -> -1; | 128 keeps -1 in JS bitwise == 255-ish;
        // the byte validator then rejects via Number.isInteger range.
        // Mirror by rejecting.
        return Err(err("Invalid byte"));
    }
    let has_runs = line.get("runs").is_some_and(|v| !v.is_null());
    w.byte((type_idx as u8) | if has_runs { 128 } else { 0 })?;
    w.str(get_str(line, "content"));
    let runs = line.get("runs").and_then(Value::as_array);
    w.uint(runs.map(|r| r.len() as i64).unwrap_or(0))?;
    if let Some(runs) = runs {
        for run in runs {
            let style = run.get("style").and_then(Value::as_str);
            let idx = DIFF_HIGHLIGHT_STYLES
                .iter()
                .position(|s| *s == style)
                .map(|i| i as i64)
                .unwrap_or(-1);
            w.byte(idx.max(0) as u8)?;
            w.uint(match run.get("length") {
                Some(Value::Number(n)) => n.as_i64().unwrap_or(-1),
                _ => -1,
            })?;
        }
    }
    Ok(())
}

/// `encodeDiffFrame` for a JSON-shaped frame value.
pub fn encode_diff_frame(frame: &Value) -> DResult<Vec<u8>> {
    let mut w = Writer { bytes: Vec::new() };
    let opcode = get_byte(frame, "opcode")?;
    w.byte(opcode as u8)?;
    w.byte(get_byte(frame, "slot")? as u8)?;
    w.byte(1)?;
    w.uint(get_uint(frame, "revision")?)?;
    if opcode == DIFF_OPCODE_BEGIN as i64 {
        w.uint(get_uint(frame, "baseRevision")?)?;
        w.str(get_str(frame, "baseSha"));
        w.str(get_str(frame, "headSha"));
        w.str(get_str(frame, "mergeBaseSha"));
        let entries = get_array(frame, "entries");
        w.uint(entries.len() as i64)?;
        for entry in entries {
            let content = get_str(entry, "content");
            let body = entry.get("body").and_then(Value::as_bool).unwrap_or(false);
            if content == "binary" && body {
                return Err(err("Binary entry has a body"));
            }
            w.str(get_str(entry, "path"));
            w.str(entry.get("oldPath").and_then(Value::as_str).unwrap_or(""));
            let change_idx = CHANGES
                .iter()
                .position(|c| *c == get_str(entry, "change"))
                .ok_or_else(|| err("Invalid byte"))?;
            let content_idx = CONTENTS
                .iter()
                .position(|c| *c == content)
                .ok_or_else(|| err("Invalid byte"))?;
            w.byte(change_idx as u8)?;
            w.byte(content_idx as u8)?;
            w.uint(get_uint(entry, "additions")?)?;
            w.uint(get_uint(entry, "deletions")?)?;
            w.byte(if body { 1 } else { 0 })?;
        }
    } else if opcode == DIFF_OPCODE_BODIES as i64 {
        let files = get_array(frame, "files");
        w.uint(files.len() as i64)?;
        for file in files {
            w.str(get_str(file, "path"));
            let hunks = get_array(file, "hunks");
            w.uint(hunks.len() as i64)?;
            for hunk in hunks {
                w.uint(get_uint(hunk, "oldStart")?)?;
                w.uint(get_uint(hunk, "oldCount")?)?;
                w.uint(get_uint(hunk, "newStart")?)?;
                w.uint(get_uint(hunk, "newCount")?)?;
                let lines = get_array(hunk, "lines");
                w.uint(lines.len() as i64)?;
                for line in lines {
                    write_line(&mut w, line)?;
                }
            }
        }
    } else {
        let too_large = frame
            .get("diffTooLarge")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        w.byte(if too_large { 1 } else { 0 })?;
        let omitted = get_array(frame, "omitted");
        w.uint(omitted.len() as i64)?;
        for path in omitted {
            w.str(path.as_str().unwrap_or(""));
        }
        let error_obj = frame.get("error").filter(|v| !v.is_null());
        let code_idx = match error_obj {
            Some(e) => {
                let code = get_str(e, "code");
                ERRORS
                    .iter()
                    .position(|c| *c == code)
                    .map(|i| i as u8)
                    .unwrap_or(255)
            }
            None => 0,
        };
        if code_idx == 255 {
            return Err(err("Invalid byte"));
        }
        w.byte(code_idx)?;
        w.str(error_obj.map(|e| get_str(e, "message")).unwrap_or(""));
    }
    Ok(w.bytes)
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn byte(&mut self) -> DResult<u8> {
        if self.offset >= self.bytes.len() {
            return Err(err("Truncated diff frame"));
        }
        let b = self.bytes[self.offset];
        self.offset += 1;
        Ok(b)
    }
    fn uint(&mut self) -> DResult<i64> {
        let mut value: i64 = 0;
        let mut factor: i64 = 1;
        for _ in 0..8 {
            let byte = self.byte()?;
            value += (byte as i64 & 127) * factor;
            if value > 9_007_199_254_740_991 {
                return Err(err("Integer overflow"));
            }
            if byte < 128 {
                return Ok(value);
            }
            factor *= 128;
        }
        Err(err("Invalid varint"))
    }
    fn count(&mut self) -> DResult<i64> {
        let value = self.uint()?;
        if value > (self.bytes.len() - self.offset) as i64 {
            return Err(err("Count exceeds frame"));
        }
        Ok(value)
    }
    fn str(&mut self) -> DResult<String> {
        let size = self.count()? as usize;
        let start = self.offset;
        self.offset += size;
        std::str::from_utf8(&self.bytes[start..self.offset])
            .map(str::to_string)
            .map_err(|_| err("Invalid UTF-8"))
    }
    fn done(&self) -> DResult<()> {
        if self.offset != self.bytes.len() {
            return Err(err("Trailing bytes"));
        }
        Ok(())
    }
}

fn enum_at<'a>(values: &[&'a str], index: u8) -> DResult<&'a str> {
    values
        .get(index as usize)
        .copied()
        .ok_or_else(|| err("Unknown enum value"))
}

fn read_line(r: &mut Reader) -> DResult<Value> {
    let flags = r.byte()?;
    let ty = enum_at(&KINDS, flags & 127)?;
    let content = r.str()?;
    let count = r.count()?;
    let mut runs = Vec::new();
    for _ in 0..count {
        let style_index = r.byte()?;
        let style = DIFF_HIGHLIGHT_STYLES
            .get(style_index as usize)
            .copied()
            .flatten();
        runs.push(json!({"style": style, "length": r.uint()?}));
    }
    if flags & 128 == 0 {
        if count != 0 {
            return Err(err("Runs without flag"));
        }
        return Ok(json!({"type": ty, "content": content}));
    }
    let line = json!({"type": ty, "content": content, "runs": runs});
    validate_runs(&line)?;
    Ok(line)
}

/// `decodeDiffFrame`.
pub fn decode_diff_frame(bytes: &[u8]) -> DResult<Value> {
    let mut r = Reader { bytes, offset: 0 };
    let opcode = r.byte()?;
    let slot = r.byte()?;
    if r.byte()? != 1 {
        return Err(err("Unknown diff version"));
    }
    let revision = r.uint()?;
    let frame = if opcode == DIFF_OPCODE_BEGIN {
        let base_revision = r.uint()?;
        let base_sha = r.str()?;
        let head_sha = r.str()?;
        let merge_base_sha = r.str()?;
        let count = r.count()?;
        let mut entries = Vec::new();
        for _ in 0..count {
            let path = r.str()?;
            let old_path_raw = r.str()?;
            let old_path = if old_path_raw.is_empty() {
                Value::Null
            } else {
                Value::String(old_path_raw)
            };
            let change = enum_at(&CHANGES, r.byte()?)?;
            let content = enum_at(&CONTENTS, r.byte()?)?;
            let additions = r.uint()?;
            let deletions = r.uint()?;
            let body_byte = r.byte()?;
            if body_byte > 1 || (content == "binary" && body_byte != 0) {
                return Err(err("Invalid entry body"));
            }
            entries.push(json!({
                "path": path, "oldPath": old_path, "change": change, "content": content,
                "additions": additions, "deletions": deletions, "body": body_byte == 1,
            }));
        }
        json!({
            "opcode": opcode, "slot": slot, "revision": revision,
            "baseRevision": base_revision, "baseSha": base_sha, "headSha": head_sha,
            "mergeBaseSha": merge_base_sha, "entries": entries,
        })
    } else if opcode == DIFF_OPCODE_BODIES {
        let count = r.count()?;
        let mut files = Vec::new();
        for _ in 0..count {
            let path = r.str()?;
            let hunk_count = r.count()?;
            let mut hunks = Vec::new();
            for _ in 0..hunk_count {
                let old_start = r.uint()?;
                let old_count = r.uint()?;
                let new_start = r.uint()?;
                let new_count = r.uint()?;
                let line_count = r.count()?;
                let mut lines = Vec::new();
                for _ in 0..line_count {
                    lines.push(read_line(&mut r)?);
                }
                hunks.push(json!({
                    "oldStart": old_start, "oldCount": old_count,
                    "newStart": new_start, "newCount": new_count, "lines": lines,
                }));
            }
            files.push(json!({"path": path, "hunks": hunks}));
        }
        json!({"opcode": opcode, "slot": slot, "revision": revision, "files": files})
    } else if opcode == DIFF_OPCODE_END {
        let flags = r.byte()?;
        if flags > 1 {
            return Err(err("Unknown flags"));
        }
        let count = r.count()?;
        let mut omitted = Vec::new();
        for _ in 0..count {
            omitted.push(Value::String(r.str()?));
        }
        let code_idx = r.byte()?;
        let code = if code_idx == 0 {
            None
        } else {
            // ERRORS[0] is null; codes 1..=5 are strings, 6.. invalid.
            match ERRORS.get(code_idx as usize) {
                Some(s) if !s.is_empty() => Some(*s),
                _ => return Err(err("Unknown enum value")),
            }
        };
        let message = r.str()?;
        let error = match code {
            Some(c) => json!({"code": c, "message": message}),
            None => Value::Null,
        };
        json!({
            "opcode": opcode, "slot": slot, "revision": revision,
            "diffTooLarge": flags == 1, "omitted": omitted, "error": error,
        })
    } else {
        return Err(err("Unknown diff opcode"));
    };
    r.done()?;
    Ok(frame)
}

/// `runsToTokens`: UTF-16 slicing by run offsets.
pub fn runs_to_tokens(line: &Value) -> Vec<Value> {
    let content = get_str(line, "content");
    let units: Vec<u16> = content.encode_utf16().collect();
    let mut offset = 0usize;
    let mut out = Vec::new();
    if let Some(runs) = line.get("runs").and_then(Value::as_array) {
        for run in runs {
            let len = run
                .get("length")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                .max(0) as usize;
            let end = offset.saturating_add(len).min(units.len());
            let text = String::from_utf16_lossy(&units[offset.min(units.len())..end]);
            out.push(
                json!({"text": text, "style": run.get("style").cloned().unwrap_or(Value::Null)}),
            );
            offset = offset.saturating_add(len);
        }
    }
    out
}

/// `materializeDiffFile`.
pub fn materialize_diff_file(entry: &Value, body: Option<&Value>, omitted: bool) -> Value {
    let content = get_str(entry, "content");
    let status = if content == "binary" {
        "binary"
    } else if omitted {
        "too_large"
    } else {
        "ok"
    };
    let hunks: Vec<Value> = match body {
        Some(body) => get_array(body, "hunks")
            .iter()
            .map(|hunk| {
                let lines: Vec<Value> = get_array(hunk, "lines")
                    .iter()
                    .map(|line| {
                        if let Some(runs) = line.get("runs").filter(|v| !v.is_null()) {
                            let _ = runs;
                            json!({
                                "type": get_str(line, "type"),
                                "content": get_str(line, "content"),
                                "tokens": runs_to_tokens(line),
                            })
                        } else {
                            json!({"type": get_str(line, "type"), "content": get_str(line, "content")})
                        }
                    })
                    .collect();
                json!({
                    "oldStart": hunk.get("oldStart").cloned().unwrap_or(Value::Null),
                    "oldCount": hunk.get("oldCount").cloned().unwrap_or(Value::Null),
                    "newStart": hunk.get("newStart").cloned().unwrap_or(Value::Null),
                    "newCount": hunk.get("newCount").cloned().unwrap_or(Value::Null),
                    "lines": lines,
                })
            })
            .collect(),
        None => Vec::new(),
    };
    let mut file = Map::new();
    file.insert(
        "path".to_string(),
        Value::String(get_str(entry, "path").to_string()),
    );
    file.insert(
        "isNew".to_string(),
        Value::Bool(get_str(entry, "change") == "added"),
    );
    file.insert(
        "isDeleted".to_string(),
        Value::Bool(get_str(entry, "change") == "deleted"),
    );
    file.insert(
        "additions".to_string(),
        entry.get("additions").cloned().unwrap_or(Value::Null),
    );
    file.insert(
        "deletions".to_string(),
        entry.get("deletions").cloned().unwrap_or(Value::Null),
    );
    file.insert("hunks".to_string(), Value::Array(hunks));
    file.insert("status".to_string(), Value::String(status.to_string()));
    if let Some(old_path) = entry.get("oldPath").filter(|v| !v.is_null()) {
        file.insert("oldPath".to_string(), old_path.clone());
    }
    Value::Object(file)
}

#[cfg(test)]
mod overflow_tests {
    use super::*;
    #[test]
    fn run_length_overflow_rejected_and_tokens_saturate() {
        let runs: Vec<Value> = (0..1025)
            .map(|_| json!({"length": 9007199254740991i64, "style": null}))
            .collect();
        let line = json!({"content": "a", "runs": runs});
        assert!(validate_runs(&line).is_err());
        let tokens = runs_to_tokens(&json!({"content":"ab","runs":[
            {"length": i64::MAX, "style": null},
            {"length": i64::MAX, "style": null},
            {"length": i64::MAX, "style": null}]}));
        assert_eq!(tokens.len(), 3);
    }
}
