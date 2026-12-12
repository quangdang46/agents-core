//! Pure hub problem formatting (`packages/cli/src/commands/hub/hub-client/internal/problem.ts` subset).
//! Fetch/body read stays TS; field-issue formatting + secret redaction are ported.

use serde_json::Value;

fn format_path_segments(path: &[Value]) -> String {
    let mut formatted = String::new();
    for seg in path {
        if let Some(n) = seg.as_i64() {
            formatted.push_str(&format!("[{n}]"));
        } else if let Some(n) = seg.as_u64() {
            formatted.push_str(&format!("[{n}]"));
        } else if let Some(s) = seg.as_str() {
            if formatted.is_empty() {
                formatted.push_str(s);
            } else {
                formatted.push('.');
                formatted.push_str(s);
            }
        }
    }
    formatted
}

pub fn format_issue_path(path: Option<&Value>) -> Option<String> {
    match path {
        None => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Array(arr)) => {
            let first_str = arr.first().and_then(|v| v.as_str());
            if let Some(file) = first_str {
                if file.starts_with(".paseo/") && arr.len() > 1 {
                    let rest = format_path_segments(&arr[1..]);
                    return Some(format!("{file}: {rest}"));
                }
            }
            let formatted = format_path_segments(arr);
            if formatted.is_empty() {
                None
            } else {
                Some(formatted)
            }
        }
        _ => None,
    }
}

pub fn format_field_issues(errors: Option<&Value>, issues: Option<&Value>) -> Option<String> {
    if let Some(errs) = errors {
        if let Some(arr) = errs.as_array() {
            let lines = format_array_issues(arr);
            return if lines.is_empty() {
                None
            } else {
                Some(lines.join("\n"))
            };
        }
    }
    if let Some(arr) = issues.and_then(|v| v.as_array()) {
        let lines = format_array_issues(arr);
        return if lines.is_empty() {
            None
        } else {
            Some(lines.join("\n"))
        };
    }
    if let Some(rec) = errors.and_then(|v| v.as_object()) {
        let mut lines = Vec::new();
        for (field, messages) in rec {
            if let Some(arr) = messages.as_array() {
                for m in arr {
                    if let Some(s) = m.as_str() {
                        lines.push(format!("{field}: {s}"));
                    }
                }
            }
        }
        if lines.is_empty() {
            None
        } else {
            Some(lines.join("\n"))
        }
    } else {
        None
    }
}

fn format_array_issues(arr: &[Value]) -> Vec<String> {
    arr.iter()
        .map(|issue| {
            let message = issue
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let field = issue
                .get("field")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .or_else(|| format_issue_path(issue.get("path")));
            match field {
                Some(f) => format!("{f}: {message}"),
                None => message,
            }
        })
        .collect()
}

pub fn redact_secret(value: &str, secret: Option<&str>) -> String {
    match secret {
        None => value.to_string(),
        Some(s) => value.replace(s, "[redacted]"),
    }
}

pub fn hub_problem_code(status: i64) -> &'static str {
    match status {
        422 => "HUB_VALIDATION_FAILED",
        404 => "HUB_NOT_FOUND",
        _ => "HUB_REQUEST_FAILED",
    }
}

pub fn hub_problem_title(
    title: Option<&str>,
    detail: Option<&str>,
    failure_message: &str,
    status: i64,
    has_details: bool,
) -> String {
    let fallback = format!("{failure_message} with HTTP {status}");
    let resolved_title = title.unwrap_or(&fallback);
    if has_details || detail.is_none() {
        resolved_title.to_string()
    } else {
        format!("{}: {}", resolved_title, detail.unwrap())
    }
}

pub fn nonconforming(status: i64) -> (String, String) {
    (
        "HUB_INVALID_RESPONSE".to_string(),
        format!("Hub returned nonconforming problem details for HTTP {status}."),
    )
}
pub fn malformed(status: i64) -> (String, String) {
    (
        "HUB_INVALID_RESPONSE".to_string(),
        format!("Hub returned malformed problem details for HTTP {status}."),
    )
}
