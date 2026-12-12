//! Pure usage presentation text (`packages/cli/src/commands/usage/presentation.ts` subset).
//! Table rendering (`renderTable`) stays TS; text fragments are ported.

use serde_json::Value;

fn value_of(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => "-".to_string(),
        Some(x) => agents_kernel_js::js_text::js_value_to_string(x),
    }
}

fn percent_of(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => "-".to_string(),
        Some(x) => format!("{}%", agents_kernel_js::js_text::js_value_to_string(x)),
    }
}

fn problem_text(problem: &Value) -> String {
    let kind = problem.get("kind").and_then(|v| v.as_str()).unwrap_or("");
    if kind == "no_quota" {
        return problem
            .get("detail")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
    }
    let refreshed = problem.get("refreshedBy").and_then(|v| v.as_str());
    let remedy = match refreshed {
        Some(r) => format!("Run {r} to refresh login."),
        None => "Sign in again.".to_string(),
    };
    if kind == "expired" {
        let expires = problem
            .get("expiresAt")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        return format!("Login expired at {expires}. {remedy}");
    }
    let status = problem
        .get("status")
        .map(agents_kernel_js::js_text::js_value_to_string)
        .unwrap_or_default();
    format!("Login rejected (HTTP {status}). {remedy}")
}

fn failure_text(report: &Value) -> String {
    let status = report.get("status").and_then(|v| v.as_str()).unwrap_or("");
    match status {
        "not_fetched" => "Not fetched yet. Run with --refresh to fetch it.".to_string(),
        "error" => {
            let error = report.get("error").and_then(|v| v.as_str()).unwrap_or("");
            match report.get("retryAt").and_then(|v| v.as_str()) {
                Some(retry) => format!("{error} Retrying at {retry}."),
                None => error.to_string(),
            }
        }
        "unavailable" => problem_text(report.get("problem").unwrap_or(&Value::Null)),
        _ => "-".to_string(),
    }
}

fn window_text(window: &Value) -> String {
    let label = window.get("label").and_then(|v| v.as_str()).unwrap_or("");
    format!(
        "{label}: {} used, {} remaining",
        percent_of(window.get("usedPct")),
        percent_of(window.get("remainingPct"))
    )
}

fn balance_text(balance: &Value) -> String {
    let label = balance.get("label").and_then(|v| v.as_str()).unwrap_or("");
    let unit = balance.get("unit").and_then(|v| v.as_str()).unwrap_or("");
    format!(
        "{label}: {} used, {} remaining, {} limit ({unit})",
        value_of(balance.get("used")),
        value_of(balance.get("remaining")),
        value_of(balance.get("limit"))
    )
}

fn available_summary_lines(report: &Value) -> Vec<String> {
    let mut lines: Vec<String> = report
        .get("windows")
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().map(window_text).collect())
        .unwrap_or_default();
    if let Some(balances) = report.get("balances").and_then(|v| v.as_array()) {
        lines.extend(balances.iter().map(balance_text));
    }
    if lines.is_empty() {
        lines.push("-".to_string());
    }
    lines
}

pub fn usage_summary_lines(entry: &Value) -> Vec<String> {
    let report = entry.get("report").cloned().unwrap_or(Value::Null);
    if report.get("status").and_then(|v| v.as_str()) != Some("available") {
        let mut lines = vec![failure_text(&report)];
        if let Some(login_errors) = entry.get("loginErrors").and_then(|v| v.as_array()) {
            for login in login_errors {
                let harness = login.get("harness").and_then(|v| v.as_str()).unwrap_or("");
                let sub = login.get("report").cloned().unwrap_or(Value::Null);
                lines.push(format!("{harness}: {}", failure_text(&sub)));
            }
        }
        if let Some(last) = entry.get("lastSuccessful").filter(|v| !v.is_null()) {
            let fetched = last.get("fetchedAt").and_then(|v| v.as_str()).unwrap_or("");
            lines.push(format!("Last successful: {fetched}"));
            if let Some(sub_report) = last.get("report") {
                for line in available_summary_lines(sub_report) {
                    lines.push(format!("Retained: {line}"));
                }
            }
        } else {
            lines.push("No successful update".to_string());
        }
        return lines;
    }
    let mut lines = available_summary_lines(&report);
    lines.push(format!(
        "Last successful: {}",
        successful_time(entry).unwrap_or_default()
    ));
    lines
}

pub fn successful_time(entry: &Value) -> Option<String> {
    let report = entry.get("report");
    if report
        .and_then(|r| r.get("status"))
        .and_then(|v| v.as_str())
        == Some("available")
    {
        return entry
            .get("successfulAt")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .or_else(|| {
                entry
                    .get("fetchedAt")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            });
    }
    entry
        .get("lastSuccessful")
        .and_then(|v| v.get("fetchedAt"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn available_details_lines(report: &Value) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    lines.push(format!("Plan: {}", value_of(report.get("planLabel"))));
    lines.push("Windows:".to_string());
    let windows = report.get("windows").and_then(|v| v.as_array());
    if windows.is_none_or(|a| a.is_empty()) {
        lines.push("  -".to_string());
    } else if let Some(arr) = windows {
        for window in arr {
            let id = window.get("id").and_then(|v| v.as_str()).unwrap_or("");
            lines.push(format!("  {} [{}]", window_text(window), id));
            lines.push(format!("    Resets: {}", value_of(window.get("resetsAt"))));
            if !window.get("runsOutAt").unwrap_or(&Value::Null).is_null() {
                lines.push(format!(
                    "    Runs out: {}",
                    value_of(window.get("runsOutAt"))
                ));
            }
            if !window.get("shortfallPct").unwrap_or(&Value::Null).is_null() {
                lines.push(format!(
                    "    Shortfall: {}",
                    percent_of(window.get("shortfallPct"))
                ));
            }
        }
    }
    lines.push("Balances:".to_string());
    let balances = report.get("balances").and_then(|v| v.as_array());
    if balances.is_none_or(|a| a.is_empty()) {
        lines.push("  -".to_string());
    } else if let Some(arr) = balances {
        for balance in arr {
            let id = balance.get("id").and_then(|v| v.as_str()).unwrap_or("");
            lines.push(format!("  {} [{}]", balance_text(balance), id));
            lines.push(format!("    Resets: {}", value_of(balance.get("resetsAt"))));
        }
    }
    lines.push("Details:".to_string());
    let details = report.get("details").and_then(|v| v.as_array());
    if details.is_none_or(|a| a.is_empty()) {
        lines.push("  -".to_string());
    } else if let Some(arr) = details {
        for detail in arr {
            let label = detail.get("label").and_then(|v| v.as_str()).unwrap_or("");
            let value = detail.get("value").and_then(|v| v.as_str()).unwrap_or("");
            lines.push(format!("  {label}: {value}"));
        }
    }
    lines
}

pub fn usage_inspect_lines(entry: &Value) -> Vec<String> {
    let report = entry.get("report").cloned().unwrap_or(Value::Null);
    let mut lines = vec![
        format!("Report ID: {}", value_of(entry.get("id"))),
        format!("Source: {}", value_of(entry.get("sourceLabel"))),
        format!("Source ID: {}", value_of(entry.get("sourceId"))),
        format!(
            "Account: {}",
            value_of(entry.get("account").and_then(|a| a.get("label")))
        ),
        format!("Status: {}", value_of(report.get("status"))),
        format!("Latest attempt: {}", value_of(entry.get("fetchedAt"))),
    ];
    let available_report = if report.get("status").and_then(|v| v.as_str()) == Some("available") {
        Some(report.clone())
    } else {
        entry
            .get("lastSuccessful")
            .and_then(|ls| ls.get("report"))
            .cloned()
    };
    let successful_at = successful_time(entry);
    match successful_at {
        Some(s) => lines.push(format!("Last successful: {s}")),
        None => lines.push("No successful update".to_string()),
    }
    if report.get("status").and_then(|v| v.as_str()) != Some("available") {
        lines.push(format!("Reason: {}", failure_text(&report)));
    }
    if let Some(rep) = available_report.as_ref() {
        if report.get("status").and_then(|v| v.as_str()) != Some("available") {
            lines.push("Retained usage:".to_string());
        }
        lines.extend(available_details_lines(rep));
    }
    if let Some(login_errors) = entry.get("loginErrors").and_then(|v| v.as_array()) {
        if !login_errors.is_empty() {
            lines.push("Login failures:".to_string());
            for login in login_errors {
                let harness = login.get("harness").and_then(|v| v.as_str()).unwrap_or("");
                let sub = login.get("report").cloned().unwrap_or(Value::Null);
                lines.push(format!("  {harness}: {}", failure_text(&sub)));
            }
        }
    }
    lines
}
