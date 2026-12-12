//! Pure message part of `packages/server/src/server/workspace-automation-gate.ts`.
//! The async registry/path/metadata orchestration stays TS-side; `assertWorkspaceAutomationAllowed`
//! throws a TS `Error` subclass in TS, so here it returns the message that
//! TS would put in that error (or `None` when allowed).

use serde_json::Value;

/// `formatWorkspaceAutomationBlockedMessage(source)` over JSON
/// `{forge, number, headRepository}`.
pub fn format_workspace_automation_blocked_message(source: &Value) -> String {
    let forge = source.get("forge").and_then(Value::as_str).unwrap_or("");
    let noun = if forge == "gitlab" { "MR" } else { "PR" };
    let number = match source.get("number") {
        Some(Value::Number(n)) => {
            if let Some(i) = n.as_i64() {
                i.to_string()
            } else if let Some(f) = n.as_f64() {
                if f.fract() == 0.0 && f.abs() < 1e21 {
                    format!("{f:.0}")
                } else {
                    format!("{f}")
                }
            } else {
                n.to_string()
            }
        }
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    };
    let head = source
        .get("headRepository")
        .and_then(Value::as_str)
        .unwrap_or("");
    format!("Scripts are blocked for {noun} #{number} from {head}. Run setup to allow them.")
}

/// `assertWorkspaceAutomationAllowed(source)` outcome: `Some(message)` when
/// blocked (TS throws), `None` when allowed (`source` null/undefined/absent).
pub fn workspace_automation_blocked_message(source: Option<&Value>) -> Option<String> {
    match source {
        Some(v) if !v.is_null() => Some(format_workspace_automation_blocked_message(v)),
        _ => None,
    }
}
