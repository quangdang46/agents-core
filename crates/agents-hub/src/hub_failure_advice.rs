//! Hub run failure classification helpers (pure parts of
//! `packages/cli/src/commands/hub/run/internal/failures.ts`).
//!
//! `explainRunFailure` is async (it lists triggers) — the classification
//! decision core is ported here as explicit branching data; the trigger-list
//! follow-ups stay TS.

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubErrorShape {
    pub code: String,
    pub message: String,
    pub details: Option<String>,
    pub problem_status: Option<i64>,
    pub problem_code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HubFailureKind {
    NotHubCommandError,
    MissingTrigger { project_undefined: bool },
    InvalidInput,
    ActorForbidden,
    SignIn401,
    RetryWithDeliveryKey,
    Passthrough,
}

pub fn classify_hub_failure(error: &HubErrorShape, attempt: &HubAttemptShape) -> HubFailureKind {
    if error.problem_code.as_deref() == Some("trigger_not_found")
        || error.problem_code.as_deref() == Some("project_not_found")
    {
        if attempt.project_undefined {
            return HubFailureKind::MissingTrigger {
                project_undefined: true,
            };
        }
        return HubFailureKind::Passthrough;
    }
    if error.problem_code.as_deref() == Some("invalid_input") {
        return HubFailureKind::InvalidInput;
    }
    if error.problem_code.as_deref() == Some("actor_forbidden") {
        return HubFailureKind::ActorForbidden;
    }
    if error.problem_status == Some(401) {
        return HubFailureKind::SignIn401;
    }
    if error.problem_status.is_none()
        || error.problem_status.unwrap() >= 500
        || error.problem_code.as_deref() == Some("dispatch_conflict")
        || error.code == "HUB_INVALID_RESPONSE"
    {
        return HubFailureKind::RetryWithDeliveryKey;
    }
    HubFailureKind::Passthrough
}

#[derive(Debug, Clone)]
pub struct HubAttemptShape {
    pub project_undefined: bool,
    pub trigger: String,
    pub origin: String,
    pub delivery_key: String,
    pub key_from_caller: bool,
}

pub fn sign_in_advice(origin: &str) -> String {
    format!("Run `agents hub login {origin}`, or check --api-key and AGENTS_CORE_HUB_API_KEY (legacy PASEO_HUB_API_KEY).")
}

pub fn actor_forbidden_advice() -> &'static str {
    "Pass --actor <name> with a name listed in the trigger's filters.from_users."
}

pub fn retry_delivery_key_advice(delivery_key: &str) -> String {
    format!("If Hub received the request, retry with --delivery-key {delivery_key} to avoid starting it twice.")
}

pub fn correction_advice() -> &'static str {
    "Send the corrected request with a new --delivery-key."
}

pub fn advise_details(details: Option<&str>, advice: &str) -> String {
    match details {
        None => advice.to_string(),
        Some(d) => format!("{d}\n{advice}"),
    }
}

pub fn invalid_input_reasons(details: Option<&str>) -> Option<String> {
    details.map(|d| {
        let mut out = String::new();
        out.push_str(d);
        let mut cleaned = String::new();
        cleaned.push_str(&out);
        cleaned = cleaned.replace("\ninput: ", "\n");
        if let Some(rest) = cleaned.strip_prefix("input: ") {
            cleaned = rest.to_string();
        }
        cleaned.replace('\n', "; ")
    })
}

pub fn available_triggers(names_runnable: &[String]) -> String {
    let mut names: Vec<String> = names_runnable.to_vec();
    names.sort();
    if names.is_empty() {
        "No manual triggers yet. Add `manual.run: {}` under `on` and deploy one.".to_string()
    } else {
        format!("Manual triggers: {}", names.join(", "))
    }
}

pub fn is_runnable(enabled: bool, manual: bool) -> bool {
    enabled && manual
}
