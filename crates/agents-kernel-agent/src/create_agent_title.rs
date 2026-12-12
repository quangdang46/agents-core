//! Port of `packages/server/src/server/agent/create-agent-title.ts`.
//!
//! `MAX_INITIAL_AGENT_TITLE_CHARS = min(60, MAX_EXPLICIT_AGENT_TITLE_CHARS)`
//! with the explicit limit at 200, so the initial-title cap is 60.
//! `.trim()` is JS trim; `slice` is UTF-16 based (a cut through an
//! astral char drops the lone high surrogate — Rust strings cannot
//! carry it).

use serde_json::json;

pub const MAX_INITIAL_AGENT_TITLE_CHARS: usize = 60;

fn js_trim(s: &str) -> &str {
    agents_kernel_js::js_text::js_trim(s)
}

fn collapse_ws(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_run = false;
    for ch in s.chars() {
        if agents_kernel_js::js_text::is_js_whitespace(ch) {
            if !in_run {
                out.push(' ');
                in_run = true;
            }
        } else {
            out.push(ch);
            in_run = false;
        }
    }
    out
}

fn slice_utf16(s: &str, max_units: usize) -> String {
    if agents_kernel_js::js_text::js_len(s) <= max_units {
        return s.to_string();
    }
    let mut units: Vec<u16> = s.encode_utf16().take(max_units).collect();
    if units.last().is_some_and(|u| (0xD800..=0xDBFF).contains(u)) {
        units.pop();
    }
    String::from_utf16_lossy(&units)
}

fn derive_initial_agent_title(prompt: &str) -> Option<String> {
    // split(/\r?\n/) then trim each line, first non-empty wins.
    let first = prompt
        .split('\n')
        .map(|line| js_trim(line.strip_suffix('\r').unwrap_or(line)))
        .find(|line| agents_kernel_js::js_text::js_len(line) > 0)?;
    let collapsed = collapse_ws(first);
    let normalized = js_trim(&collapsed);
    if normalized.is_empty() {
        return None;
    }
    let sliced = slice_utf16(normalized, MAX_INITIAL_AGENT_TITLE_CHARS);
    let clamped = js_trim(&sliced).to_string();
    if clamped.is_empty() {
        None
    } else {
        Some(clamped)
    }
}

/// `resolveCreateAgentTitles({configTitle, initialPrompt})` (both already
/// resolved to Option<String> by the caller, mirroring the TS nullables).
pub fn resolve_create_agent_titles(
    config_title: Option<&str>,
    initial_prompt: Option<&str>,
) -> serde_json::Value {
    let explicit = config_title
        .filter(|t| !js_trim(t).is_empty())
        .map(|t| js_trim(t).to_string());
    let provisional = match &explicit {
        Some(_) => explicit.clone(),
        None => initial_prompt
            .map(js_trim)
            .filter(|p| !p.is_empty())
            .and_then(derive_initial_agent_title),
    };
    json!({"explicitTitle": explicit, "provisionalTitle": provisional})
}

/// `resolveFirstAgentPromptTitle(firstAgentContext?)` — takes the prompt
/// directly (None when the context is absent).
pub fn resolve_first_agent_prompt_title(prompt: Option<&str>) -> Option<String> {
    resolve_create_agent_titles(None, prompt)["provisionalTitle"]
        .as_str()
        .map(str::to_string)
}
