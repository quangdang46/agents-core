//! Port of `packages/server/src/server/agent/system-prompt.ts`.

use agents_kernel_js::js_text::js_trim;

/// `composeSystemPromptParts`: trim each part, drop null/undefined/empty,
/// join with a blank line; `None` (`undefined` in TS) when nothing remains.
pub fn compose_system_prompt_parts(parts: &[Option<&str>]) -> Option<String> {
    let kept: Vec<&str> = parts
        .iter()
        .filter_map(|part| part.map(js_trim))
        .filter(|part| !part.is_empty())
        .collect();
    if kept.is_empty() {
        None
    } else {
        Some(kept.join("\n\n"))
    }
}

/// `composeAgentSystemPrompt` over the JSON config shape.
pub fn compose_agent_system_prompt(config: &serde_json::Value) -> Option<String> {
    let get = |key: &str| config.get(key).and_then(serde_json::Value::as_str);
    let mut parts: Vec<Option<&str>> = vec![get("systemPrompt"), get("daemonAppendSystemPrompt")];
    if let Some(plugins) = config
        .get("pluginAppendSystemPrompt")
        .and_then(serde_json::Value::as_array)
    {
        parts.extend(plugins.iter().map(|v| v.as_str()));
    }
    compose_system_prompt_parts(&parts)
}
