//! Port of `packages/protocol/src/terminal-profiles.ts`.
//!
//! ponytail seams/approximations:
//! - `TerminalProfile` crosses as `serde_json::Value` (id/name/command/args?/icon?,
//!   passthrough fields preserved by cloning the input object).
//! - `KNOWN_PROVIDER_ICON_NAMES` is copied verbatim from
//!   `provider-icon-names.ts` (same-package static data, no IO).
//! - `PROMPT_ARGS_BY_COMMAND` is derived from `DEFAULT_TERMINAL_PROFILES` at
//!   runtime like the TS module init, so the opencode `--prompt=` form stays
//!   correct without a second hand-written table.
//! - `get_command_base_name` lowercases via Unicode `.to_lowercase()` to mirror
//!   JS `toLowerCase()` (inputs are ASCII command names in practice).
//! - JS string indexing is UTF-16 code units; sentinel/flag scanning here is
//!   byte/char based and agrees for the ASCII grammars under test.

use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

pub const PROMPT_SENTINEL: &str = "{{{prompt}}}";

const KNOWN_PROVIDER_ICON_NAMES: &[&str] = &[
    "antigravity",
    "claude",
    "codex",
    "copilot",
    "kiro",
    "minimax",
    "omp",
    "opencode",
    "pi",
    "agoragentic-acp",
    "amp-acp",
    "auggie",
    "autohand",
    "cline",
    "codebuddy-code",
    "codewhale",
    "cortex-code",
    "corust-agent",
    "crow-cli",
    "cursor",
    "deepagents",
    "devin",
    "dimcode",
    "dirac",
    "factory-droid",
    "fast-agent",
    "fx",
    "gemini",
    "gjc",
    "glm-acp-agent",
    "goose",
    "grok",
    "hermes",
    "hoplite",
    "junie",
    "kilo",
    "kimi",
    "minimax-code",
    "minion-code",
    "mistral-vibe",
    "nova",
    "poolside",
    "qoder",
    "qwen-code",
    "sigit",
    "stakpak",
    "traecli",
    "vtcode",
    "agy",
];

const COMMAND_ICON_ALIASES: &[(&str, &str)] = &[("cursor-agent", "cursor")];

fn well_known_command_icons() -> &'static HashMap<String, String> {
    static MAP: OnceLock<HashMap<String, String>> = OnceLock::new();
    MAP.get_or_init(|| {
        let mut m = HashMap::new();
        for name in KNOWN_PROVIDER_ICON_NAMES {
            m.insert((*name).to_string(), (*name).to_string());
        }
        for (alias, icon) in COMMAND_ICON_ALIASES {
            m.insert((*alias).to_string(), (*icon).to_string());
        }
        m
    })
}

fn get_command_base_name(command: &str) -> String {
    let last_slash = command.rfind('/');
    let last_backslash = command.rfind('\\');
    let start = match (last_slash, last_backslash) {
        (Some(a), Some(b)) => a.max(b) + 1,
        (Some(a), None) => a + 1,
        (None, Some(b)) => b + 1,
        (None, None) => 0,
    };
    let base = command[start..].to_lowercase();
    match base.find('.') {
        Some(dot_index) if dot_index > 0 => base[..dot_index].to_string(),
        _ => base,
    }
}

fn contains_sentinel(value: &str) -> bool {
    value.contains(PROMPT_SENTINEL)
}

fn replace_sentinel(value: &str, prompt: &str) -> String {
    value.replace(PROMPT_SENTINEL, prompt)
}

fn is_prompt_only_arg(arg: &str) -> bool {
    if arg == PROMPT_SENTINEL {
        return true;
    }
    match arg.find('=') {
        Some(separator) if separator > 0 => &arg[separator + 1..] == PROMPT_SENTINEL,
        _ => false,
    }
}

fn profile_command(profile: &Value) -> &str {
    profile.get("command").and_then(Value::as_str).unwrap_or("")
}

fn profile_args(profile: &Value) -> Vec<String> {
    match profile.get("args") {
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect(),
        _ => Vec::new(),
    }
}

pub fn profile_takes_prompt(profile: &Value) -> bool {
    if contains_sentinel(profile_command(profile)) {
        return true;
    }
    profile_args(profile).iter().any(|a| contains_sentinel(a))
}

pub fn substitute_prompt(profile: &Value, prompt: &str) -> Value {
    let command = replace_sentinel(profile_command(profile), prompt);
    let mut args: Vec<Value> = Vec::new();
    for arg in profile_args(profile) {
        if prompt.is_empty() && is_prompt_only_arg(&arg) {
            continue;
        }
        args.push(Value::String(replace_sentinel(&arg, prompt)));
    }
    json!({ "command": command, "args": args })
}

pub fn format_resolved_command(resolved: &Value) -> String {
    let command = resolved
        .get("command")
        .and_then(Value::as_str)
        .unwrap_or("");
    let mut parts: Vec<String> = vec![command.to_string()];
    if let Some(Value::Array(args)) = resolved.get("args") {
        for a in args {
            if let Some(s) = a.as_str() {
                parts.push(s.to_string());
            }
        }
    }
    parts.join(" ")
}

pub fn resolve_terminal_profile_launch(profile: &Value, prompt: &str) -> Value {
    let resolved = substitute_prompt(profile, prompt);
    let name = profile.get("name").and_then(Value::as_str).unwrap_or("");
    let command = resolved
        .get("command")
        .and_then(Value::as_str)
        .unwrap_or("");
    let args = resolved.get("args").cloned().unwrap_or_else(|| json!([]));
    json!({
        "name": name,
        "command": command,
        "args": args,
    })
}

pub fn guess_terminal_profile_icon(command: &str) -> Option<String> {
    well_known_command_icons()
        .get(&get_command_base_name(command))
        .cloned()
}

pub fn get_terminal_profile_icon(profile: &Value) -> Option<String> {
    if let Some(icon) = profile.get("icon").and_then(Value::as_str) {
        return Some(icon.to_string());
    }
    guess_terminal_profile_icon(profile_command(profile))
}

fn default_terminal_profiles() -> &'static Vec<Value> {
    static PROFILES: OnceLock<Vec<Value>> = OnceLock::new();
    PROFILES.get_or_init(|| {
        vec![
            json!({
                "id": "claude",
                "name": "Claude Code",
                "command": "claude",
                "args": [PROMPT_SENTINEL],
                "icon": "claude",
            }),
            json!({
                "id": "codex",
                "name": "Codex",
                "command": "codex",
                "args": [PROMPT_SENTINEL],
                "icon": "codex",
            }),
            json!({
                "id": "opencode",
                "name": "OpenCode",
                "command": "opencode",
                "args": [format!("--prompt={PROMPT_SENTINEL}")],
                "icon": "opencode",
            }),
            json!({
                "id": "pi",
                "name": "Pi",
                "command": "pi",
                "args": [PROMPT_SENTINEL],
                "icon": "pi",
            }),
        ]
    })
}

pub fn terminal_default_profiles() -> Value {
    Value::Array(default_terminal_profiles().clone())
}

fn prompt_args_by_command() -> &'static HashMap<String, Vec<String>> {
    static MAP: OnceLock<HashMap<String, Vec<String>>> = OnceLock::new();
    MAP.get_or_init(|| {
        let mut m = HashMap::new();
        for profile in default_terminal_profiles() {
            let command = get_command_base_name(profile_command(profile));
            let args: Vec<String> = profile_args(profile)
                .into_iter()
                .filter(|a| contains_sentinel(a))
                .collect();
            m.insert(command, args);
        }
        m
    })
}
fn global_options_with_values_by_command() -> &'static HashMap<&'static str, HashSet<&'static str>>
{
    static MAP: OnceLock<HashMap<&'static str, HashSet<&'static str>>> = OnceLock::new();
    MAP.get_or_init(|| {
        let mut m: HashMap<&'static str, HashSet<&'static str>> = HashMap::new();
        m.insert(
            "claude",
            HashSet::from([
                "--add-dir",
                "--agent",
                "--agents",
                "--allowed-tools",
                "--allowedTools",
                "--append-system-prompt",
                "--betas",
                "--debug-file",
                "--disallowed-tools",
                "--disallowedTools",
                "--effort",
                "--fallback-model",
                "--file",
                "--input-format",
                "--json-schema",
                "--max-budget-usd",
                "--mcp-config",
                "--model",
                "--name",
                "--output-format",
                "--permission-mode",
                "--plugin-dir",
                "--plugin-url",
                "--remote-control-session-name-prefix",
                "--settings",
                "--system-prompt",
                "--system-prompt-file",
                "--tools",
                "-n",
            ]),
        );
        m.insert(
            "codex",
            HashSet::from([
                "--add-dir",
                "--ask-for-approval",
                "--cd",
                "--config",
                "--disable",
                "--enable",
                "--image",
                "--local-provider",
                "--model",
                "--profile",
                "--remote",
                "--remote-auth-token-env",
                "--sandbox",
                "-C",
                "-a",
                "-c",
                "-i",
                "-m",
                "-p",
                "-s",
            ]),
        );
        m.insert(
            "opencode",
            HashSet::from([
                "--agent",
                "--cors",
                "--hostname",
                "--log-level",
                "--mdns-domain",
                "--model",
                "--port",
                "--prompt",
                "--replay-limit",
                "--session",
                "-m",
                "-s",
            ]),
        );
        m.insert(
            "pi",
            HashSet::from([
                "--api-key",
                "--append-system-prompt",
                "--exclude-tools",
                "--export",
                "--extension",
                "--fork",
                "--mode",
                "--model",
                "--models",
                "--name",
                "--prompt-template",
                "--provider",
                "--session",
                "--session-dir",
                "--session-id",
                "--skill",
                "--system-prompt",
                "--theme",
                "--thinking",
                "--tools",
                "-e",
                "-n",
                "-t",
                "-xt",
            ]),
        );
        m
    })
}

fn has_positional_arg(command: &str, args: &[String]) -> bool {
    let empty: HashSet<&'static str> = HashSet::new();
    let options_with_values = global_options_with_values_by_command()
        .get(command)
        .unwrap_or(&empty);
    let mut expects_option_value = false;

    for arg in args {
        if expects_option_value {
            expects_option_value = false;
            continue;
        }
        if arg == "--" {
            return true;
        }
        if !arg.starts_with('-') {
            return true;
        }

        let separator = arg.find('=');
        let option = match separator {
            Some(i) => &arg[..i],
            None => arg.as_str(),
        };
        expects_option_value = separator.is_none() && options_with_values.contains(option);
    }

    false
}

fn adopt_prompt_sentinel(profile: &Value) -> Value {
    let command = get_command_base_name(profile_command(profile));
    let prompt_args = match prompt_args_by_command().get(&command) {
        Some(args) if !args.is_empty() => args,
        _ => return profile.clone(),
    };
    let args = profile_args(profile);
    if profile_takes_prompt(profile) || has_positional_arg(&command, &args) {
        return profile.clone();
    }
    let mut next_args: Vec<Value> = args.into_iter().map(Value::String).collect();
    for a in prompt_args {
        next_args.push(Value::String(a.clone()));
    }
    match profile.as_object() {
        Some(obj) => {
            let mut out: Map<String, Value> = obj.clone();
            out.insert("args".to_string(), Value::Array(next_args));
            Value::Object(out)
        }
        None => profile.clone(),
    }
}

pub fn resolve_terminal_profiles(terminal_profiles: Option<&Value>) -> Value {
    match terminal_profiles {
        None | Some(Value::Null) => terminal_default_profiles(),
        Some(Value::Array(arr)) => Value::Array(arr.iter().map(adopt_prompt_sentinel).collect()),
        // Defensive: non-array behaves like unknown -> return as-is? TS would throw,
        // but callers pass undefined | TerminalProfile[]. Keep conservative.
        Some(other) => other.clone(),
    }
}
