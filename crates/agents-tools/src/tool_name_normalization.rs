//! Port of `packages/protocol/src/tool-name-normalization.ts`.
//!
//! Semantics mirror the TypeScript implementation exactly; the contract test
//! (`tests/contract.rs` and the vitest contract test) diffs both sides.
//!
//! Notable parity details:
//! - `normalize_tool_name` uses Unicode-aware trim/lowercase like JS
//!   `trim().toLowerCase()`.
//! - Tokenization only accepts ASCII `[a-z0-9]`, matching the JS regex —
//!   non-ASCII lowercase letters produced by `to_lowercase` are not tokens.
//! - `get_agents_tool_leaf_name` can return `Some("")` (e.g. `"paseo."`),
//!   matching the TS `join(".")` result rather than `null`.

/// JS `name.trim().toLowerCase()`.
pub fn normalize_tool_name(name: &str) -> String {
    name.trim().to_lowercase()
}

fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

/// JS `normalized.match(/[a-z0-9]+/g) ?? []`.
pub fn tokenize_tool_name(name: &str) -> Vec<String> {
    let normalized = normalize_tool_name(name);
    let bytes = normalized.as_bytes();
    let mut tokens = Vec::new();
    let mut start: Option<usize> = None;
    for (i, &b) in bytes.iter().enumerate() {
        if is_token_byte(b) {
            if start.is_none() {
                start = Some(i);
            }
        } else if let Some(s) = start.take() {
            tokens.push(normalized[s..i].to_string());
        }
    }
    if let Some(s) = start {
        tokens.push(normalized[s..].to_string());
    }
    tokens
}

/// JS `getToolLeafName`: last token, or `None` when there are no tokens.
pub fn get_tool_leaf_name(name: &str) -> Option<String> {
    tokenize_tool_name(name).last().cloned()
}

/// JS `isSpeakToolName`.
pub fn is_speak_tool_name(name: &str) -> bool {
    get_tool_leaf_name(name).as_deref() == Some("speak")
}

fn split_double_underscore_nonempty(normalized: &str) -> Vec<&str> {
    normalized
        .split("__")
        .filter(|segment| !segment.is_empty())
        .collect()
}

fn is_agents_namespace_segment(segment: &str) -> bool {
    segment == "paseo" || segment.starts_with("paseo_")
}

/// JS `isLikelyNamespacedToolName`.
pub fn is_likely_namespaced_tool_name(name: &str) -> bool {
    let normalized = normalize_tool_name(name);
    if normalized.chars().any(|c| c == '.' || c == ':' || c == '/') {
        return true;
    }
    if !normalized.contains("__") {
        return false;
    }

    // Keep `__` handling strict to avoid false positives on arbitrary custom names.
    let segments = split_double_underscore_nonempty(&normalized);
    if segments.len() >= 3 {
        return true;
    }
    if segments.len() == 2 && segments[1].contains('_') {
        return true;
    }
    false
}

/// JS `isPaseoToolName`.
pub fn is_agents_tool_name(name: &str) -> bool {
    let normalized = normalize_tool_name(name);
    if is_speak_tool_name(&normalized) {
        return false;
    }
    if normalized.contains("__") {
        let segments = split_double_underscore_nonempty(&normalized);
        return segments.len() >= 3
            && segments[0] == "mcp"
            && is_agents_namespace_segment(segments[1]);
    }
    if normalized.contains('.') {
        let first_segment = normalized.split('.').next().unwrap_or("");
        return is_agents_namespace_segment(first_segment);
    }
    false
}

/// JS `getPaseoToolLeafName`.
///
/// Returns `Some("")` for inputs like `"paseo."` — the TS implementation
/// returns `""` from `join(".")`, not `null`.
pub fn get_agents_tool_leaf_name(name: &str) -> Option<String> {
    let normalized = normalize_tool_name(name);
    if normalized.contains("__") {
        let segments = split_double_underscore_nonempty(&normalized);
        if segments.len() >= 3 && segments[0] == "mcp" && is_agents_namespace_segment(segments[1]) {
            return Some(segments[2..].join("__"));
        }
        return None;
    }
    if normalized.contains('.') {
        let first_segment = normalized.split('.').next().unwrap_or("");
        if is_agents_namespace_segment(first_segment) {
            return Some(
                normalized
                    .split('.')
                    .skip(1)
                    .collect::<Vec<&str>>()
                    .join("."),
            );
        }
        return None;
    }
    None
}

/// JS `isLikelyExternalToolName`.
pub fn is_likely_external_tool_name(name: &str) -> bool {
    let normalized = normalize_tool_name(name);
    if normalized.is_empty() {
        return false;
    }
    if is_speak_tool_name(&normalized) {
        return true;
    }
    is_likely_namespaced_tool_name(&normalized)
}
