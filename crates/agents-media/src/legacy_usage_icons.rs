//! Port of `packages/client/src/legacy-usage-icons.ts`.

/// `legacyUsageIcon(sourceId)`: returns the bundled SVG for known ids.
pub fn legacy_usage_icon(source_id: &str) -> Option<&'static str> {
    match source_id {
        "claude" => Some(include_str!("legacy_usage_icons/claude.svg")),
        "codex" => Some(include_str!("legacy_usage_icons/codex.svg")),
        "copilot" => Some(include_str!("legacy_usage_icons/copilot.svg")),
        "cursor" => Some(include_str!("legacy_usage_icons/cursor.svg")),
        "zai" => Some(include_str!("legacy_usage_icons/zai.svg")),
        "grok" => Some(include_str!("legacy_usage_icons/grok.svg")),
        "kimi" => Some(include_str!("legacy_usage_icons/kimi.svg")),
        "minimax" => Some(include_str!("legacy_usage_icons/minimax.svg")),
        _ => None,
    }
}
