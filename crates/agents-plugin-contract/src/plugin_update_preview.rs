//! Pure text formatting for plugin update preview (`plugin/update.ts` subset).

use serde_json::Value;

fn str_field(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(|x| x.as_str()).map(|s| s.to_string())
}

pub fn format_update_preview(items: &[Value]) -> String {
    items
        .iter()
        .map(|item| {
            let id = str_field(item, "id").unwrap_or_default();
            let current = item
                .get("current")
                .and_then(|c| c.get("currentRevision"))
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string();
            let target =
                item.get("target")
                    .and_then(|t| match t.get("kind").and_then(|k| k.as_str()) {
                        Some("git") => t
                            .get("commit")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string()),
                        Some(_) | None => t
                            .get("version")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string()),
                    });
            let outcome = str_field(item, "outcome").unwrap_or_default();
            let text = match outcome.as_str() {
                "update" => format!("{current} → {}", target.unwrap_or_default()),
                "current" => format!("up to date ({current})"),
                "installed-newer" => format!(
                    "installed {current} is newer than latest {}; keeping installed version",
                    target.unwrap_or_default()
                ),
                "local" => "local directory; use Reload after editing".to_string(),
                "error" => str_field(item, "error").unwrap_or_else(|| "Check failed".to_string()),
                _ => outcome.clone(),
            };
            let links = item
                .get("links")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str())
                        .map(|s| format!("Review: {s}\n"))
                        .collect::<String>()
                })
                .unwrap_or_default();
            format!("{id}: {text}\n{links}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}
