//! Port of `packages/cli/src/commands/agent/display-model.ts`.

use agents_kernel_js::js_text::js_trim;

/// `resolveDisplayModel`: a non-empty trimmed runtime model wins
/// unconditionally; otherwise the trimmed saved model unless it is empty
/// or case-insensitively `"default"`.
pub fn resolve_display_model(runtime_model: Option<&str>, model: Option<&str>) -> Option<String> {
    if let Some(runtime) = runtime_model {
        let runtime = js_trim(runtime);
        if !runtime.is_empty() {
            return Some(runtime.to_string());
        }
    }
    let saved = js_trim(model.unwrap_or(""));
    if !saved.is_empty() && saved.to_lowercase() != "default" {
        return Some(saved.to_string());
    }
    None
}
