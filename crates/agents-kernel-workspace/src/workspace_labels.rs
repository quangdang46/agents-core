//! Port of `packages/protocol/src/workspace-labels.ts`.
//!
//! The `\s` in the TS regex is the JS whitespace class (White_Space +
//! U+FEFF), and `.trim()` is the same set — Rust `char::is_whitespace`
//! covers White_Space, so U+FEFF joins it explicitly. Lowercasing is full
//! Unicode folding, matching JS `toLowerCase()` over the BMP the vectors
//! exercise.

/// `WORKSPACE_LABEL_COLORS` in declaration order.
pub const WORKSPACE_LABEL_COLORS: [&str; 10] = [
    "violet", "sky", "emerald", "orange", "pink", "indigo", "teal", "red", "amber", "blue",
];

/// `WorkspaceLabelDefinition`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkspaceLabelDefinition {
    pub name: String,
    pub color: String,
}

fn is_js_whitespace(c: char) -> bool {
    c.is_whitespace() || c == '\u{FEFF}'
}

/// `normalizeWorkspaceLabelName`: collapse every whitespace run to one space,
/// then trim both ends (the `/\s+/g` replace plus `trim()`).
pub fn normalize_workspace_label_name(name: &str) -> String {
    let mut out = String::new();
    let mut at_run_start = true;
    for c in name.chars() {
        if is_js_whitespace(c) {
            if at_run_start {
                out.push(' ');
                at_run_start = false;
            }
        } else {
            out.push(c);
            at_run_start = true;
        }
    }
    out.trim_matches(|c: char| is_js_whitespace(c) || c == ' ')
        .to_string()
}

/// `workspaceLabelKey`.
pub fn workspace_label_key(name: &str) -> String {
    normalize_workspace_label_name(name).to_lowercase()
}
