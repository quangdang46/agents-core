//! Native contract tests for `workspace_labels`, mirroring
//! `packages/protocol/src/messages.workspace-labels.test.ts` normalization.

use paseo_core_protocol::workspace_labels::{
    normalize_workspace_label_name, workspace_label_key, WORKSPACE_LABEL_COLORS,
};

#[test]
fn colors_match_ts_order() {
    assert_eq!(
        WORKSPACE_LABEL_COLORS,
        ["violet", "sky", "emerald", "orange", "pink", "indigo", "teal", "red", "amber", "blue"]
    );
}

#[test]
fn normalize_collapses_whitespace_and_trims() {
    assert_eq!(normalize_workspace_label_name("  My   Label  "), "My Label");
    assert_eq!(normalize_workspace_label_name("a\t\n b"), "a b");
    assert_eq!(normalize_workspace_label_name("single"), "single");
    assert_eq!(normalize_workspace_label_name("   "), "");
    assert_eq!(normalize_workspace_label_name(""), "");
    // U+FEFF is in the JS \s class.
    assert_eq!(
        normalize_workspace_label_name("\u{FEFF}Label\u{FEFF}"),
        "Label"
    );
}

#[test]
fn key_is_normalized_and_lowercased() {
    assert_eq!(workspace_label_key("  My   LABEL "), "my label");
    assert_eq!(workspace_label_key(""), "");
}
