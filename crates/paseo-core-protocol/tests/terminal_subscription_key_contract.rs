//! Native contract tests for `terminal_subscription_key` (no TS test file
//! exists for `packages/protocol/src/terminal-subscription-key.ts`).

use paseo_core_protocol::terminal_subscription_key::terminal_subscription_key;

#[test]
fn key_matrix_matches_ts() {
    assert_eq!(terminal_subscription_key(None, None), "terminal-host");
    assert_eq!(
        terminal_subscription_key(None, Some("wks_abc")),
        "wks_abc::terminal-host"
    );
    assert_eq!(terminal_subscription_key(Some("/repo"), None), "/repo");
    assert_eq!(
        terminal_subscription_key(Some("/repo"), Some("wks_abc")),
        "wks_abc::/repo"
    );
}

#[test]
fn empty_string_is_present_not_absent() {
    assert_eq!(terminal_subscription_key(Some(""), None), "");
    assert_eq!(terminal_subscription_key(Some(""), Some("w")), "w::");
    assert_eq!(terminal_subscription_key(None, Some("")), "::terminal-host");
}
