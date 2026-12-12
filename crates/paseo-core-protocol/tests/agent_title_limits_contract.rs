use paseo_core_protocol::agent_title_limits::MAX_EXPLICIT_AGENT_TITLE_CHARS;

#[test]
fn matches_ts_constant_exactly() {
    // packages/protocol/src/agent-title-limits.ts: MAX_EXPLICIT_AGENT_TITLE_CHARS = 200
    assert_eq!(MAX_EXPLICIT_AGENT_TITLE_CHARS, 200);
}

#[test]
#[allow(clippy::assertions_on_constants)] // pins the TS boundary values
fn boundary_is_inclusive_at_the_ts_limit() {
    // packages/protocol/src/messages.ts uses .max(MAX_EXPLICIT_AGENT_TITLE_CHARS)
    // and messages.create-agent-client-message-id.test.ts accepts a title of
    // exactly the limit while rejecting limit + 1.
    assert!(200 <= MAX_EXPLICIT_AGENT_TITLE_CHARS);
    assert!(!(201 <= MAX_EXPLICIT_AGENT_TITLE_CHARS));
    assert!(1 <= MAX_EXPLICIT_AGENT_TITLE_CHARS);
}
