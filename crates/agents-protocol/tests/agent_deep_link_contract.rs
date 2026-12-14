//! Native contract tests for `agent_deep_link`, mirroring
//! `packages/protocol/src/agent-deep-link.test.ts` plus WHATWG URL edges
//! probed against Node's URL parser.

use agents_protocol::agent_deep_link::{
    build_agent_deep_link, build_agent_deep_link_route, parse_agent_deep_link,
};

#[test]
fn round_trips_existing_target() {
    let link = build_agent_deep_link("server/main", "agent 123").unwrap();
    assert_eq!(link, "agents-core://h/server%2Fmain/agent/agent%20123");
    assert_eq!(
        build_agent_deep_link_route("server/main", "agent 123").unwrap(),
        "/h/server%2Fmain/agent/agent%20123"
    );
    let parsed = parse_agent_deep_link(&link).unwrap();
    assert_eq!(parsed.server_id, "server/main");
    assert_eq!(parsed.agent_id, "agent 123");
}

#[test]
fn build_trims_and_rejects_blank_segments() {
    assert_eq!(
        build_agent_deep_link_route("  srv  ", "\tagent\n").unwrap(),
        "/h/srv/agent/agent"
    );
    let err = build_agent_deep_link(" ", "agent").unwrap_err();
    assert_eq!(err, "Agent deep links require a server ID and agent ID.");
    assert!(build_agent_deep_link("srv", "").is_err());
}

#[test]
fn build_uses_encode_uri_component_set() {
    // Unescaped: A-Za-z0-9 and - _ . ! ~ * ' ( )
    assert_eq!(
        build_agent_deep_link_route("a!~*'()z", "b").unwrap(),
        "/h/a!~*'()z/agent/b"
    );
    assert_eq!(
        build_agent_deep_link_route("a/b?c#d", "e f").unwrap(),
        "/h/a%2Fb%3Fc%23d/agent/e%20f"
    );
}

#[test]
fn parse_rejects_non_exact_routes() {
    for input in [
        "https://h/server/agent/agent-1",
        "agents-core://app/h/server/agent/agent-1",
        "agents-core://h/server/agent/agent-1?message=hello",
        "agents-core://h/server/agent/agent-1/extra",
        "agents-core://h/server/agent/agent-1#frag",
        "agents-core://h:443/server/agent/agent-1",
        "agents-core://user@h/server/agent/agent-1",
        "agents-core://user:pw@h/server/agent/agent-1",
        "paseo:/h/server/agent/agent-1",
        "agents-core://H/server/agent/agent-1",
        "agents-core://h/server/other/agent-1",
        "agents-core://h/server/agent/",
        "agents-core://h//agent/agent-1",
        "agents-core://h/%20/agent/agent-1",
        "not a url",
        "",
    ] {
        assert_eq!(parse_agent_deep_link(input), None, "input: {input}");
    }
}

#[test]
fn parse_accepts_url_parser_quirks_ts_sees() {
    // Bare trailing ?/# produce empty search/hash, which TS accepts.
    let bare_select = parse_agent_deep_link("agents-core://h/server/agent/agent-1?");
    assert!(bare_select.is_some());
    let bare_fragment = parse_agent_deep_link("agents-core://h/server/agent/agent-1#");
    assert!(bare_fragment.is_some());
    // Case-folded scheme; host stays case-sensitive (opaque host).
    assert!(parse_agent_deep_link("PASEO://h/server/agent/agent-1").is_some());
    // Leading/trailing C0+space and embedded tab/newline preprocessing.
    assert!(parse_agent_deep_link(" agents-core://h/server/agent/agent-1 ").is_some());
    assert!(parse_agent_deep_link("agents-core://h/ser\tver/agent/agent-1").is_some());
    // Empty port is dropped by the parser; non-numeric port throws in TS.
    assert!(parse_agent_deep_link("agents-core://h:/server/agent/agent-1").is_some());
    assert_eq!(
        parse_agent_deep_link("agents-core://h:abc/server/agent/agent-1"),
        None
    );
}

#[test]
fn parse_decodes_segments_and_rejects_bad_escapes() {
    let parsed = parse_agent_deep_link("agents-core://h/s%20x/agent/a%20b").unwrap();
    assert_eq!(parsed.server_id, "s x");
    assert_eq!(parsed.agent_id, "a b");

    // %2f decodes to a slash inside the segment value.
    let parsed = parse_agent_deep_link("agents-core://h/s/agent/%2f").unwrap();
    assert_eq!(parsed.agent_id, "/");

    // Invalid escape makes decodeURIComponent throw -> null.
    assert_eq!(parse_agent_deep_link("agents-core://h/s/agent/%zz"), None);
    // Raw space is percent-encoded by the URL parser before decoding.
    let parsed = parse_agent_deep_link("agents-core://h/s/agent/a b").unwrap();
    assert_eq!(parsed.agent_id, "a b");
    // `+` is literal in path segments, not a space.
    let parsed = parse_agent_deep_link("agents-core://h/s/agent/a+b").unwrap();
    assert_eq!(parsed.agent_id, "a+b");
}
