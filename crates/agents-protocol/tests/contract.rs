//! Contract vectors mirroring
//! `packages/server/src/server/agent/tool-name-normalization.test.ts` plus
//! edge cases covering every branch of the TS implementation. The vitest
//! contract test (`tool-name-normalization.rust-contract.test.ts`) runs the
//! same table against both implementations via the napi binding.

use agents_protocol::*;

const INPUTS: &[&str] = &[
    // Vectors from the existing TS test.
    "mcp__paseo__create_agent",
    "mcp__paseo__list_agents",
    "mcp__paseo_voice__create_agent",
    "paseo_voice.create_agent",
    "mcp__paseo_voice__speak",
    "mcp__paseo__speak",
    "paseo.speak",
    "paseo.create_agent",
    "Bash",
    "Read",
    "mcp__other_server__some_tool",
    "paseo.list_agents",
    // Casing / whitespace normalization.
    "  MCP__PASEO__Create_Agent  ",
    "PASEO.Create_Agent",
    "Speak",
    "MCP__PASEO_VOICE__Speak",
    "",
    "   ",
    // speak detection via leaf token.
    "speak",
    "foo.speak",
    "foo__bar__speak",
    "foo.speak.bar",
    // `__` namespace edge cases.
    "a__b__c",
    "a__b_c",
    "a__bc",
    "__",
    "___",
    "mcp__paseo__",
    "mcp__paseo",
    "mcp____paseo__x",
    "__paseo__x__y",
    "mcp__paseo_x__leaf",
    "mcp__paseo_x__a__b",
    "mcp__paseo__a__b__c",
    "mcp__paseo__.x",
    // dot namespace edge cases.
    "paseo.",
    "paseo..tool",
    ".paseo.tool",
    "paseo_x.y",
    "paseo_x__y__z",
    "other.paseo.tool",
    // other separators.
    "tool:name",
    "tool/name",
    "a.b:c/d",
    // plain names.
    "snake_case_tool",
    "WebFetch",
    "123tool",
    // non-ASCII: lowercase maps outside [a-z0-9] tokens.
    "PASEO.Créate",
    "Émile__Tool__X",
];

#[test]
fn all_inputs_exercise_every_function_without_panicking() {
    // The vitest contract test asserts output equality for this same table;
    // here we at least guarantee the Rust side handles every input.
    for &name in INPUTS {
        let _ = normalize_tool_name(name);
        let _ = tokenize_tool_name(name);
        let _ = get_tool_leaf_name(name);
        let _ = is_speak_tool_name(name);
        let _ = is_likely_namespaced_tool_name(name);
        let _ = is_agents_tool_name(name);
        let _ = get_agents_tool_leaf_name(name);
        let _ = is_likely_external_tool_name(name);
    }
}

#[test]
fn matches_ts_test_vectors() {
    // isPaseoToolName vectors from tool-name-normalization.test.ts.
    for name in [
        "mcp__paseo__create_agent",
        "mcp__paseo__list_agents",
        "mcp__paseo_voice__create_agent",
        "paseo_voice.create_agent",
        "paseo.create_agent",
    ] {
        assert!(is_agents_tool_name(name), "{name} should be an agents tool");
    }
    for name in [
        "mcp__paseo_voice__speak",
        "mcp__paseo__speak",
        "paseo.speak",
        "Bash",
        "Read",
        "mcp__other_server__some_tool",
    ] {
        assert!(
            !is_agents_tool_name(name),
            "{name} should not be an agents tool"
        );
    }

    // getPaseoToolLeafName vectors.
    assert_eq!(
        get_agents_tool_leaf_name("mcp__paseo__create_agent").as_deref(),
        Some("create_agent")
    );
    assert_eq!(
        get_agents_tool_leaf_name("paseo.create_agent").as_deref(),
        Some("create_agent")
    );
    assert_eq!(
        get_agents_tool_leaf_name("paseo.list_agents").as_deref(),
        Some("list_agents")
    );
    assert_eq!(get_agents_tool_leaf_name("Bash"), None);
}

#[test]
fn edge_cases_match_ts_semantics() {
    // Empty / whitespace-only input.
    assert_eq!(normalize_tool_name(""), "");
    assert!(tokenize_tool_name("").is_empty());
    assert_eq!(get_tool_leaf_name(""), None);
    assert!(!is_likely_external_tool_name(""));
    assert!(!is_likely_external_tool_name("   "));

    // "paseo." yields Some("") — TS returns "" from join("."), not null.
    assert_eq!(get_agents_tool_leaf_name("paseo."), Some(String::new()));
    assert!(is_agents_tool_name("paseo."));

    // Trailing separators in `__` form filter out empty segments.
    assert_eq!(get_agents_tool_leaf_name("mcp__paseo__"), None);
    assert!(!is_agents_tool_name("mcp__paseo__"));

    // Leaf join preserves inner `__` separators.
    assert_eq!(
        get_agents_tool_leaf_name("mcp__paseo__a__b__c").as_deref(),
        Some("a__b__c")
    );

    // Dot form leaf keeps remaining dots.
    assert_eq!(
        get_agents_tool_leaf_name("paseo.list.agents").as_deref(),
        Some("list.agents")
    );
    assert_eq!(
        get_agents_tool_leaf_name("paseo..tool").as_deref(),
        Some(".tool")
    );

    // `__` branch wins over `.` when both are present.
    assert_eq!(
        get_agents_tool_leaf_name("mcp__paseo__.x").as_deref(),
        Some(".x")
    );
    assert!(is_agents_tool_name("mcp__paseo__.x"));

    // Namespaced detection: any of . : / short-circuits.
    assert!(is_likely_namespaced_tool_name("tool:name"));
    assert!(is_likely_namespaced_tool_name("tool/name"));
    assert!(is_likely_namespaced_tool_name("a.b:c/d"));

    // `__` strictness: 2 segments need `_` in second; 3+ always qualify.
    assert!(is_likely_namespaced_tool_name("a__b__c"));
    assert!(is_likely_namespaced_tool_name("a__b_c"));
    assert!(!is_likely_namespaced_tool_name("a__bc"));
    assert!(!is_likely_namespaced_tool_name("__"));
    // "___".split("__") filters to ["_"] — a single segment, not namespaced.
    assert!(!is_likely_namespaced_tool_name("___"));

    // Consecutive separators collapse via the nonempty filter: this parses
    // as mcp / paseo / x in both implementations.
    assert!(is_agents_tool_name("mcp____paseo__x"));
    assert_eq!(
        get_agents_tool_leaf_name("mcp____paseo__x").as_deref(),
        Some("x")
    );
}

#[test]
fn tokenization_matches_ascii_regex() {
    assert_eq!(
        tokenize_tool_name("mcp__paseo__create_agent"),
        vec!["mcp", "paseo", "create", "agent"]
    );
    // Non-ASCII lowercase letters are not [a-z0-9] tokens.
    assert_eq!(
        tokenize_tool_name("PASEO.Créate"),
        vec!["paseo", "cr", "ate"]
    );
    assert_eq!(
        get_tool_leaf_name("foo__bar__speak").as_deref(),
        Some("speak")
    );
    assert!(is_speak_tool_name("foo.speak"));
    assert!(!is_speak_tool_name("foo.speak.bar"));
}
