//! Native contract tests for `agent_labels`, mirroring
//! `packages/protocol/src/agent-labels.test.ts`, plus coverage for
//! `getParentAddressFromLabels` / `parentAddressLabels`, which the TS
//! suite does not exercise.

use agents_protocol::agent_labels::{
    get_open_agent_tab_label, get_parent_address_from_labels, get_parent_agent_id_from_labels,
    has_open_agent_tab, is_delegated_agent, is_open_agent_tab_label, parent_address_labels,
    AgentAddress, PARENT_AGENT_ID_LABEL, PARENT_SERVER_ID_LABEL,
};
use serde_json::json;

#[test]
fn label_constants_match_ts() {
    assert_eq!(PARENT_SERVER_ID_LABEL, "agents.parent-server-id");
    assert_eq!(PARENT_AGENT_ID_LABEL, "agents.parent-agent-id");
}

#[test]
fn open_agent_tab_label_round_trips() {
    assert_eq!(
        get_open_agent_tab_label("client-a"),
        "agents.open-agent-tab.client-a"
    );
    assert_eq!(get_open_agent_tab_label(""), "agents.open-agent-tab.");
    assert!(is_open_agent_tab_label(&get_open_agent_tab_label(
        "client-a"
    )));
    // Empty client id still carries the prefix, like TS `startsWith`.
    assert!(is_open_agent_tab_label(&get_open_agent_tab_label("")));
    assert!(is_open_agent_tab_label(
        "agents.open-agent-tab.client-a.extra"
    ));
    // Bare prefix without the trailing dot separator, and wrong prefixes.
    assert!(!is_open_agent_tab_label("paseo.open-agent-tab"));
    assert!(!is_open_agent_tab_label("custom.open-agent-tab.client-a"));
    assert!(!is_open_agent_tab_label(""));
}

#[test]
fn non_empty_parent_label_is_delegation() {
    let labels = json!({ PARENT_AGENT_ID_LABEL: " parent-agent \n" });

    assert_eq!(
        get_parent_agent_id_from_labels(Some(&labels)).as_deref(),
        Some("parent-agent")
    );
    assert!(is_delegated_agent(&json!({"labels": labels})));
}

#[test]
fn missing_empty_and_non_string_parent_labels_are_ignored() {
    assert_eq!(get_parent_agent_id_from_labels(None), None);
    assert_eq!(get_parent_agent_id_from_labels(Some(&json!(null))), None);
    assert_eq!(get_parent_agent_id_from_labels(Some(&json!({}))), None);
    assert_eq!(
        get_parent_agent_id_from_labels(Some(&json!({ PARENT_AGENT_ID_LABEL: "   " }))),
        None
    );
    assert_eq!(
        get_parent_agent_id_from_labels(Some(&json!({ PARENT_AGENT_ID_LABEL: 42 }))),
        None
    );
    assert_eq!(
        get_parent_agent_id_from_labels(Some(&json!({ PARENT_AGENT_ID_LABEL: true }))),
        None
    );
    assert_eq!(
        get_parent_agent_id_from_labels(Some(&json!({ PARENT_AGENT_ID_LABEL: null }))),
        None
    );
    assert_eq!(
        get_parent_agent_id_from_labels(Some(&json!({ PARENT_AGENT_ID_LABEL: ["parent-agent"] }))),
        None
    );

    assert!(!is_delegated_agent(&json!({"labels": {}})));
    assert!(!is_delegated_agent(
        &json!({"labels": { PARENT_AGENT_ID_LABEL: "   " }})
    ));
    assert!(!is_delegated_agent(
        &json!({"labels": { PARENT_AGENT_ID_LABEL: 42 }})
    ));
    assert!(!is_delegated_agent(&json!({"labels": null})));
    assert!(!is_delegated_agent(&json!({})));
}

#[test]
fn parent_id_trim_mirrors_js_trim() {
    // JS trim removes U+FEFF; Rust `char::is_whitespace` does not.
    let labels = json!({ PARENT_AGENT_ID_LABEL: "\u{FEFF}parent-agent\u{FEFF}" });
    assert_eq!(
        get_parent_agent_id_from_labels(Some(&labels)).as_deref(),
        Some("parent-agent")
    );
    let blank = json!({ PARENT_AGENT_ID_LABEL: "\u{FEFF} \t" });
    assert_eq!(get_parent_agent_id_from_labels(Some(&blank)), None);
}

#[test]
fn any_true_open_tab_label_is_open() {
    let desktop = get_open_agent_tab_label("desktop-client");
    let mobile = get_open_agent_tab_label("mobile-client");

    assert!(has_open_agent_tab(Some(
        &json!({ desktop.as_str(): "false", mobile.as_str(): "true" })
    )));
    assert!(!has_open_agent_tab(Some(
        &json!({ desktop.as_str(): "false", mobile.as_str(): "false" })
    )));
    assert!(!has_open_agent_tab(Some(&json!({}))));
    assert!(!has_open_agent_tab(None));
    assert!(!has_open_agent_tab(Some(&json!(null))));
    // Only the exact string "true" counts; wrong scope or type does not.
    assert!(!has_open_agent_tab(Some(
        &json!({ "custom.open-agent-tab.client-a": "true" })
    )));
    assert!(!has_open_agent_tab(Some(
        &json!({ desktop.as_str(): true })
    )));
    assert!(!has_open_agent_tab(Some(
        &json!({ desktop.as_str(): "TRUE" })
    )));
}

#[test]
fn parent_address_falls_back_to_same_host() {
    let remote = json!({
        PARENT_AGENT_ID_LABEL: "parent-agent",
        PARENT_SERVER_ID_LABEL: "parent-host",
    });
    assert_eq!(
        get_parent_address_from_labels(Some(&remote), "same-host"),
        Some(AgentAddress {
            server_id: "parent-host".to_string(),
            agent_id: "parent-agent".to_string(),
        })
    );

    // Absent, blank, and non-string server labels all mean the same host.
    for labels in [
        json!({ PARENT_AGENT_ID_LABEL: "parent-agent" }),
        json!({ PARENT_AGENT_ID_LABEL: "parent-agent", PARENT_SERVER_ID_LABEL: "  " }),
        json!({ PARENT_AGENT_ID_LABEL: "parent-agent", PARENT_SERVER_ID_LABEL: 42 }),
        json!({ PARENT_AGENT_ID_LABEL: " parent-agent ", PARENT_SERVER_ID_LABEL: " other-host " }),
    ] {
        let address = get_parent_address_from_labels(Some(&labels), "same-host").unwrap();
        assert_eq!(address.agent_id, "parent-agent");
        assert_eq!(
            address.server_id,
            if labels.get(PARENT_SERVER_ID_LABEL).and_then(|v| v.as_str()) == Some(" other-host ") {
                "other-host"
            } else {
                "same-host"
            }
        );
    }

    assert_eq!(get_parent_address_from_labels(None, "same-host"), None);
    assert_eq!(
        get_parent_address_from_labels(Some(&json!({ PARENT_AGENT_ID_LABEL: " " })), "same-host"),
        None
    );
    assert_eq!(
        get_parent_address_from_labels(
            Some(&json!({ PARENT_SERVER_ID_LABEL: "parent-host" })),
            "same-host"
        ),
        None
    );
}

#[test]
fn parent_address_labels_round_trip() {
    let parent = AgentAddress {
        server_id: "srv".to_string(),
        agent_id: "agt".to_string(),
    };
    let labels = parent_address_labels(&parent);
    assert_eq!(
        labels,
        json!({ PARENT_AGENT_ID_LABEL: "agt", "paseo.parent-agent-id": "agt", PARENT_SERVER_ID_LABEL: "srv", "paseo.parent-server-id": "srv" })
    );
    // Parent-agent-id inserted first, like the TS object literal.
    let keys: Vec<&str> = labels
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        [
            PARENT_AGENT_ID_LABEL,
            "paseo.parent-agent-id",
            PARENT_SERVER_ID_LABEL,
            "paseo.parent-server-id"
        ]
    );

    assert_eq!(
        get_parent_address_from_labels(Some(&labels), "same-host"),
        Some(parent)
    );
}
