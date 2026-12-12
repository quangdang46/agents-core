use paseo_core_protocol::assistant_message::{
    continues_assistant_message, last_assistant_message_text, MessageRowInput,
};

fn row(
    item_type: &str,
    turn_id: Option<&str>,
    message_id: Option<&str>,
    text: Option<&str>,
) -> MessageRowInput {
    MessageRowInput {
        item_type: item_type.to_string(),
        turn_id: turn_id.map(str::to_string),
        message_id: message_id.map(str::to_string),
        text: text.map(str::to_string),
    }
}

#[test]
fn continues_only_for_same_turn_assistant_chain() {
    let a = row("assistant_message", Some("t1"), Some("m1"), Some("hello"));
    let b = row("assistant_message", Some("t1"), None, Some(" world"));
    let c = row("assistant_message", Some("t2"), None, Some("x"));
    let d = row("assistant_message", Some("t1"), Some("m2"), Some("y"));
    let n = row("notification", Some("t1"), None, None);

    assert!(continues_assistant_message(&a, &b));
    assert!(!continues_assistant_message(&a, &c));
    assert!(!continues_assistant_message(&a, &d));
    assert!(!continues_assistant_message(&n, &a));
}

#[test]
fn joins_chunks_in_same_reply() {
    let rows = vec![
        row("assistant_message", Some("t1"), Some("m1"), Some("hello")),
        row("assistant_message", Some("t1"), None, Some(" world")),
    ];
    assert_eq!(
        last_assistant_message_text(&rows).as_deref(),
        Some("hello world")
    );
}

#[test]
fn notification_interrupts_unidentified_chunk_but_can_be_skipped_when_message_id_matches() {
    // newer chunk has no messageId -> notification breaks the chain (TS semantics)
    let rows = vec![
        row("assistant_message", Some("t1"), Some("m1"), Some("hello")),
        row("notification", Some("t1"), None, None),
        row("assistant_message", Some("t1"), None, Some(" world")),
    ];
    assert_eq!(
        last_assistant_message_text(&rows).as_deref(),
        Some(" world")
    );

    // newer chunk carries messageId -> notification can be skipped if same turn
    let rows2 = vec![
        row("assistant_message", Some("t1"), Some("m1"), Some("hello")),
        row("notification", Some("t1"), None, None),
        row("assistant_message", Some("t1"), Some("m1"), Some(" world")),
    ];
    assert_eq!(
        last_assistant_message_text(&rows2).as_deref(),
        Some("hello world")
    );
}

#[test]
fn stops_on_different_turn_or_message_id() {
    let rows = vec![
        row("assistant_message", Some("t1"), Some("m1"), Some("old")),
        row("assistant_message", Some("t2"), Some("m2"), Some("new")),
    ];
    assert_eq!(last_assistant_message_text(&rows).as_deref(), Some("new"));

    let rows2 = vec![
        row("assistant_message", Some("t1"), Some("m1"), Some("old")),
        row("assistant_message", Some("t1"), Some("m2"), Some("new")),
    ];
    assert_eq!(last_assistant_message_text(&rows2).as_deref(), Some("new"));
}
