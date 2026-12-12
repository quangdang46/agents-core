use paseo_core_protocol::tool_call_merge::merge_tool_call_items;
use serde_json::json;

#[test]
fn labeled_incoming_detail_replaces_unknown_existing_detail() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "unknown", "input": {"command": "ls"}},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls", "output": "file.txt"},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(merged["detail"]["type"], json!("shell"));
    assert_eq!(merged["detail"]["command"], json!("ls"));
    assert_eq!(merged["detail"]["output"], json!("file.txt"));
}

#[test]
fn unknown_incoming_detail_does_not_erase_labeled_existing_detail() {
    // The coalescer's motivating case: a later update carrying less detail
    // must not erase what was already buffered.
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Read",
        "status": "running", "error": null,
        "detail": {"type": "read", "filePath": "/a/b.ts", "content": "x"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Read",
        "status": "running", "error": null,
        "detail": {"type": "unknown", "input": {}},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(merged["detail"]["type"], json!("read"));
    assert_eq!(merged["detail"]["filePath"], json!("/a/b.ts"));
    assert_eq!(merged["detail"]["content"], json!("x"));
}

#[test]
fn both_unknown_details_keep_the_incoming_one() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "unknown", "input": {"a": 1}},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "unknown", "input": {"b": 2}},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(
        merged["detail"],
        json!({"type": "unknown", "input": {"b": 2}})
    );
}

#[test]
fn labeled_incoming_detail_replaces_labeled_existing_detail() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls", "output": "partial"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "completed", "error": null,
        "detail": {"type": "shell", "command": "ls", "output": "done", "exitCode": 0},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(merged["detail"]["output"], json!("done"));
    assert_eq!(merged["detail"]["exitCode"], json!(0));
    assert_eq!(merged["status"], json!("completed"));
}

#[test]
fn metadata_is_merged_key_wise_with_incoming_winning() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
        "metadata": {"keep": "existing", "override": "old"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
        "metadata": {"override": "new", "added": 42},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(
        merged["metadata"],
        json!({"keep": "existing", "override": "new", "added": 42})
    );
}

#[test]
fn metadata_survives_when_only_one_side_has_it() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
        "metadata": {"a": 1},
    });
    let incoming_no_meta = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
    });
    let merged = merge_tool_call_items(&existing, &incoming_no_meta);
    assert_eq!(merged["metadata"], json!({"a": 1}));

    let existing_no_meta = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
        "metadata": {"b": 2},
    });
    let merged = merge_tool_call_items(&existing_no_meta, &incoming);
    assert_eq!(merged["metadata"], json!({"b": 2}));
}

#[test]
fn metadata_absent_on_both_sides_stays_absent() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
    });
    let incoming = existing.clone();
    let merged = merge_tool_call_items(&existing, &incoming);
    assert!(merged.get("metadata").is_none());
}

#[test]
fn failed_status_takes_incoming_error() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "failed", "error": {"message": "exit 1"},
        "detail": {"type": "shell", "command": "ls", "exitCode": 1},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(merged["status"], json!("failed"));
    assert_eq!(merged["error"], json!({"message": "exit 1"}));
}

#[test]
fn failed_status_without_incoming_error_clears_error_to_absent() {
    // TS: merged.error = incoming.error (undefined) → key carries undefined.
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": "stale",
        "detail": {"type": "shell", "command": "ls"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "failed",
        "detail": {"type": "shell", "command": "ls"},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(merged["status"], json!("failed"));
    assert!(merged.get("error").is_none());
}

#[test]
fn completed_and_canceled_clear_error_to_null() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": "stale",
        "detail": {"type": "shell", "command": "ls"},
    });
    for status in ["completed", "canceled"] {
        let incoming = json!({
            "type": "tool_call", "callId": "c1", "name": "Bash",
            "status": status, "error": "ignored",
            "detail": {"type": "shell", "command": "ls"},
        });
        let merged = merge_tool_call_items(&existing, &incoming);
        assert_eq!(merged["status"], json!(status));
        assert_eq!(merged["error"], json!(null));
    }
}

#[test]
fn running_with_defined_error_takes_incoming_error() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": "boom",
        "detail": {"type": "shell", "command": "ls"},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(merged["error"], json!("boom"));
}

#[test]
fn running_without_error_key_keeps_existing_error() {
    // TS falls through: incoming.error is undefined, so the spread's
    // existing.error survives.
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": "previous",
        "detail": {"type": "shell", "command": "ls"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running",
        "detail": {"type": "shell", "command": "ls"},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(merged["error"], json!("previous"));
}

#[test]
fn incoming_fields_win_and_existing_only_fields_survive() {
    let existing = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "running", "error": null,
        "detail": {"type": "shell", "command": "ls"},
        "agentMessage": {"text": "running ls"},
        "durationMs": 12,
    });
    let incoming = json!({
        "type": "tool_call", "callId": "c1", "name": "Bash",
        "status": "completed", "error": null,
        "detail": {"type": "shell", "command": "ls", "output": "done"},
        "durationMs": 40,
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(merged["durationMs"], json!(40));
    assert_eq!(merged["agentMessage"], json!({"text": "running ls"}));
    assert_eq!(merged["detail"]["output"], json!("done"));
}

#[test]
fn full_merge_running_to_completed_with_metadata_and_detail_upgrade() {
    let existing = json!({
        "type": "tool_call", "callId": "call-9", "name": "Edit",
        "status": "running", "error": null,
        "detail": {"type": "unknown", "input": {"filePath": "/src/x.ts"}},
        "metadata": {"source": "claude"},
    });
    let incoming = json!({
        "type": "tool_call", "callId": "call-9", "name": "Edit",
        "status": "completed", "error": null,
        "detail": {"type": "edit", "filePath": "/src/x.ts", "oldString": "a", "newString": "b"},
        "metadata": {"durationMs": 33},
    });
    let merged = merge_tool_call_items(&existing, &incoming);
    assert_eq!(
        merged,
        json!({
            "type": "tool_call", "callId": "call-9", "name": "Edit",
            "status": "completed", "error": null,
            "detail": {"type": "edit", "filePath": "/src/x.ts", "oldString": "a", "newString": "b"},
            "metadata": {"source": "claude", "durationMs": 33},
        })
    );
}
