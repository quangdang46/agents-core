use paseo_core_protocol::activity_curator::{
    build_paseo_tool_display, build_tool_call_display_model, curate_agent_activity,
    curate_projected_activity_entries, legacy_agent_notification_tool_call,
    summarize_agent_activity, to_summary_text, ActivityCuratorOptions,
};
use serde_json::json;

fn entries_texts(items: &[serde_json::Value], options: &ActivityCuratorOptions) -> Vec<String> {
    curate_projected_activity_entries(items, options)
        .iter()
        .filter_map(|e| e["text"].as_str().map(str::to_string))
        .collect()
}

#[test]
fn projected_entries_render_user_assistant_reasoning() {
    let items = json!([
        {"type": "user_message", "text": "Hello"},
        {"type": "assistant_message", "text": "Hi"},
        {"type": "reasoning", "text": "Thinking"},
    ]);
    let texts = entries_texts(
        items.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert_eq!(texts, vec!["[User] Hello", "Hi", "[Thought] Thinking"]);
}

#[test]
fn projected_entries_honor_labels_and_max_items() {
    let items = json!([
        {"type": "assistant_message", "text": "First message."},
        {"type": "reasoning", "text": "First thought."},
        {"type": "assistant_message", "text": "Second message."},
        {"type": "reasoning", "text": "Second thought."},
    ]);
    let labeled = ActivityCuratorOptions {
        label_assistant_messages: true,
        ..Default::default()
    };
    assert_eq!(
        entries_texts(items.as_array().unwrap(), &labeled),
        vec![
            "[Assistant] First message.",
            "[Thought] First thought.",
            "[Assistant] Second message.",
            "[Thought] Second thought."
        ]
    );
    let tail = ActivityCuratorOptions {
        max_items: 2,
        ..Default::default()
    };
    assert_eq!(
        entries_texts(items.as_array().unwrap(), &tail),
        vec!["Second message.", "[Thought] Second thought."]
    );
}

#[test]
fn curate_agent_activity_merges_fragments_and_keeps_reasoning_first() {
    let timeline = json!([
        {"type": "reasoning", "text": "Check the commands first."},
        {"type": "assistant_message", "text": "I will list the commands."},
        {"type": "tool_call", "callId": "shell-order", "name": "Bash", "status": "completed",
         "error": null,
         "detail": {"type": "shell", "command": "ls packages/cli/src/commands/agent/", "output": "", "exitCode": 0}},
    ]);
    let result = curate_agent_activity(
        timeline.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert_eq!(
        result,
        "[Thought] Check the commands first.\nI will list the commands.\n[Shell] ls packages/cli/src/commands/agent/"
    );
}

#[test]
fn curate_agent_activity_detail_summaries_and_external_input_fallback() {
    let timeline = json!([
        {"type": "tool_call", "callId": "read-1", "name": "read_file", "status": "completed", "error": null,
         "detail": {"type": "read", "filePath": "src/index.ts", "content": "console.log('hi')"}},
        {"type": "tool_call", "callId": "shell-1", "name": "shell", "status": "completed", "error": null,
         "detail": {"type": "shell", "command": "npm test", "output": "ok", "exitCode": 0}},
        {"type": "tool_call", "callId": "mcp-1", "name": "paseo__create_agent", "status": "completed", "error": null,
         "detail": {"type": "unknown", "input": {"cwd": "/tmp/repo", "initialPrompt": "do the thing"}, "output": null}},
    ]);
    let result = curate_agent_activity(
        timeline.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert!(result.contains("[Read] src/index.ts"));
    assert!(result.contains("[Shell] npm test"));
    assert!(result
        .contains(r#"[paseo__create_agent] {"cwd":"/tmp/repo","initialPrompt":"do the thing"}"#));
}

#[test]
fn curate_agent_activity_terminal_collapses_newlines() {
    let timeline = json!([
        {"type": "tool_call", "callId": "terminal-1", "name": "terminal", "status": "completed", "error": null,
         "detail": {"type": "plain_text",
                    "label": "skills/paseo-chat/bin/chat.sh post --room storage-revamp --body $'first line\n\nsecond line'",
                    "icon": "square_terminal"}},
    ]);
    let result = curate_agent_activity(
        timeline.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert_eq!(
        result,
        "[Terminal] skills/paseo-chat/bin/chat.sh post --room storage-revamp --body $'first line second line'"
    );
}

#[test]
fn curate_agent_activity_typed_row_wins_over_external_looking_name() {
    let timeline = json!([
        {"type": "tool_call", "callId": "hermes-terminal", "name": "terminal: echo \"whoami: $(whoami)\" + 1 command",
         "status": "completed", "error": null,
         "detail": {"type": "shell", "command": "echo \"whoami: $(whoami)\" && uname -s"}},
    ]);
    let result = curate_agent_activity(
        timeline.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert_eq!(result, "[Shell] echo \"whoami: $(whoami)\" && uname -s");
}

#[test]
fn curate_agent_activity_collapses_repeated_tool_updates() {
    let timeline = json!([
        {"type": "tool_call", "callId": "task-1", "name": "Task", "status": "running", "error": null,
         "detail": {"type": "sub_agent", "subAgentType": "Explore", "description": "Investigate repository",
                    "log": "[Read] README.md"}},
        {"type": "tool_call", "callId": "task-1", "name": "Task", "status": "running", "error": null,
         "detail": {"type": "sub_agent", "subAgentType": "Explore", "description": "Investigate repository",
                    "log": "[Read] README.md\n[Bash] ls"}},
    ]);
    let result = curate_agent_activity(
        timeline.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert_eq!(result, "[Explore] Investigate repository");
}

#[test]
fn curate_agent_activity_renders_todo_error_compaction_and_empty() {
    let timeline = json!([
        {"type": "todo", "items": [{"text": "One", "completed": false}, {"text": "Two", "completed": true}]},
        {"type": "error", "message": "boom"},
        {"type": "compaction", "status": "completed", "trigger": "auto"},
    ]);
    let result = curate_agent_activity(
        timeline.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert_eq!(
        result,
        "[Tasks]\n- [ ] One\n- [x] Two\n[Error] boom\n[Compacted]"
    );
    assert_eq!(
        curate_agent_activity(&[], &ActivityCuratorOptions::default()),
        "No activity to display."
    );
}

#[test]
fn curate_agent_activity_legacy_notification_appends_plain_text_body() {
    // agentMessage.finished becomes a plain_text agent_closed-style call whose
    // text is read in full after the display line.
    let timeline = json!([
        {"type": "tool_call", "callId": "n1", "name": "agent_message", "status": "completed", "error": null,
         "detail": {"type": "unknown", "input": null, "output": null},
         "agentMessage": {"event": "finished", "sender": {"id": "srv::agt_1", "title": "QA messenger"}, "text": "Done."}},
    ]);
    let result = curate_agent_activity(
        timeline.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert_eq!(result, "[Agent finished] QA messenger\nDone.");
}

#[test]
fn curate_agent_activity_peer_message_shows_sender_and_body() {
    let timeline = json!([
        {"type": "tool_call", "callId": "n2", "name": "agent_message", "status": "completed", "error": null,
         "detail": {"type": "unknown", "input": null, "output": null},
         "agentMessage": {"event": "message", "sender": {"id": "agt_9"}, "text": "Please review."}},
    ]);
    let result = curate_agent_activity(
        timeline.as_array().unwrap(),
        &ActivityCuratorOptions::default(),
    );
    assert_eq!(result, "[Message received] agt_9\nPlease review.");
}

#[test]
fn summarize_agent_activity_headers_and_counts() {
    let timeline = json!([
        {"type": "user_message", "text": "Message 1"},
        {"type": "user_message", "text": "Message 2"},
        {"type": "user_message", "text": "Message 3"},
        {"type": "user_message", "text": "Message 4"},
    ]);
    let all = summarize_agent_activity(timeline.as_array().unwrap(), None);
    assert_eq!(all["updateCount"], json!(4));
    assert_eq!(
        all["content"]
            .as_str()
            .unwrap()
            .starts_with("Showing all 4 activities"),
        true
    );

    let limited = summarize_agent_activity(timeline.as_array().unwrap(), Some(2));
    assert_eq!(limited["updateCount"], json!(4));
    assert_eq!(
        limited["content"],
        json!("Showing 2 of 4 activities (limited to 2)\n\n[User] Message 3\n[User] Message 4")
    );

    let one = summarize_agent_activity(
        json!([{"type": "user_message", "text": "Only"}])
            .as_array()
            .unwrap(),
        None,
    );
    assert_eq!(
        one["content"],
        json!("Showing all 1 activity\n\n[User] Only")
    );
}

#[test]
fn display_model_canonical_details() {
    let read = build_tool_call_display_model(&json!({
        "name": "read_file", "status": "running", "error": null, "cwd": "/tmp/repo",
        "detail": {"type": "read", "filePath": "/tmp/repo/src/index.ts"},
    }));
    assert_eq!(
        read,
        json!({"displayName": "Read", "summary": "src/index.ts"})
    );

    let unknown = build_tool_call_display_model(&json!({
        "name": "exec_command", "status": "running", "error": null,
        "detail": {"type": "unknown", "input": {"command": "npm test"}, "output": null},
    }));
    assert_eq!(unknown, json!({"displayName": "Exec command"}));

    let sub_agent = build_tool_call_display_model(&json!({
        "name": "task", "status": "running", "error": null,
        "detail": {"type": "sub_agent", "subAgentType": "Explore",
                   "description": "Inspect repository structure", "log": "[Read] README.md"},
    }));
    assert_eq!(
        sub_agent,
        json!({"displayName": "Explore", "summary": "Inspect repository structure"})
    );

    let worktree = build_tool_call_display_model(&json!({
        "name": "paseo_worktree_setup", "status": "running", "error": null,
        "detail": {"type": "worktree_setup", "worktreePath": "/tmp/repo/.paseo/worktrees/repo/branch",
                   "branchName": "feature-branch", "log": "", "commands": []},
    }));
    assert_eq!(
        worktree,
        json!({"displayName": "Worktree setup", "summary": "feature-branch"})
    );

    let plan = build_tool_call_display_model(&json!({
        "name": "plan", "status": "completed", "error": null,
        "detail": {"type": "plan", "text": "### Login Screen\n- Build layout"},
    }));
    assert_eq!(plan, json!({"displayName": "Plan"}));
}

#[test]
fn display_model_terminal_override_and_error_text() {
    let bare = build_tool_call_display_model(&json!({
        "name": "terminal", "status": "completed", "error": null,
        "detail": {"type": "plain_text", "icon": "square_terminal"},
    }));
    assert_eq!(bare, json!({"displayName": "Terminal"}));

    let command = build_tool_call_display_model(&json!({
        "name": "terminal", "status": "completed", "error": null,
        "detail": {"type": "plain_text", "label": "npm run test", "icon": "square_terminal"},
    }));
    assert_eq!(
        command,
        json!({"displayName": "Terminal", "summary": "npm run test"})
    );

    let failed = build_tool_call_display_model(&json!({
        "name": "shell", "status": "failed", "error": {"message": "boom"},
        "detail": {"type": "unknown", "input": null, "output": null},
    }));
    assert_eq!(failed["errorText"], json!("{\n  \"message\": \"boom\"\n}"));
    assert_eq!(failed["displayName"], json!("Shell"));

    let thinking = build_tool_call_display_model(&json!({
        "name": "thinking", "status": "running", "error": null,
        "detail": {"type": "unknown", "input": null, "output": null},
    }));
    assert_eq!(thinking, json!({"displayName": "Thinking"}));

    let task_meta = build_tool_call_display_model(&json!({
        "name": "task", "status": "running", "error": null, "metadata": {"subAgentActivity": "Working…"},
        "detail": {"type": "unknown", "input": null, "output": null},
    }));
    assert_eq!(
        task_meta,
        json!({"displayName": "Task", "summary": "Working…"})
    );
}

#[test]
fn paseo_tool_display_catalog_contexts() {
    let detail =
        |input: serde_json::Value| json!({"type": "unknown", "input": input, "output": null});

    let send = build_paseo_tool_display(
        "mcp__paseo__send_agent_prompt",
        &detail(json!({"agentId": "agt_1", "prompt": "Fix the failing test"})),
        None,
    );
    assert_eq!(
        send,
        Some(json!({"displayName": "Send message", "summary": "Fix the failing test"}))
    );

    let created = build_paseo_tool_display(
        "mcp__paseo__create_agent",
        &detail(json!({"initialPrompt": "Review it"})),
        None,
    );
    assert_eq!(
        created,
        Some(json!({"displayName": "Create agent", "summary": "Review it"}))
    );

    let workspace = build_paseo_tool_display(
        "paseo.create_workspace",
        &detail(json!({"path": "/tmp/repo/feature-x"})),
        None,
    );
    assert_eq!(
        workspace,
        Some(json!({"displayName": "Create workspace", "summary": "feature-x"}))
    );

    let updated = build_paseo_tool_display(
        "mcp__paseo__update_workspace",
        &detail(json!({"workspaceId": "wks_1", "metadata": {"issues": ["#42"]}})),
        None,
    );
    assert_eq!(
        updated,
        Some(json!({"displayName": "Update workspace", "summary": "wks_1"}))
    );

    let scheduled = build_paseo_tool_display(
        "mcp__paseo__create_schedule",
        &detail(json!({"prompt": "Check CI", "cron": "0 9 * * 1"})),
        None,
    );
    assert_eq!(
        scheduled,
        Some(json!({"displayName": "Create schedule", "summary": "0 9 * * 1"}))
    );

    let titled = build_paseo_tool_display(
        "mcp__paseo__cancel_agent",
        &detail(json!({"agentId": "agt_1"})),
        Some(&json!("Reviewer")),
    );
    assert_eq!(
        titled,
        Some(json!({"displayName": "Cancel agent", "summary": "Reviewer"}))
    );

    let unknown_tool =
        build_paseo_tool_display("mcp__paseo__brand_new_tool", &detail(json!({})), None);
    assert_eq!(unknown_tool, Some(json!({"displayName": "Brand new tool"})));

    assert_eq!(
        build_paseo_tool_display("Bash", &detail(json!({})), None),
        None
    );
    assert_eq!(
        build_paseo_tool_display("mcp__paseo__speak", &detail(json!({"text": "hi"})), None),
        None
    );
    // Canonical details own lifecycle rows: no Paseo display even for Paseo names.
    assert_eq!(
        build_paseo_tool_display(
            "mcp__paseo__create_agent",
            &json!({"type": "shell", "command": "ls"}),
            None
        ),
        None
    );
}

#[test]
fn paseo_tool_display_array_and_number_contexts() {
    let detail =
        |input: serde_json::Value| json!({"type": "unknown", "input": input, "output": null});
    let keys = build_paseo_tool_display(
        "mcp__paseo__send_terminal_keys",
        &detail(json!({"terminalId": "t1", "keys": ["a", "b", "c"]})),
        None,
    );
    assert_eq!(
        keys,
        Some(json!({"displayName": "Send keys", "summary": "a +2"}))
    );

    let numeric = build_paseo_tool_display(
        "mcp__paseo__capture_terminal",
        &detail(json!({"terminalId": 42})),
        None,
    );
    assert_eq!(
        numeric,
        Some(json!({"displayName": "Read terminal", "summary": "42"}))
    );
}

#[test]
fn legacy_notification_tool_call_mapping() {
    let finished = json!({"event": "finished", "sender": {"id": "srv::agt_1", "title": "QA messenger"}, "text": "Done."});
    assert_eq!(
        legacy_agent_notification_tool_call(&finished),
        Some(json!({
            "name": "agent_finished",
            "detail": {"type": "plain_text", "label": "QA messenger", "text": "Done.", "icon": "bot"},
        }))
    );

    let closed = json!({"event": "closed", "sender": {"id": "srv::agt_1"}, "text": ""});
    let call = legacy_agent_notification_tool_call(&closed).unwrap();
    assert_eq!(call["name"], json!("agent_closed"));
    assert_eq!(call["detail"]["label"], json!("srv::agt_1"));

    let message = json!({"event": "message", "sender": {"id": "a"}, "text": "Hi"});
    assert_eq!(legacy_agent_notification_tool_call(&message), None);
}

#[test]
fn summary_text_collapses_and_caps() {
    assert_eq!(to_summary_text(" hi\nthere "), Some("hi there".to_string()));
    assert_eq!(to_summary_text("   "), None);
    let long = format!("Line one\n\n   line two {}", "x".repeat(1_000_000));
    let summary = to_summary_text(&long).unwrap();
    assert_eq!(summary.chars().count(), 120);
    assert!(summary.starts_with("Line one line two xxx"));
    assert!(summary.ends_with('…'));
    // A whitespace wall longer than the 480-char scan window hides everything after it.
    let walled = format!("{}hidden", " ".repeat(10_000));
    assert_eq!(to_summary_text(&walled), None);
}

#[test]
fn unknown_detail_type_does_not_throw() {
    // Outside the TS closed union: TS throws "unreachable"; Rust yields the
    // humanized name (see module doc).
    let display = build_tool_call_display_model(&json!({
        "name": "mystery_tool", "status": "running", "error": null,
        "detail": {"type": "something_new", "input": null, "output": null},
    }));
    assert_eq!(display, json!({"displayName": "Mystery tool"}));
}
