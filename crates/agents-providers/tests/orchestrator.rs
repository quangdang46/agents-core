//! End-to-end tests for the orchestration engine against the mock provider:
//! create → run → events → archive, queue behaviour, parent/child cascade.

use agents_core::tasks::{ActiveTurnBehavior, MessageSenderKind};
use agents_core::{AgentSessionConfig, AgentStatus, AgentsCore, CoreConfig, CoreEvent};
use agents_providers::mock::MockClient;
use std::sync::Arc;

async fn started_core() -> (AgentsCore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let core = AgentsCore::new(CoreConfig::new(dir.path().to_path_buf()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.unwrap();
    (core, dir)
}

#[tokio::test]
async fn create_run_completes_with_ordered_events() {
    let (core, _dir) = started_core().await;
    let mut events = core.subscribe();
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(agent.last_status, AgentStatus::Initializing);

    let result = core.run_agent(&agent.id, "Say hello").await.unwrap();
    assert!(!result.canceled);
    assert!(result.final_text.contains("Say hello"));

    let snapshot = core.snapshot(&agent.id).unwrap();
    assert_eq!(snapshot.record.last_status, AgentStatus::Idle);
    assert!(snapshot.record.requires_attention == Some(true));

    // Timeline has the user message + folded assistant chunks.
    let rows = core.fetch_timeline(&agent.id, 0, 200).await;
    assert!(rows.len() >= 2);
    assert!(matches!(
        rows[0].kind,
        agents_core::TimelineKind::UserMessage { .. }
    ));
    let assistant_rows: Vec<_> = rows
        .iter()
        .filter(|r| matches!(r.kind, agents_core::TimelineKind::AssistantMessage { .. }))
        .collect();
    assert_eq!(
        assistant_rows.len(),
        1,
        "assistant chunks fold into one row"
    );
    assert!(assistant_rows[0]
        .assistant_text()
        .unwrap()
        .contains("Say hello"));

    // The bus saw the coalesced assistant chunks before the turn
    // completed, with no text lost between leading/trailing flushes.
    let mut saw_completed = false;
    let mut streamed_text = String::new();
    while let Ok(ev) = events.try_recv() {
        if let CoreEvent::AgentStream { event, .. } = ev {
            match event {
                agents_core::AgentStreamEvent::Timeline { item, .. } => {
                    assert!(
                        !saw_completed,
                        "timeline chunks publish before turn completion"
                    );
                    if let Some(text) = item.assistant_text() {
                        streamed_text.push_str(text);
                    }
                }
                agents_core::AgentStreamEvent::TurnCompleted { .. } => {
                    saw_completed = true;
                }
                _ => {}
            }
        }
    }
    assert!(saw_completed);
    assert_eq!(streamed_text, result.final_text);
}

#[tokio::test]
async fn run_persists_and_reloads_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().to_path_buf();
    let agent_id;
    {
        let core = AgentsCore::new(CoreConfig::new(home.clone()));
        core.register_provider(Arc::new(MockClient::new())).await;
        core.start().await.unwrap();
        let agent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        agent_id = agent.id.clone();
        core.run_agent(&agent_id, "persist me").await.unwrap();
        core.stop().await.unwrap();
    }
    // A fresh core over the same home sees the agent and its timeline.
    let core = AgentsCore::new(CoreConfig::new(home));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.unwrap();
    let snapshot = core.snapshot(&agent_id).unwrap();
    assert_eq!(snapshot.record.last_status, AgentStatus::Idle);
    let rows = core.fetch_timeline(&agent_id, 0, 200).await;
    assert!(!rows.is_empty());
}

#[tokio::test]
async fn archive_cascades_to_children_but_detaches_cross_workspace() {
    let (core, _dir) = started_core().await;
    let parent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Same-workspace child: archived with the parent.
    let child = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            workspace_id: parent.workspace_id.clone(),
            parent_agent_id: Some(parent.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    // Cross-workspace child: detached instead of archived.
    // (workspaceId must name a real workspace at create.)
    let project = core.create_project("/var/tmp").await.unwrap();
    let other_ws = core
        .create_workspace(
            &project.project_id,
            "/var/tmp".into(),
            agents_core::WorkspaceKind::LocalCheckout,
        )
        .await
        .unwrap();
    let other = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/var/tmp".into(),
            workspace_id: Some(other_ws.workspace_id.clone()),
            parent_agent_id: Some(parent.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

    core.archive_agent(&parent.id).await.unwrap();
    assert!(core.snapshot(&parent.id).unwrap().record.is_archived());
    assert!(core.snapshot(&child.id).unwrap().record.is_archived());
    let other_snap = core.snapshot(&other.id).unwrap();
    assert!(!other_snap.record.is_archived());
    assert!(other_snap.record.parent_agent_id().is_none());
}

#[tokio::test]
async fn create_with_unknown_or_blank_workspace_id_fails() {
    let (core, _dir) = started_core().await;
    for workspace_id in [Some("wks_nope".to_string()), Some("  ".to_string())] {
        let err = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".into(),
                cwd: "/tmp".into(),
                workspace_id,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                agents_core::AgentsError::WorkspaceNotFound(_)
                    | agents_core::AgentsError::InvalidConfig(_)
            ),
            "{err:?}"
        );
    }
    assert!(
        core.list_snapshots(true, true).is_empty(),
        "no dangling record created"
    );
}

#[tokio::test]
async fn send_message_queues_then_dispatches() {
    let (core, _dir) = started_core().await;
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    core.send_message(
        &agent.id,
        "first prompt",
        MessageSenderKind::Human,
        Some(ActiveTurnBehavior::Queue),
        None,
    )
    .await
    .unwrap();
    // Idle agent: the queued message dispatched immediately as a turn.
    let snapshot = core.snapshot(&agent.id).unwrap();
    assert_eq!(snapshot.record.last_status, AgentStatus::Idle);
    let rows = core.fetch_timeline(&agent.id, 0, 200).await;
    assert!(rows.iter().any(|r| matches!(
        &r.kind,
        agents_core::TimelineKind::UserMessage { text, .. } if text == "first prompt"
    )));
}

#[tokio::test]
async fn unknown_provider_is_rejected_at_create() {
    let (core, _dir) = started_core().await;
    let err = core
        .agents()
        .create(AgentSessionConfig {
            provider: "no-such-provider".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        agents_core::AgentsError::ProviderUnavailable(_)
    ));
}

#[tokio::test]
async fn close_and_resume_keeps_identity() {
    let (core, _dir) = started_core().await;
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    core.run_agent(&agent.id, "hello").await.unwrap();
    core.close_agent(&agent.id).await.unwrap();
    assert_eq!(
        core.snapshot(&agent.id).unwrap().record.last_status,
        AgentStatus::Closed
    );
    // The next prompt resumes the same agent id.
    core.run_agent(&agent.id, "hello again").await.unwrap();
    let snapshot = core.snapshot(&agent.id).unwrap();
    assert_eq!(snapshot.record.id, agent.id);
    assert_eq!(snapshot.record.last_status, AgentStatus::Idle);
}

#[tokio::test]
async fn workspace_and_schedule_round_trip() {
    let (core, _dir) = started_core().await;
    let project = core.create_project("/tmp").await.unwrap();
    let ws = core
        .create_workspace(
            &project.project_id,
            "/tmp".into(),
            agents_core::WorkspaceKind::LocalCheckout,
        )
        .await
        .unwrap();
    assert_eq!(core.list_workspaces(false).await.len(), 1);
    let schedule = core
        .create_schedule(
            "Daily review".into(),
            agents_core::ScheduleCadence::Cron {
                expression: "0 9 * * 1-5".into(),
                timezone: None,
            },
            agents_core::ScheduleTarget::NewAgent {
                provider: "mock".into(),
                cwd: "/tmp".into(),
                model: None,
                mode_id: None,
                provider_options: None,
                thinking_option_id: None,
                title: None,
                feature_values: None,
                system_prompt: None,
                mcp_servers: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(schedule.id.len(), 8);
    assert_eq!(core.list_schedules().await.len(), 1);
    core.archive_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(core.list_workspaces(false).await.len(), 0);
}

#[tokio::test]
async fn run_writes_timeline_to_sqlite_not_jsonl() {
    use agents_store::TimelineStore as SqliteTimelineStore;
    use serde_json::json;

    let (core, dir) = started_core().await;
    let home = dir.path().to_path_buf();
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let result = core.run_agent(&agent.id, "Say hello").await.unwrap();
    // The run result counts the mirror rows (user message +
    // folded mock reply); the rows themselves, with their
    // SQLite-assigned sequences, are verified via the store
    // reads below.
    assert_eq!(result.timeline_count, 2);

    // The durable write went to agents-core.db; no JSONL file was created.
    let db = home.join("agents-core.db");
    assert!(db.exists(), "agents-core.db exists after start");
    let jsonl = home.join("timeline").join(format!("{}.jsonl", agent.id));
    assert!(!jsonl.exists(), "no JSONL file for the run");

    // SQLite holds the folded rows with source-sequence semantics: the
    // user message is seq 1, the two mock chunks folded into one row at
    // seq 2 while consuming source seqs 2..3.
    let store = agents_store::SqliteStore::open(&db).unwrap();
    let head = store.head(&agent.id).unwrap().unwrap();
    assert_eq!(head.seq, 3);
    assert_eq!(head.size, 2);
    let rows = store.read_rows(&agent.id).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["seqStart"], json!(1));
    assert_eq!(rows[0]["item"]["type"], "user_message");
    assert_eq!(rows[0]["item"]["text"], "Say hello");
    assert_eq!(rows[1]["seqStart"], json!(2));
    assert_eq!(rows[1]["item"]["text"], "Mock reply to: Say hello");

    // Authoritative fetch reads through SQLite with the same sequences.
    // `after_seq` is a source-sequence cursor (docs/timeline-sync.md):
    // the folded assistant row spans source seqs 2..3, so it is still
    // returned after cursor 2 and only disappears after cursor 3.
    let fetched = core.fetch_timeline(&agent.id, 0, 200).await;
    assert_eq!(
        fetched.iter().map(|r| r.seq).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(core.fetch_timeline(&agent.id, 1, 200).await.len(), 1);
    assert_eq!(core.fetch_timeline(&agent.id, 2, 200).await.len(), 1);
    assert!(core.fetch_timeline(&agent.id, 3, 200).await.is_empty());

    // Rewind to before the second user message retires durably
    // in SQLite, not just in memory: the second turn's rows go,
    // the first turn stays.
    core.run_agent(&agent.id, "second turn").await.unwrap();
    let fetched = core.fetch_timeline(&agent.id, 0, 200).await;
    let user_ids: Vec<String> = fetched
        .iter()
        .filter_map(|r| match &r.kind {
            agents_core::TimelineKind::UserMessage { message_id, .. } => Some(message_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(user_ids.len(), 2);
    assert_ne!(user_ids[0], user_ids[1], "user row ids are unique");
    assert_eq!(core.rewind_agent(&agent.id, &user_ids[1]).await.unwrap(), 2);
    let remaining = core.fetch_timeline(&agent.id, 0, 200).await;
    assert_eq!(remaining.len(), 2);
    assert!(matches!(
        &remaining[0].kind,
        agents_core::TimelineKind::UserMessage { text, .. } if text == "Say hello"
    ));
    let rows = store.read_rows(&agent.id).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(store.head(&agent.id).unwrap().unwrap().retirement_count, 1);
}

#[tokio::test]
async fn jsonl_home_migrates_then_writes_to_sqlite() {
    use agents_store::TimelineStore as SqliteTimelineStore;

    // A legacy home: agent record on disk, JSONL timeline, no database.
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().to_path_buf();
    let agent_id;
    {
        let core = AgentsCore::new(CoreConfig::new(home.clone()));
        core.register_provider(Arc::new(MockClient::new())).await;
        core.start().await.unwrap();
        let agent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        agent_id = agent.id.clone();
        core.stop().await.unwrap();
    }
    let jsonl_path = home.join("timeline").join(format!("{agent_id}.jsonl"));
    std::fs::write(
        &jsonl_path,
        "{\"seq\":1,\"timestamp\":\"2026-12-11T10:00:00.000Z\",\"turnId\":\"t1\",\"type\":\"user_message\",\"message_id\":\"m1\",\"text\":\"do it\"}\n\
         {\"seq\":2,\"timestamp\":\"2026-12-11T10:00:01.000Z\",\"turnId\":\"t1\",\"type\":\"assistant_message\",\"message_id\":\"old-a1\",\"text\":\"done\"}\n",
    )
    .unwrap();
    let jsonl_before = std::fs::read(&jsonl_path).unwrap();
    std::fs::remove_file(home.join("agents-core.db")).unwrap();

    // A fresh core migrates the JSONL once, then writes new turns to SQLite.
    let core = AgentsCore::new(CoreConfig::new(home.clone()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.unwrap();
    core.run_agent(&agent_id, "hello again").await.unwrap();

    // The JSONL file is untouched: no new line was appended to it.
    assert_eq!(std::fs::read(&jsonl_path).unwrap(), jsonl_before);

    // Migrated rows (seqs 1-2) plus the new turn (user 3, folded
    // assistant 4, consuming source seqs 4..5).
    let fetched = core.fetch_timeline(&agent_id, 0, 200).await;
    assert_eq!(
        fetched.iter().map(|r| r.seq).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert!(matches!(
        &fetched[0].kind,
        agents_core::TimelineKind::UserMessage { text, .. } if text == "do it"
    ));
    assert_eq!(fetched[1].assistant_text(), Some("done"));
    assert_eq!(
        fetched[3].assistant_text(),
        Some("Mock reply to: hello again")
    );

    let store = agents_store::SqliteStore::open(&home.join("agents-core.db")).unwrap();
    let head = store.head(&agent_id).unwrap().unwrap();
    assert_eq!(head.seq, 5);
    assert_eq!(head.size, 4);
}

#[tokio::test]
async fn restart_recovery_resends_resume_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().to_path_buf();
    let agent_id;
    {
        let core = AgentsCore::new(CoreConfig::new(home.clone()));
        core.register_provider(Arc::new(MockClient::new())).await;
        core.start().await.unwrap();
        let agent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        agent_id = agent.id.clone();
        core.run_agent(&agent.id, "first turn").await.unwrap();
        core.stop().await.unwrap();
    }
    // Simulate a crash mid-turn: record left in `running`.
    fn find_record(dir: &std::path::Path, id: &str) -> Option<std::path::PathBuf> {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(found) = find_record(&path, id) {
                    return Some(found);
                }
            } else if path
                .file_name()
                .map(|n| n.to_string_lossy() == format!("{id}.json"))
                .unwrap_or(false)
            {
                return Some(path);
            }
        }
        None
    }
    let record_path = find_record(&home.join("agents"), &agent_id).expect("agent record");
    let mut record: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&record_path).unwrap()).unwrap();
    record["lastStatus"] = serde_json::json!("running");
    std::fs::write(&record_path, record.to_string()).unwrap();
    // Restart recovery is opt-in (docs: resumeOnStartup default
    // false); enable it for this recovery proof.
    std::fs::write(
        home.join("config.json"),
        r#"{"agents":{"resumeOnStartup":true}}"#,
    )
    .unwrap();

    let core = AgentsCore::new(CoreConfig::new(home.clone()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.unwrap();
    // Recovery runs async; poll for the resume turn to settle.
    let mut resumed = false;
    for _ in 0..100 {
        let rows = core.fetch_timeline(&agent_id, 0, 200).await;
        if rows.iter().any(|r| {
            matches!(&r.kind, agents_core::TimelineKind::UserMessage { text, .. } if text.contains("Resume working."))
        }) {
            resumed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(resumed, "resume prompt was not resent after restart");
    core.stop().await.unwrap();
}

// ---------------------------------------------------------------------------
// Provider switch (core executor; daemon RPC in agents-daemon)
// ---------------------------------------------------------------------------

use agents_core::{ProviderSwitchBehavior, ProviderSwitchSettings};
use agents_providers::mock::MockRecorder;
use std::time::Duration;

async fn switch_core(
    a: MockClient,
    b: MockClient,
) -> (
    AgentsCore,
    tempfile::TempDir,
    Arc<MockRecorder>,
    Arc<MockRecorder>,
) {
    let dir = tempfile::tempdir().unwrap();
    let core = AgentsCore::new(CoreConfig::new(dir.path().to_path_buf()));
    let a_recorder = a.recorder();
    let b_recorder = b.recorder();
    core.register_provider(Arc::new(a)).await;
    core.register_provider(Arc::new(b)).await;
    core.start().await.unwrap();
    (core, dir, a_recorder, b_recorder)
}

async fn create_mock_a(core: &AgentsCore) -> agents_core::AgentRecord {
    core.agents()
        .create(AgentSessionConfig {
            provider: "mock-a".into(),
            cwd: "/tmp".into(),
            model: Some("mock-1".into()),
            mode_id: Some("plan".into()),
            thinking_option_id: Some("low".into()),
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn wait_for_prompt(recorder: &MockRecorder, prompt: &str) {
    for _ in 0..200 {
        if recorder.prompts().iter().any(|p| p == prompt) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "prompt {prompt:?} never reached provider; got {:?}",
        recorder.prompts()
    );
}

#[tokio::test]
async fn provider_switch_divider_handoff_marker_and_record_flip() {
    let (core, _dir, a, b) = switch_core(
        MockClient::with_provider("mock-a").with_run_delay(Duration::from_millis(400)),
        MockClient::with_provider("mock-b"),
    )
    .await;
    let agent = create_mock_a(&core).await;

    // Mid-turn: ahead item, staged switch, after item.
    let run_core = core.clone();
    let run_id = agent.id.clone();
    let run = tokio::spawn(async move { run_core.run_agent(&run_id, "initial task").await });
    wait_for_prompt(&a, "initial task").await;
    core.send_message(
        &agent.id,
        "ahead for A",
        MessageSenderKind::Human,
        Some(ActiveTurnBehavior::Queue),
        None,
    )
    .await
    .unwrap();
    let receipt = core
        .queue_provider_switch(
            &agent.id,
            "mock-b",
            ProviderSwitchSettings {
                model: Some("mock-1".into()),
                ..Default::default()
            },
            "switch prompt",
            ProviderSwitchBehavior::Queue,
        )
        .await
        .unwrap();
    assert!(receipt.queued, "mid-turn switch stays queued");
    core.send_message(
        &agent.id,
        "after for B",
        MessageSenderKind::Human,
        Some(ActiveTurnBehavior::Queue),
        None,
    )
    .await
    .unwrap();
    run.await.unwrap().unwrap();

    // Ahead went to A alone; switch + after went to B, never joined
    // into an A turn.
    assert_eq!(a.prompts(), vec!["initial task", "ahead for A"]);
    let b_prompts = b.prompts();
    assert_eq!(b_prompts.len(), 2, "{b_prompts:?}");
    assert!(
        b_prompts[0].contains("<chat-history-summary>"),
        "{}",
        b_prompts[0]
    );
    assert!(
        b_prompts[0].contains("[User] initial task"),
        "{}",
        b_prompts[0]
    );
    assert!(
        b_prompts[0].contains("[User] ahead for A"),
        "{}",
        b_prompts[0]
    );
    assert!(b_prompts[0].contains("switch prompt"), "{}", b_prompts[0]);
    assert!(!b_prompts[0].contains("after for B"), "{}", b_prompts[0]);
    assert_eq!(b_prompts[1], "after for B");

    // Target session config: model override applied, A's mode and
    // thinking dropped (not supplied on the switch).
    let b_configs = b.created_configs();
    assert_eq!(b_configs.len(), 1);
    assert_eq!(b_configs[0].provider, "mock-b");
    assert_eq!(b_configs[0].model.as_deref(), Some("mock-1"));
    assert_eq!(b_configs[0].mode_id, None);
    assert_eq!(b_configs[0].thinking_option_id, None);

    // Record flipped, persistence now the B handle, old session closed.
    let snapshot = core.snapshot(&agent.id).unwrap();
    assert_eq!(snapshot.record.provider, "mock-b");
    assert_eq!(
        snapshot.record.config.as_ref().unwrap().model.as_deref(),
        Some("mock-1")
    );
    assert_eq!(snapshot.record.last_mode_id, None);
    let persistence = snapshot.record.persistence.clone().unwrap();
    assert_eq!(persistence.provider, "mock-b");
    assert_eq!(a.closed_sessions().len(), 1);
    assert!(core.queued_messages(&agent.id).await.is_empty());

    // Marker divides the timeline; the switch user row keeps the
    // plain prompt (no nested handoff).
    let rows = core.fetch_timeline(&agent.id, 0, 200).await;
    let marker_pos = rows
        .iter()
        .position(|r| matches!(r.kind, agents_core::TimelineKind::ProviderSwitch { .. }))
        .expect("provider_switch marker row");
    match &rows[marker_pos].kind {
        agents_core::TimelineKind::ProviderSwitch {
            from_provider,
            to_provider,
            from_model,
            to_model,
            from_session_id,
            to_session_id,
            context,
        } => {
            assert_eq!(from_provider, "mock-a");
            assert_eq!(to_provider, "mock-b");
            assert_eq!(from_model.as_deref(), Some("mock-1"));
            assert_eq!(to_model.as_deref(), Some("mock-1"));
            assert_eq!(
                from_session_id.as_deref(),
                Some(a.closed_sessions()[0].as_str())
            );
            assert_eq!(
                to_session_id.as_deref(),
                Some(persistence.session_id.as_str())
            );
            assert!(context.as_ref().unwrap()["includedItems"].as_u64().unwrap() >= 2);
        }
        _ => unreachable!(),
    }
    assert!(matches!(
        &rows[marker_pos + 1].kind,
        agents_core::TimelineKind::UserMessage { text, .. } if text == "switch prompt"
    ));
}

#[tokio::test]
async fn provider_switch_same_provider_applies_settings_plain_prompt() {
    let (core, _dir, a, _b) = switch_core(
        MockClient::with_provider("mock-a"),
        MockClient::with_provider("mock-b"),
    )
    .await;
    let agent = create_mock_a(&core).await;
    core.run_agent(&agent.id, "first").await.unwrap();

    let receipt = core
        .queue_provider_switch(
            &agent.id,
            "mock-a",
            ProviderSwitchSettings {
                model: Some("mock-1".into()),
                mode_id: Some("default".into()),
                thinking_option_id: Some("high".into()),
            },
            "same prompt",
            ProviderSwitchBehavior::Direct,
        )
        .await
        .unwrap();
    assert!(!receipt.queued);
    assert!(receipt.result.unwrap().final_text.contains("same prompt"));
    // Plain prompt, no handoff, no marker, session kept.
    assert_eq!(a.prompts(), vec!["first", "same prompt"]);
    assert_eq!(a.created_configs().len(), 1);
    assert!(a.closed_sessions().is_empty());
    assert_eq!(a.modes_set.lock().unwrap().len(), 1);
    assert_eq!(a.models_set.lock().unwrap()[0].1.as_deref(), Some("mock-1"));
    // Thinking applied to the live session, not just stamped.
    assert_eq!(a.thinking_set.lock().unwrap()[0].1.as_deref(), Some("high"));
    let snapshot = core.snapshot(&agent.id).unwrap();
    assert_eq!(snapshot.record.provider, "mock-a");
    let config = snapshot.record.config.unwrap();
    assert_eq!(config.model.as_deref(), Some("mock-1"));
    assert_eq!(config.mode_id.as_deref(), Some("default"));
    assert_eq!(config.thinking_option_id.as_deref(), Some("high"));
    assert_eq!(snapshot.record.last_mode_id.as_deref(), Some("default"));
    let rows = core.fetch_timeline(&agent.id, 0, 200).await;
    assert!(!rows
        .iter()
        .any(|r| matches!(r.kind, agents_core::TimelineKind::ProviderSwitch { .. })));
}

#[tokio::test]
async fn provider_switch_unknown_target_held_still_on_current() {
    let (core, _dir, a, _b) = switch_core(
        MockClient::with_provider("mock-a"),
        MockClient::with_provider("mock-b"),
    )
    .await;
    let agent = create_mock_a(&core).await;
    core.run_agent(&agent.id, "first").await.unwrap();

    let err = core
        .queue_provider_switch(
            &agent.id,
            "no-such-provider",
            ProviderSwitchSettings::default(),
            "switch prompt",
            ProviderSwitchBehavior::Queue,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        agents_core::AgentsError::ProviderUnavailable(_)
    ));
    // Batch returned to the held queue; A untouched.
    let queued = core.queued_messages(&agent.id).await;
    assert_eq!(queued.len(), 1);
    assert_eq!(
        queued[0].provider_switch.as_ref().unwrap().target_provider,
        "no-such-provider"
    );
    assert_eq!(core.snapshot(&agent.id).unwrap().record.provider, "mock-a");
    assert_eq!(a.prompts(), vec!["first"]);
    assert!(a.closed_sessions().is_empty());
    // Held: a following message queues behind it and does not dispatch.
    core.send_message(
        &agent.id,
        "after",
        MessageSenderKind::Human,
        Some(ActiveTurnBehavior::Queue),
        None,
    )
    .await
    .unwrap();
    assert_eq!(core.queued_messages(&agent.id).await.len(), 2);
    assert_eq!(a.prompts(), vec!["first"]);
    let rows = core.fetch_timeline(&agent.id, 0, 200).await;
    assert!(!rows
        .iter()
        .any(|r| matches!(r.kind, agents_core::TimelineKind::ProviderSwitch { .. })));
}

#[tokio::test]
async fn provider_switch_typo_mode_refused_at_admission() {
    // Cross-provider typo mode for a registered target:
    // refused at admission with the creation taxonomy,
    // nothing queued, record/session untouched — instead of
    // landing on the target default while the record claims
    // the typo. A known mode still switches afterwards.
    let (core, _dir, a, b) = switch_core(
        MockClient::with_provider("mock-a"),
        MockClient::with_provider("mock-b"),
    )
    .await;
    let agent = create_mock_a(&core).await;
    core.run_agent(&agent.id, "first").await.unwrap();

    let err = core
        .queue_provider_switch(
            &agent.id,
            "mock-b",
            ProviderSwitchSettings {
                mode_id: Some("paln".into()),
                ..Default::default()
            },
            "switch typo",
            ProviderSwitchBehavior::Queue,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&err, agents_core::AgentsError::InvalidConfig(message)
            if message == "unknown mode 'paln' for provider 'mock-b' (known: default, plan)"),
        "{err:?}"
    );
    assert!(core.queued_messages(&agent.id).await.is_empty());
    assert_eq!(core.snapshot(&agent.id).unwrap().record.provider, "mock-a");
    assert_eq!(a.prompts(), vec!["first"]);
    assert!(a.closed_sessions().is_empty());
    assert!(b.created_configs().is_empty());

    let receipt = core
        .queue_provider_switch(
            &agent.id,
            "mock-b",
            ProviderSwitchSettings {
                mode_id: Some("plan".into()),
                ..Default::default()
            },
            "switch for real",
            ProviderSwitchBehavior::Queue,
        )
        .await
        .unwrap();
    assert!(!receipt.queued);
    let snapshot = core.snapshot(&agent.id).unwrap();
    assert_eq!(snapshot.record.provider, "mock-b");
    assert_eq!(snapshot.record.last_mode_id.as_deref(), Some("plan"));
}

#[tokio::test]
async fn provider_switch_create_failure_held_old_untouched() {
    let (core, _dir, a, b) = switch_core(
        MockClient::with_provider("mock-a"),
        MockClient::with_provider("mock-b").failing_create(),
    )
    .await;
    let agent = create_mock_a(&core).await;
    core.run_agent(&agent.id, "first").await.unwrap();

    let err = core
        .queue_provider_switch(
            &agent.id,
            "mock-b",
            ProviderSwitchSettings::default(),
            "switch prompt",
            ProviderSwitchBehavior::Queue,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("mock create_session failure"),
        "{err}"
    );
    assert_eq!(b.created_configs().len(), 1, "create was attempted");
    assert!(b.prompts().is_empty());
    assert_eq!(core.queued_messages(&agent.id).await.len(), 1);
    assert_eq!(core.snapshot(&agent.id).unwrap().record.provider, "mock-a");
    assert_eq!(a.prompts(), vec!["first"]);
    assert!(a.closed_sessions().is_empty());
}

#[tokio::test]
async fn provider_switch_unavailable_target_preflight_before_create() {
    let (core, _dir, a, b) = switch_core(
        MockClient::with_provider("mock-a"),
        MockClient::with_provider("mock-b").unavailable(),
    )
    .await;
    let agent = create_mock_a(&core).await;
    core.run_agent(&agent.id, "first").await.unwrap();

    let err = core
        .queue_provider_switch(
            &agent.id,
            "mock-b",
            ProviderSwitchSettings::default(),
            "switch prompt",
            ProviderSwitchBehavior::Direct,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        agents_core::AgentsError::ProviderUnavailable(_)
    ));
    assert!(b.created_configs().is_empty(), "preflight precedes create");
    assert_eq!(core.queued_messages(&agent.id).await.len(), 1);
    assert_eq!(core.snapshot(&agent.id).unwrap().record.provider, "mock-a");
    assert!(a.closed_sessions().is_empty());
}

#[tokio::test]
async fn provider_switch_direct_inserts_behind_current_provider_items() {
    let dir = tempfile::tempdir().unwrap();
    let core = AgentsCore::new(CoreConfig::new(dir.path().to_path_buf()));
    let a_client = MockClient::with_provider("mock-a").with_run_delay(Duration::from_millis(400));
    let b_client = MockClient::with_provider("mock-b");
    let c_client = MockClient::with_provider("mock-c");
    let (a, b, c) = (
        a_client.recorder(),
        b_client.recorder(),
        c_client.recorder(),
    );
    core.register_provider(Arc::new(a_client)).await;
    core.register_provider(Arc::new(b_client)).await;
    core.register_provider(Arc::new(c_client)).await;
    core.start().await.unwrap();
    let agent = create_mock_a(&core).await;

    let run_core = core.clone();
    let run_id = agent.id.clone();
    let run = tokio::spawn(async move { run_core.run_agent(&run_id, "initial").await });
    wait_for_prompt(&a, "initial").await;
    core.send_message(
        &agent.id,
        "ahead for A",
        MessageSenderKind::Human,
        Some(ActiveTurnBehavior::Queue),
        None,
    )
    .await
    .unwrap();
    core.queue_provider_switch(
        &agent.id,
        "mock-b",
        ProviderSwitchSettings::default(),
        "staged switch",
        ProviderSwitchBehavior::Queue,
    )
    .await
    .unwrap();
    core.send_message(
        &agent.id,
        "for B",
        MessageSenderKind::Human,
        Some(ActiveTurnBehavior::Queue),
        None,
    )
    .await
    .unwrap();
    // Direct switch to C jumps behind the A items, ahead of the
    // staged B switch and its following item.
    core.queue_provider_switch(
        &agent.id,
        "mock-c",
        ProviderSwitchSettings::default(),
        "direct switch",
        ProviderSwitchBehavior::Direct,
    )
    .await
    .unwrap();
    let order: Vec<String> = core
        .queued_messages(&agent.id)
        .await
        .iter()
        .map(|m| m.text.to_string())
        .collect();
    assert_eq!(
        order,
        vec!["ahead for A", "direct switch", "staged switch", "for B"]
    );
    run.await.unwrap().unwrap();

    assert_eq!(a.prompts(), vec!["initial", "ahead for A"]);
    assert_eq!(c.prompts().len(), 1);
    assert!(c.prompts()[0].contains("direct switch"));
    assert_eq!(b.prompts().len(), 2);
    assert!(b.prompts()[0].contains("staged switch"));
    assert!(b.prompts()[0].contains("[Switched provider: mock-a -> mock-c]"));
    assert_eq!(b.prompts()[1], "for B");
    assert_eq!(core.snapshot(&agent.id).unwrap().record.provider, "mock-b");
    let rows = core.fetch_timeline(&agent.id, 0, 200).await;
    let markers: Vec<(String, String)> = rows
        .iter()
        .filter_map(|r| match &r.kind {
            agents_core::TimelineKind::ProviderSwitch {
                from_provider,
                to_provider,
                ..
            } => Some((from_provider.clone(), to_provider.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        markers,
        vec![
            ("mock-a".to_string(), "mock-c".to_string()),
            ("mock-c".to_string(), "mock-b".to_string()),
        ]
    );
}

#[tokio::test]
async fn provider_switch_promote_preflights_then_interrupts_and_dispatches() {
    let (core, _dir, a, b) = switch_core(
        MockClient::with_provider("mock-a").with_run_delay(Duration::from_millis(600)),
        MockClient::with_provider("mock-b"),
    )
    .await;
    let agent = create_mock_a(&core).await;
    let run_core = core.clone();
    let run_id = agent.id.clone();
    let run = tokio::spawn(async move { run_core.run_agent(&run_id, "long task").await });
    wait_for_prompt(&a, "long task").await;
    let receipt = core
        .queue_provider_switch(
            &agent.id,
            "mock-b",
            ProviderSwitchSettings::default(),
            "promoted switch",
            ProviderSwitchBehavior::Queue,
        )
        .await
        .unwrap();
    assert!(receipt.queued);
    // Promoting an unknown switch message fails without cutting.
    assert!(core
        .promote_provider_switch(&agent.id, "missing")
        .await
        .is_err());
    let promoted = core
        .promote_provider_switch(&agent.id, &receipt.message_id)
        .await
        .unwrap();
    assert!(!promoted.queued);
    run.await.unwrap().unwrap();
    assert_eq!(a.prompts(), vec!["long task"]);
    assert_eq!(b.prompts().len(), 1);
    assert!(b.prompts()[0].contains("promoted switch"));
    assert_eq!(core.snapshot(&agent.id).unwrap().record.provider, "mock-b");
    assert!(core.queued_messages(&agent.id).await.is_empty());
}

#[tokio::test]
async fn rewind_mock_records_target_and_unknown_message_errors() {
    let dir = tempfile::tempdir().unwrap();
    let core = AgentsCore::new(CoreConfig::new(dir.path().to_path_buf()));
    let mock = MockClient::new();
    let recorder = mock.recorder();
    core.register_provider(Arc::new(mock)).await;
    core.start().await.unwrap();
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    core.run_agent(&agent.id, "first").await.unwrap();
    core.run_agent(&agent.id, "second").await.unwrap();
    let rows = core.fetch_timeline(&agent.id, 0, 200).await;
    assert_eq!(rows.len(), 4);
    let user_ids: Vec<String> = rows
        .iter()
        .filter_map(|r| match &r.kind {
            agents_core::TimelineKind::UserMessage { message_id, .. } => Some(message_id.clone()),
            _ => None,
        })
        .collect();
    let assistant_id = rows
        .iter()
        .find_map(|r| match &r.kind {
            agents_core::TimelineKind::AssistantMessage { message_id, .. } => {
                Some(message_id.clone())
            }
            _ => None,
        })
        .unwrap();

    // Unknown and non-user ids are typed errors, never Ok(0),
    // and retire nothing.
    for bad in ["no-such-message", assistant_id.as_str()] {
        let err = core.rewind_agent(&agent.id, bad).await.unwrap_err();
        assert!(
            matches!(err, agents_core::AgentsError::RewindMessageNotFound { .. }),
            "{err}"
        );
    }
    assert_eq!(core.fetch_timeline(&agent.id, 0, 200).await.len(), 4);
    assert!(recorder.rewinds().is_empty());

    // Rewind to before "second": provider sees text+ordinal,
    // the second turn's rows retire, the first turn stays.
    let mut events = core.subscribe();
    assert_eq!(core.rewind_agent(&agent.id, &user_ids[1]).await.unwrap(), 2);
    let rewinds = recorder.rewinds();
    assert_eq!(rewinds.len(), 1);
    assert_eq!(rewinds[0].message_id, user_ids[1]);
    assert_eq!(rewinds[0].text, "second");
    assert_eq!(rewinds[0].ordinal, Some(1));
    let remaining = core.fetch_timeline(&agent.id, 0, 200).await;
    assert_eq!(remaining.len(), 2);
    let mut saw_retirement = false;
    while let Ok(ev) = events.try_recv() {
        if matches!(ev, CoreEvent::TimelineRetirement { .. }) {
            saw_retirement = true;
        }
    }
    assert!(saw_retirement, "retirement published");
}

#[tokio::test]
async fn rewind_capability_gate_open_for_codex() {
    // Codex advertises supportsRewindConversation: true since
    // thread/fork { beforeTurnId } was wired and proven real
    // (2026-12-13); the gate passes and the unknown-message
    // check fires before any session spawn.
    let dir = tempfile::tempdir().unwrap();
    let core = AgentsCore::new(CoreConfig::new(dir.path().to_path_buf()));
    core.register_provider(Arc::new(agents_providers::CodexClient::new()))
        .await;
    core.start().await.unwrap();
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let err = core
        .rewind_agent(&agent.id, "any-message")
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            agents_core::AgentsError::RewindMessageNotFound { ref message_id } if message_id == "any-message"
        ),
        "{err}"
    );
    // Unknown agent is its own typed error.
    let err = core.rewind_agent("no-agent", "any").await.unwrap_err();
    assert!(
        matches!(err, agents_core::AgentsError::AgentNotFound(_)),
        "{err}"
    );
}

#[tokio::test]
async fn rewind_interrupts_running_turn_and_queue_not_held() {
    let dir = tempfile::tempdir().unwrap();
    let core = AgentsCore::new(CoreConfig::new(dir.path().to_path_buf()));
    let mock = MockClient::new().with_run_delay(std::time::Duration::from_millis(600));
    let recorder = mock.recorder();
    core.register_provider(Arc::new(mock)).await;
    core.start().await.unwrap();
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    core.run_agent(&agent.id, "first").await.unwrap();
    let first_user = core
        .fetch_timeline(&agent.id, 0, 200)
        .await
        .iter()
        .find_map(|r| match &r.kind {
            agents_core::TimelineKind::UserMessage { message_id, .. } => Some(message_id.clone()),
            _ => None,
        })
        .unwrap();

    // Second turn runs; a queued follow-up waits behind it.
    let run_core = core.clone();
    let run_id = agent.id.clone();
    let run = tokio::spawn(async move { run_core.run_agent(&run_id, "second").await });
    for _ in 0..200 {
        if recorder.prompts().iter().any(|p| p == "second") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    core.send_message(
        &agent.id,
        "queued follow-up",
        MessageSenderKind::Human,
        Some(ActiveTurnBehavior::Queue),
        None,
    )
    .await
    .unwrap();

    // Rewind interrupts the running turn, cuts before "first",
    // and does not leave the queue held: the follow-up dispatches
    // on the next drain instead of waiting for a reopen prompt.
    let retired = core.rewind_agent(&agent.id, &first_user).await.unwrap();
    assert!(retired >= 2, "retired {retired}");
    let _ = run.await.unwrap();
    assert_eq!(core.fetch_timeline(&agent.id, 0, 200).await.len(), 0);
    assert_eq!(core.queued_messages(&agent.id).await.len(), 1);
    core.run_agent(&agent.id, "third").await.unwrap();
    assert!(
        recorder.prompts().iter().any(|p| p == "queued follow-up"),
        "queue was not held: {:?}",
        recorder.prompts()
    );
    assert!(core.queued_messages(&agent.id).await.is_empty());
}

#[tokio::test]
async fn workspace_archive_undo_lane_latest_intent_wins() {
    let (core, _dir) = started_core().await;
    let project = core.create_project("/tmp").await.unwrap();
    let ws = core
        .create_workspace(
            &project.project_id,
            "/tmp".into(),
            agents_core::WorkspaceKind::LocalCheckout,
        )
        .await
        .unwrap();
    // Archive then undo concurrently: whichever interleaving, the
    // undo (latest intent) must not be silently lost.
    let (archive, undo) = tokio::join!(core.archive_workspace(&ws.workspace_id), async {
        tokio::task::yield_now().await;
        core.restore_workspace(&ws.workspace_id).await
    });
    let _ = archive; // Ok, or Canceled when the undo aborted it.
    undo.unwrap();
    assert_eq!(
        core.list_workspaces(false).await.len(),
        1,
        "workspace active after undo"
    );
    // Archive again then archive (join/idempotent), then restore.
    core.archive_workspace(&ws.workspace_id).await.unwrap();
    core.archive_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(core.list_workspaces(false).await.len(), 0);
    core.restore_workspace(&ws.workspace_id).await.unwrap();
    assert_eq!(core.list_workspaces(false).await.len(), 1);
}

#[tokio::test]
async fn fork_agent_copies_timeline_without_parent_stamp() {
    let (core, _dir) = started_core().await;
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    core.run_agent(&agent.id, "remember alpha").await.unwrap();
    let forked = core
        .fork_agent(&agent.id, Some("fork title".into()))
        .await
        .unwrap();
    assert_ne!(forked.id, agent.id);
    assert_eq!(forked.title.as_deref(), Some("fork title"));
    assert!(!forked.labels.contains_key("paseo.parent-agent-id"));
    assert!(forked.persistence.is_some());
    let rows = core.fetch_timeline(&forked.id, 0, 200).await;
    assert!(rows.len() >= 2, "fork timeline copied: {}", rows.len());
    // Source untouched and still runnable.
    core.run_agent(&agent.id, "still here").await.unwrap();
}
