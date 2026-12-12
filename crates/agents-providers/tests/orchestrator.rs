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
            cwd: "/tmp/work".into(),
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
                cwd: "/tmp/work".into(),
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
            cwd: "/tmp/work".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Same-workspace child: archived with the parent.
    let child = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp/work".into(),
            workspace_id: parent.workspace_id.clone(),
            parent_agent_id: Some(parent.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    // Cross-workspace child: detached instead of archived.
    let other = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp/other".into(),
            workspace_id: Some("wks_other".into()),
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
async fn send_message_queues_then_dispatches() {
    let (core, _dir) = started_core().await;
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp/work".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    core.send_message(
        &agent.id,
        "first prompt",
        MessageSenderKind::Human,
        Some(ActiveTurnBehavior::Queue),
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
            cwd: "/tmp/work".into(),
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
    let project = core.create_project("/tmp/work").await.unwrap();
    let ws = core
        .create_workspace(
            &project.project_id,
            "/tmp/work".into(),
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
                cwd: "/tmp/work".into(),
                model: None,
                mode_id: None,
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
            cwd: "/tmp/work".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let result = core.run_agent(&agent.id, "Say hello").await.unwrap();
    // The run result's mirror carries the SQLite-assigned sequences.
    assert_eq!(
        result.timeline.iter().map(|r| r.seq).collect::<Vec<_>>(),
        vec![1, 2]
    );

    // The durable write went to paseo.db; no JSONL file was created.
    let db = home.join("paseo.db");
    assert!(db.exists(), "paseo.db exists after start");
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

    // Rewind retires durably in SQLite, not just in memory.
    assert_eq!(core.rewind_agent(&agent.id, "mock-msg-1").await.unwrap(), 1);
    assert_eq!(core.fetch_timeline(&agent.id, 0, 200).await.len(), 1);
    let rows = store.read_rows(&agent.id).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["item"]["type"], "user_message");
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
                cwd: "/tmp/work".into(),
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
    std::fs::remove_file(home.join("paseo.db")).unwrap();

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

    let store = agents_store::SqliteStore::open(&home.join("paseo.db")).unwrap();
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
                cwd: "/tmp/work".into(),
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

    let core = AgentsCore::new(CoreConfig::new(home.clone()));
    core.register_provider(Arc::new(MockClient::new())).await;
    core.start().await.unwrap();
    // Recovery runs async; poll for the resume turn to settle.
    let mut resumed = false;
    for _ in 0..100 {
        let rows = core.fetch_timeline(&agent_id, 0, 200).await;
        if rows.iter().any(|r| {
            matches!(&r.kind, agents_core::TimelineKind::UserMessage { text, .. } if text.contains("daemon restarted"))
        }) {
            resumed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(resumed, "resume prompt was not resent after restart");
    core.stop().await.unwrap();
}
