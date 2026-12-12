//! Native contract tests for the next pure batch:
//! legacy-rewind-epoch, legacy-usage-icons, git-process-policy.

use paseo_core_protocol::git_process_policy::resolve_git_process_policy;
use paseo_core_protocol::legacy_rewind_epoch::{legacy_wire_epoch, read_legacy_wire_cursor};
use paseo_core_protocol::legacy_usage_icons::legacy_usage_icon;
use serde_json::{json, Value};

#[test]
fn legacy_rewind_epoch_vectors() {
    assert_eq!(legacy_wire_epoch("abc", 0), "abc");
    assert_eq!(legacy_wire_epoch("abc", 2), "abc.r2");
    assert_eq!(
        read_legacy_wire_cursor("abc", 7),
        json!({"epoch":"abc","seq":7,"retirementCount":0})
    );
    assert_eq!(
        read_legacy_wire_cursor("abc.r3", 7),
        json!({"epoch":"abc","seq":7,"retirementCount":3})
    );
    assert_eq!(
        read_legacy_wire_cursor("abc.r0", 7),
        json!({"epoch":"abc.r0","seq":7,"retirementCount":0})
    );
}

#[test]
fn legacy_usage_icons_known_and_unknown() {
    assert!(legacy_usage_icon("claude").unwrap().contains("<svg"));
    assert!(legacy_usage_icon("codex").unwrap().contains("viewBox"));
    assert!(legacy_usage_icon("missing").is_none());
}

#[test]
fn git_process_policy_resolution() {
    assert_eq!(
        resolve_git_process_policy(None, None, None, None, None),
        json!({"maxProcessesPerSecond":64,"maxProcessConcurrency":8})
    );
    assert_eq!(
        resolve_git_process_policy(Some("10"), Some("2"), Some("9"), Some(1), Some(1)),
        json!({"maxProcessesPerSecond":10,"maxProcessConcurrency":2})
    );
    assert_eq!(
        resolve_git_process_policy(None, None, Some("9"), Some(1), Some(1)),
        json!({"maxProcessesPerSecond":1,"maxProcessConcurrency":9})
    );
    assert_eq!(
        resolve_git_process_policy(Some("0"), Some("-1"), Some("bad"), Some(3), Some(4)),
        json!({"maxProcessesPerSecond":3,"maxProcessConcurrency":4})
    );
}

use paseo_core_protocol::daemon_client_relay_utils::{
    describe_endpoint_security_close, PROTECTED_HANDSHAKE_FAILED_CLOSE_CODE,
};

#[test]
fn endpoint_security_close_message() {
    assert_eq!(PROTECTED_HANDSHAKE_FAILED_CLOSE_CODE, 4002);
    assert_eq!(
        describe_endpoint_security_close(Some(4002), Some("bad")).as_deref(),
        Some("Endpoint security handshake failed: bad")
    );
    assert_eq!(
        describe_endpoint_security_close(Some(4002), Some("")).as_deref(),
        Some("Endpoint security handshake failed: protected mode unavailable")
    );
    assert_eq!(
        describe_endpoint_security_close(Some(1012), Some("x")),
        None
    );
    assert_eq!(describe_endpoint_security_close(None, None), None);
}

use paseo_core_protocol::hub_origin::normalize_hub_origin;

#[test]
fn hub_origin_normalization() {
    assert_eq!(
        normalize_hub_origin("http://localhost:3000").as_deref(),
        Ok("http://localhost:3000")
    );
    assert_eq!(
        normalize_hub_origin("http://127.0.0.1:3000").as_deref(),
        Ok("http://127.0.0.1:3000")
    );
    assert_eq!(
        normalize_hub_origin("http://[::1]:3000").as_deref(),
        Ok("http://[::1]:3000")
    );
    assert!(normalize_hub_origin("http://hub.example.com").is_err());
    assert!(normalize_hub_origin("https://hub.example.com/path").is_err());
    assert!(normalize_hub_origin("ftp://hub.example.com").is_err());
}

use paseo_core_protocol::agent_hook_state::{
    codex_hook_activity_state, opencode_hook_activity_state,
};
use paseo_core_protocol::cli_project_row::to_project_row;

#[test]
fn agent_hook_state_maps() {
    assert_eq!(
        opencode_hook_activity_state("session.status.busy"),
        Some("running")
    );
    assert_eq!(
        opencode_hook_activity_state("session.status.idle"),
        Some("idle")
    );
    assert_eq!(
        opencode_hook_activity_state("permission.asked"),
        Some("needs-input")
    );
    assert_eq!(opencode_hook_activity_state("nope"), None);
    assert_eq!(
        codex_hook_activity_state("UserPromptSubmit"),
        Some("running")
    );
    assert_eq!(
        codex_hook_activity_state("PermissionRequest"),
        Some("needs-input")
    );
    assert_eq!(codex_hook_activity_state("Stop"), Some("idle"));
    assert_eq!(codex_hook_activity_state("Other"), None);
}

#[test]
fn to_project_row_maps_fields() {
    assert_eq!(
        to_project_row(&json!({
            "projectId":"p1","projectDisplayName":"Name","projectKind":"git","projectRootPath":"/repo"
        })),
        json!({"projectId":"p1","name":"Name","kind":"git","path":"/repo"})
    );
}

use paseo_core_protocol::agent_message_submitted::find_submitted;

#[test]
fn find_submitted_matches_projection_and_fallback() {
    let history = vec![
        json!({"type":"user_message","clientMessageId":"c1","messageId":"m1","text":"hi"}),
        json!({"type":"tool_call","callId":"paseo-agent-message:c2","name":"x"}),
    ];
    let candidates = vec![
        json!({"id":"c1","text":"hi","source":null}),
        json!({"id":"c2","text":"x","source":{"kind":"agent-message"}}),
        json!({"id":"c3","text":"no","source":null}),
    ];
    assert_eq!(
        find_submitted(&history, &candidates),
        vec!["c1".to_string(), "c2".to_string()]
    );

    let history = vec![json!({"type":"user_message","text":" hello "})];
    let candidates = vec![json!({"id":"only","text":"hello","source":null})];
    assert_eq!(
        find_submitted(&history, &candidates),
        vec!["only".to_string()]
    );
}

use paseo_core_protocol::plugin_overview::plugin_overview_url;

#[test]
fn plugin_overview_url_validation() {
    assert_eq!(plugin_overview_url(None), None);
    assert_eq!(plugin_overview_url(Some("")), None);
    assert_eq!(plugin_overview_url(Some("./docs")), None);
    assert_eq!(plugin_overview_url(Some("http://example.com")), None);
    assert_eq!(plugin_overview_url(Some("https://")), None);
    assert_eq!(
        plugin_overview_url(Some("https://paseo.sh@evil.example")),
        None
    );
    assert_eq!(
        plugin_overview_url(Some("https://example.com/path?q=a&b=c#section")).as_deref(),
        Some("https://example.com/path?q=a&b=c#section")
    );
}

use paseo_core_protocol::tools_config::{
    normalize_daemon_tool_groups, resolve_daemon_tools_from_config_options,
    resolve_daemon_tools_from_mutable_config,
};

#[test]
fn tools_config_resolution() {
    assert_eq!(
        normalize_daemon_tool_groups(None),
        json!({"orchestration": true, "schedules": true, "changeRequests": true})
    );
    assert_eq!(
        normalize_daemon_tool_groups(Some(&json!({"schedules": false}))),
        json!({"orchestration": true, "schedules": false, "changeRequests": true})
    );
    assert_eq!(
        resolve_daemon_tools_from_mutable_config(
            &json!({"mcp":{"enabled":true,"injectIntoAgents":false}})
        ),
        json!({"enabled": false, "groups": {"orchestration": true, "schedules": true, "changeRequests": true}})
    );
    assert_eq!(
        resolve_daemon_tools_from_config_options(
            &json!({"tools":{"enabled":true,"groups":{"orchestration":false}},"mcpEnabled":false,"mcpInjectIntoAgents":false})
        ),
        json!({"enabled": true, "groups": {"orchestration": false, "schedules": true, "changeRequests": true}})
    );
}

use paseo_core_protocol::workspace_registry_model::{
    checkout_from_persisted_workspace_placement, checkout_lite_from_git_snapshot,
    derive_project_kind, derive_workspace_display_name, derive_workspace_kind,
    initial_workspace_placement, reconcile_workspace_placement,
};

#[test]
fn workspace_registry_model_kinds() {
    assert_eq!(derive_project_kind(&json!({"isGit": true})), "git");
    assert_eq!(derive_project_kind(&json!({"isGit": false})), "non_git");
    assert_eq!(
        derive_workspace_kind(&json!({"isGit": false, "mainRepoRoot": "/repo"})),
        "directory"
    );
    assert_eq!(
        derive_workspace_kind(&json!({"isGit": true, "mainRepoRoot": "/tmp/repo"})),
        "worktree"
    );
    assert_eq!(
        derive_workspace_kind(&json!({"isGit": true, "mainRepoRoot": null})),
        "local_checkout"
    );
}

#[test]
fn workspace_registry_model_display_name() {
    assert_eq!(
        derive_workspace_display_name("/repo", &json!({"currentBranch": " main "})),
        "main"
    );
    assert_eq!(
        derive_workspace_display_name("/repo", &json!({"currentBranch": "HEAD"})),
        "repo"
    );
    assert_eq!(
        derive_workspace_display_name("/repo", &json!({"currentBranch": null})),
        "repo"
    );
    assert_eq!(
        derive_workspace_display_name("C:\\work\\repo", &json!({"currentBranch": null})),
        "repo"
    );
    assert_eq!(
        derive_workspace_display_name("/", &json!({"currentBranch": null})),
        "/"
    );
}

#[test]
fn workspace_registry_model_initial_placement() {
    assert_eq!(
        initial_workspace_placement(&json!({
            "source": "checkout",
            "cwd": "/repo",
            "checkout": {
                "cwd": "/repo", "isGit": true, "currentBranch": " main ",
                "remoteUrl": null, "worktreeRoot": "/repo",
                "isPaseoOwnedWorktree": false, "mainRepoRoot": null,
            },
        })),
        json!({
            "cwd": "/repo", "kind": "local_checkout", "displayName": "main",
            "branch": "main", "worktreeRoot": "/repo", "baseBranch": null,
            "isPaseoOwnedWorktree": false, "mainRepoRoot": null,
        })
    );
    assert_eq!(
        initial_workspace_placement(&json!({
            "source": "created_worktree",
            "cwd": "/repo-feature/app",
            "worktreeRoot": "/repo-feature",
            "branch": "feature/placement",
            "baseBranch": "main",
            "mainRepoRoot": "/repo",
        })),
        json!({
            "cwd": "/repo-feature/app", "kind": "worktree",
            "displayName": "feature/placement", "branch": "feature/placement",
            "worktreeRoot": "/repo-feature", "baseBranch": "main",
            "isPaseoOwnedWorktree": true, "mainRepoRoot": "/repo",
        })
    );
    // created_worktree with null branch falls back to cwd for the display name.
    let placement = initial_workspace_placement(&json!({
        "source": "created_worktree",
        "cwd": "/repo-feature/app",
        "worktreeRoot": "/repo-feature",
        "branch": null,
        "baseBranch": null,
        "mainRepoRoot": "/repo",
    }));
    assert_eq!(placement["displayName"], json!("/repo-feature/app"));
    assert_eq!(placement["branch"], Value::Null);
}

#[test]
fn workspace_registry_model_reconcile() {
    let workspace = json!({
        "workspaceId": "workspace-one", "projectId": "project-one",
        "cwd": "/repo-feature", "kind": "worktree",
        "displayName": "Keep this name", "branch": "old-branch",
        "worktreeRoot": "/old-root", "baseBranch": "release",
        "isPaseoOwnedWorktree": true, "mainRepoRoot": "/repo",
        "createdAt": "2026-03-01T00:00:00.000Z", "updatedAt": "2026-03-01T00:00:00.000Z",
    });
    assert_eq!(
        reconcile_workspace_placement(&workspace, None, "2026-03-02T00:00:00.000Z"),
        None
    );
    let update = reconcile_workspace_placement(
        &workspace,
        Some(&json!({
            "cwd": "/repo-feature", "isGit": true, "currentBranch": "renamed-branch",
            "remoteUrl": null, "worktreeRoot": "/repo-feature",
            "isPaseoOwnedWorktree": false, "mainRepoRoot": "/repo",
        })),
        "2026-03-02T00:00:00.000Z",
    )
    .expect("update");
    assert_eq!(
        update["fields"],
        json!({"branch": "renamed-branch", "worktreeRoot": "/repo-feature", "isPaseoOwnedWorktree": false})
    );
    assert_eq!(update["workspace"]["displayName"], json!("Keep this name"));
    assert_eq!(update["workspace"]["baseBranch"], json!("release"));
    assert_eq!(update["workspace"]["branch"], json!("renamed-branch"));
    assert_eq!(
        update["workspace"]["updatedAt"],
        json!("2026-03-02T00:00:00.000Z")
    );
}

#[test]
fn workspace_registry_model_checkout_projection() {
    let workspace = json!({
        "cwd": "/repo-feature/app", "kind": "worktree", "displayName": "feature",
        "branch": "feature", "worktreeRoot": "/repo-feature", "baseBranch": null,
        "isPaseoOwnedWorktree": true, "mainRepoRoot": "/repo",
    });
    assert_eq!(
        checkout_from_persisted_workspace_placement(&workspace, None, None),
        json!({
            "cwd": "/repo-feature/app", "isGit": true, "currentBranch": "feature",
            "remoteUrl": null, "worktreeRoot": "/repo-feature",
            "isPaseoOwnedWorktree": true, "mainRepoRoot": "/repo",
        })
    );
    assert_eq!(
        checkout_lite_from_git_snapshot(
            "/repo",
            &json!({"isGit": false, "currentBranch": null, "remoteUrl": null, "repoRoot": null, "isPaseoOwnedWorktree": false, "mainRepoRoot": null}),
        ),
        json!({
            "cwd": "/repo", "isGit": false, "currentBranch": null, "remoteUrl": null,
            "worktreeRoot": null, "isPaseoOwnedWorktree": false, "mainRepoRoot": null,
        })
    );
    assert_eq!(
        checkout_lite_from_git_snapshot(
            "/repo-feature",
            &json!({"isGit": true, "currentBranch": "feature", "remoteUrl": null, "repoRoot": "/repo-feature", "isPaseoOwnedWorktree": false, "mainRepoRoot": "/repo"}),
        )["isPaseoOwnedWorktree"],
        json!(false)
    );
}

use paseo_core_protocol::scan_slice::{should_yield_step, ScanSliceBudget};

#[test]
fn scan_slice_stride_and_expiry() {
    // Below stride: never yields, counter advances.
    assert_eq!(should_yield_step(0.0, 0, 100.0), (false, 1));
    assert_eq!(should_yield_step(0.0, 254, 100.0), (false, 255));
    // Stride boundary: resets counter; expired only once budget (8ms) elapsed.
    assert_eq!(should_yield_step(0.0, 255, 7.9), (false, 0));
    assert_eq!(should_yield_step(0.0, 255, 8.0), (true, 0));
    let budget = ScanSliceBudget::new(100.0);
    assert!(!budget.is_expired(107.9));
    assert!(budget.is_expired(108.0));
}

use paseo_core_protocol::terminal_size_ownership::terminal_size_decision;

#[test]
fn terminal_size_decision_matrix() {
    // claim accepts, claims ownership, resizes on mismatch.
    assert_eq!(
        terminal_size_decision(None, false, 10, 20, 12, 20),
        (true, true, true)
    );
    assert_eq!(
        terminal_size_decision(Some("claim"), false, 10, 20, 10, 20),
        (true, true, false)
    );
    // update requires ownership; rejected update never resizes.
    assert_eq!(
        terminal_size_decision(Some("update"), false, 10, 20, 12, 20),
        (false, false, false)
    );
    assert_eq!(
        terminal_size_decision(Some("update"), true, 10, 20, 12, 24),
        (true, false, true)
    );
    assert_eq!(
        terminal_size_decision(Some("update"), true, 10, 20, 10, 20),
        (true, false, false)
    );
}

use paseo_core_protocol::repository_directory::resolve_repository_directory;

#[test]
fn repository_directory_instance_resolves_endpoint_passthrough() {
    assert_eq!(resolve_repository_directory("/a/b", false), "/a/b");
    assert_eq!(
        resolve_repository_directory("/a/../a/b", false),
        "/a/../a/b"
    );
    assert_eq!(resolve_repository_directory("/a/../a/b", true), "/a/b");
    assert_eq!(resolve_repository_directory("/a//b/", true), "/a/b");
    assert_eq!(resolve_repository_directory("/", true), "/");
}

use paseo_core_protocol::host_transport_budget::HostTransportBudget;
use paseo_core_protocol::sha256::sha256_hex;
use paseo_core_protocol::terminal_palette::{resolve_terminal_palette, terminal_palettes_equal};
use paseo_core_protocol::terminal_palette_ownership::terminal_palette_decision;
use paseo_core_protocol::workspace_git_metadata::{
    derive_project_service_slug, derive_project_slug, parse_github_repo_name_from_remote,
};

#[test]
fn host_transport_budget_accounting() {
    let mut budget = HostTransportBudget::new(100);
    assert_eq!(budget.buffered_bytes(), 0);
    assert!(budget.assert_capacity(100).is_ok());
    assert_eq!(
        budget.assert_capacity(101),
        Err("Connected host buffer limit reached")
    );
    let id = budget.reserve(60).expect("reserve");
    assert_eq!(budget.buffered_bytes(), 60);
    assert!(budget.assert_capacity(40).is_ok());
    assert!(budget.assert_capacity(41).is_err());
    assert!(budget.reserve(41).is_err());
    budget.release(id);
    assert_eq!(budget.buffered_bytes(), 0);
    // Release is idempotent, mirroring the TS closure flag.
    budget.release(id);
    assert_eq!(budget.buffered_bytes(), 0);
}

#[test]
fn sha256_known_vectors() {
    assert_eq!(
        sha256_hex(b""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        sha256_hex(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
    );
}

#[test]
fn workspace_git_metadata_slugs() {
    assert_eq!(
        parse_github_repo_name_from_remote("https://github.com/anthropics/claude-code.git")
            .as_deref(),
        Some("claude-code")
    );
    assert_eq!(
        parse_github_repo_name_from_remote("git@gitlab.com:anthropics/claude-code.git"),
        None
    );
    assert_eq!(
        derive_project_slug(
            "/x/My Local Repo",
            Some("git@gitlab.com:acme/claude-code.git")
        ),
        "my-local-repo"
    );
    assert_eq!(
        derive_project_slug(
            "/fallback",
            Some("https://github.com/acme/repo.with.dots.git")
        ),
        "repo-with-dots"
    );
    assert_eq!(derive_project_slug("/x/!!!", None), "untitled");
    assert_eq!(derive_project_slug("/", None), "untitled");
    let service = derive_project_service_slug("project-one", "/repo");
    assert!(service.starts_with("repo-"), "slug: {service}");
    assert_eq!(service.len(), "repo-".len() + 8);
    assert_eq!(&service["repo-".len()..], &sha256_hex(b"project-one")[..8]);
}

#[test]
fn terminal_palette_resolution() {
    let defaults = resolve_terminal_palette(None);
    assert_eq!(defaults["oscResponses"]["10"], json!("rgb:e6e6/e6e6/e6e6"));
    assert_eq!(defaults["oscResponses"]["11"], json!("rgb:0b0b/0b0b/0b0b"));
    assert_eq!(defaults["colorScheme"], json!("dark"));
    assert_eq!(defaults["colorFgBg"], json!("15;0"));

    let light = resolve_terminal_palette(Some(&json!({
        "foreground": "#1a1a1e", "background": "#ffffff", "cursor": "#1a1a1e",
    })));
    assert_eq!(light["oscResponses"]["10"], json!("rgb:1a1a/1a1a/1e1e"));
    assert_eq!(light["oscResponses"]["11"], json!("rgb:ffff/ffff/ffff"));
    assert_eq!(light["colorScheme"], json!("light"));

    let translucent = resolve_terminal_palette(Some(&json!({
        "foreground": "#33669980", "background": "#112233cc", "cursor": "#abcdef40",
    })));
    assert_eq!(
        translucent["oscResponses"]["10"],
        json!("rgb:2222/4242/6262")
    );
    assert_eq!(
        translucent["oscResponses"]["11"],
        json!("rgb:1010/1d1d/2b2b")
    );
    assert_eq!(
        translucent["oscResponses"]["12"],
        json!("rgb:3737/4949/5c5c")
    );

    let shorthand = resolve_terminal_palette(Some(&json!({
        "foreground": "#123", "background": "#fff", "cursor": "#f008",
    })));
    assert_eq!(shorthand["oscResponses"]["10"], json!("rgb:1111/2222/3333"));
    assert_eq!(shorthand["oscResponses"]["12"], json!("rgb:ffff/7777/7777"));

    let a = resolve_terminal_palette(Some(
        &json!({"foreground": "#1a1a1e", "background": "#fff"}),
    ));
    let b = resolve_terminal_palette(Some(&json!({
        "foreground": "#1A1A1E", "background": "#ffffff", "cursor": "#1a1a1e",
    })));
    assert!(terminal_palettes_equal(&a, &b));
    assert!(!terminal_palettes_equal(&a, &defaults));
}

#[test]
fn terminal_palette_ownership_decision() {
    let current = json!({"foreground": "#111111", "background": "#222222"});
    let same = json!({"foreground": "#111111", "background": "#222222"});
    let different = json!({"foreground": "#eeeeee", "background": "#222222"});
    assert_eq!(
        terminal_palette_decision(None, false, Some(&current), &different),
        (true, true, true)
    );
    assert_eq!(
        terminal_palette_decision(Some("update"), false, Some(&current), &different),
        (false, false, false)
    );
    assert_eq!(
        terminal_palette_decision(Some("update"), true, Some(&current), &same),
        (true, false, false)
    );
}

use paseo_core_protocol::diff_batches::pack_body_batches;
use paseo_core_protocol::diff_frame::{decode_diff_frame, encode_diff_frame};
use paseo_core_protocol::timeline_prompt_index::build_timeline_prompt_index;

#[test]
fn diff_frame_roundtrip_and_errors() {
    let bodies = json!({
        "opcode": 0x41, "slot": 2, "revision": 7,
        "files": [{
            "path": "src/a.ts",
            "hunks": [{
                "oldStart": 1, "oldCount": 2, "newStart": 1, "newCount": 3,
                "lines": [
                    {"type": "context", "content": "same"},
                    {"type": "add", "content": "hello", "runs": [{"style": "keyword", "length": 5}]},
                ],
            }],
        }],
    });
    let bytes = encode_diff_frame(&bodies).expect("encode");
    assert_eq!(bytes[0], 0x41);
    assert_eq!(decode_diff_frame(&bytes).expect("decode"), bodies);

    let begin = json!({
        "opcode": 0x40, "slot": 0, "revision": 1, "baseRevision": 0,
        "baseSha": "aaa", "headSha": "bbb", "mergeBaseSha": "",
        "entries": [{
            "path": "a.ts", "oldPath": null, "change": "modified", "content": "text",
            "additions": 3, "deletions": 1, "body": true,
        }],
    });
    assert_eq!(
        decode_diff_frame(&encode_diff_frame(&begin).expect("enc")).expect("dec"),
        begin
    );

    let end = json!({
        "opcode": 0x42, "slot": 1, "revision": 9,
        "diffTooLarge": true, "omitted": ["big.ts"],
        "error": {"code": "UNKNOWN", "message": "boom"},
    });
    assert_eq!(
        decode_diff_frame(&encode_diff_frame(&end).expect("enc")).expect("dec"),
        end
    );

    // Binary entry with a body is rejected.
    let bad = json!({
        "opcode": 0x40, "slot": 0, "revision": 1, "baseRevision": 0,
        "baseSha": "", "headSha": "", "mergeBaseSha": "",
        "entries": [{
            "path": "a.bin", "oldPath": null, "change": "added", "content": "binary",
            "additions": 0, "deletions": 0, "body": true,
        }],
    });
    assert_eq!(
        encode_diff_frame(&bad),
        Err("Binary entry has a body".to_string())
    );
    assert_eq!(
        decode_diff_frame(&[0x41]),
        Err("Truncated diff frame".to_string())
    );
    assert_eq!(
        decode_diff_frame(&[0x99, 0, 1, 0]),
        Err("Unknown diff opcode".to_string())
    );
}

#[test]
fn diff_batches_flush_rules() {
    // 256 KiB limit: flush before overflow, and at/after reaching it.
    let limit = 256 * 1024;
    assert_eq!(pack_body_batches(0, &[]), Vec::<Vec<i64>>::new());
    assert_eq!(pack_body_batches(3, &[10, 20, 30]), vec![vec![0, 1, 2]]);
    assert_eq!(
        pack_body_batches(2, &[limit - 5, 10]),
        vec![vec![0], vec![1]]
    );
    assert_eq!(pack_body_batches(2, &[limit, 1]), vec![vec![0], vec![1]]);
    assert_eq!(
        pack_body_batches(2, &[limit + 1, 1]),
        vec![vec![0], vec![1]]
    );
}

#[test]
fn timeline_prompt_index_previews() {
    let rows = vec![
        json!({"seq": 3, "timestamp": "t1", "item": {"type": "user_message", "text": "  First\n\n   prompt  "}}),
        json!({"seq": 4, "timestamp": "t2", "item": {"type": "assistant_message", "text": "response"}}),
        json!({"seq": 8, "timestamp": "t3", "item": {"type": "user_message", "text": "Second prompt"}}),
    ];
    let index = build_timeline_prompt_index("epoch-1", &rows);
    assert_eq!(
        index,
        json!({
            "epoch": "epoch-1",
            "prompts": [
                {"seq": 3, "timestamp": "t1", "preview": "First prompt"},
                {"seq": 8, "timestamp": "t3", "preview": "Second prompt"},
            ],
        })
    );
    let long = vec![
        json!({"seq": 1, "timestamp": "t", "item": {"type": "user_message", "text": "x".repeat(200)}}),
    ];
    let preview = build_timeline_prompt_index("e", &long)["prompts"][0]["preview"]
        .as_str()
        .expect("preview")
        .to_string();
    assert_eq!(preview.encode_utf16().count(), 120);
    assert!(preview.ends_with('…'));
}

use paseo_core_protocol::agent_message_guidance::describe_agent_message;
use paseo_core_protocol::agent_metrics::{sanitize_agent_metrics, with_model_metric};
use paseo_core_protocol::cli_duration::parse_duration;

#[test]
fn agent_metrics_sanitize_and_model() {
    assert_eq!(sanitize_agent_metrics(&json!(null)), Vec::<Value>::new());
    assert_eq!(
        sanitize_agent_metrics(&json!({"a": 1})),
        Vec::<Value>::new()
    );
    let cleaned = sanitize_agent_metrics(&json!([
        {"label": "CPU", "value": "12%", "tone": "ok"},
        {"label": "", "value": "x"},
        {"label": "RAM"},
        {"label": "Net", "value": "1ms", "tone": "bogus"},
        "junk",
        {"label": "L".repeat(300), "value": "v".repeat(300)},
    ]));
    assert_eq!(cleaned.len(), 3);
    assert_eq!(
        cleaned[0],
        json!({"label": "CPU", "value": "12%", "tone": "ok"})
    );
    assert_eq!(cleaned[1], json!({"label": "Net", "value": "1ms"}));
    assert_eq!(cleaned[2]["label"].as_str().unwrap().len(), 256);

    let capped: Vec<Value> = (0..40)
        .map(|i| json!({"label": format!("m{i}"), "value": "v"}))
        .collect();
    assert_eq!(sanitize_agent_metrics(&Value::Array(capped)).len(), 32);

    let metrics = vec![json!({"label": "CPU", "value": "1%"})];
    assert_eq!(with_model_metric(&metrics, None), metrics);
    assert_eq!(with_model_metric(&metrics, Some("")), metrics);
    assert_eq!(
        with_model_metric(&metrics, Some("claude")),
        vec![
            json!({"label": "Model", "value": "claude"}),
            json!({"label": "CPU", "value": "1%"})
        ]
    );
    let with_model = vec![json!({"label": "model", "value": "x"})];
    assert_eq!(with_model_metric(&with_model, Some("claude")), with_model);
}

#[test]
fn cli_duration_parses_and_rejects() {
    assert_eq!(parse_duration("90").expect("bare"), 90_000);
    assert_eq!(parse_duration(" 5m ").expect("trim"), 300_000);
    assert_eq!(
        parse_duration("2h30m").expect("compound"),
        2 * 3_600_000 + 30 * 60_000
    );
    assert_eq!(parse_duration("1d").expect("day"), 86_400_000);
    assert_eq!(parse_duration("0s").expect("zero"), 0);
    for bad in ["", "abc", "5x", "m5", "-5s", "5.5s", "5 s"] {
        assert!(parse_duration(bad).is_err(), "reject {bad:?}");
    }
    assert_eq!(
        parse_duration("abc"),
        Err("Invalid duration format: abc. Use formats like: 5m, 30s, 1h, 2h30m, 1d".to_string())
    );
}

#[test]
fn agent_message_guidance_matrix() {
    let describe = |behavior: &str, running: bool, can_steer: bool, immediate: bool| {
        describe_agent_message(&json!({
            "activeTurnBehavior": behavior, "running": running,
            "canSteer": can_steer, "immediateWhenIdle": immediate,
        }))
    };
    assert!(describe("queue", false, false, true).contains("starts a turn now"));
    assert!(describe("queue", false, false, false).contains("in about 2 seconds"));
    assert!(describe("queue", true, true, false).contains("do not send this message again"));
    assert!(describe("queue", true, true, false).contains("\"steer\" (it joins"));
    assert!(describe("queue", true, false, false).contains("cannot steer"));
    assert!(describe("steer", false, false, false).contains("starts a turn now"));
    assert!(describe("interrupt", true, false, false).contains("Interrupting"));
    assert!(describe("steer", true, true, false).contains("Steering"));
    assert!(describe("steer", true, false, false).contains("queued until the running turn ends"));
}

use paseo_core_protocol::cli_workspace_row::to_workspace_row;
use paseo_core_protocol::server_path_utils::{
    assert_absolute_path, expand_user_path, is_same_or_descendant_path, resolve_path_from_base,
};

#[test]
fn server_path_utils_behaviors() {
    assert!(assert_absolute_path("/a/b").is_ok());
    assert!(assert_absolute_path("C:\\work").is_ok());
    assert_eq!(
        assert_absolute_path("relative/path"),
        Err("cwd must be absolute path".to_string())
    );
    assert_eq!(expand_user_path("~/proj", "/home/u"), "/home/u/proj");
    assert_eq!(expand_user_path("~", "/home/u"), "/home/u");
    assert_eq!(expand_user_path("/abs/path", "/home/u"), "/abs/path");
    assert_eq!(
        resolve_path_from_base("/base", "sub/dir", "/home/u"),
        "/base/sub/dir"
    );
    assert_eq!(
        resolve_path_from_base("/base", "~/x", "/home/u"),
        "/home/u/x"
    );
    assert_eq!(resolve_path_from_base("/base", "../up", "/home/u"), "/up");
    assert!(is_same_or_descendant_path("/a/b", "/a/b"));
    assert!(is_same_or_descendant_path("/a/b", "/a/b/c"));
    assert!(is_same_or_descendant_path("/a/b/", "/a/b/c/"));
    assert!(!is_same_or_descendant_path("/a/b", "/a/bc"));
    assert!(!is_same_or_descendant_path("/a/b", "/a"));
    assert!(is_same_or_descendant_path("C:\\Work", "c:\\work\\sub"));
}

#[test]
fn cli_workspace_row_mapping() {
    assert_eq!(
        to_workspace_row(&json!({
            "id": "w1", "projectDisplayName": "Proj", "name": "Main",
            "workspaceKind": "worktree", "workspaceDirectory": "/repo",
            "background": true,
        })),
        json!({
            "workspaceId": "w1", "project": "Proj", "name": "Main",
            "isolation": "worktree", "cwd": "/repo", "background": true,
        })
    );
    let local = to_workspace_row(&json!({
        "id": "w2", "projectDisplayName": "P", "name": "N",
        "workspaceKind": "directory", "workspaceDirectory": "/d",
    }));
    assert_eq!(local["isolation"], json!("local"));
    assert_eq!(local["background"], json!(false));
}

use paseo_core_protocol::binary_frame_demux::decode_binary_frame;
use paseo_core_protocol::file_transfer_frame::{
    decode_file_transfer_frame, encode_file_transfer_begin, encode_file_transfer_chunk_or_end,
};
use paseo_core_protocol::plugin_frame::{
    assert_plugin_wire_value, decode_plugin_frame, encode_plugin_event_frame,
    encode_plugin_input_frame, encode_plugin_output_frame, MAX_PLUGIN_PAYLOAD_BYTES,
};
use paseo_core_protocol::terminal_stream_frame::{
    decode_terminal_resize_payload, decode_terminal_stream_frame, encode_terminal_resize_payload,
    encode_terminal_stream_frame, parse_terminal_replay_metadata,
};

#[test]
fn terminal_stream_frame_codec() {
    let bytes = encode_terminal_stream_frame(0x01, 7, b"hello");
    assert_eq!(bytes, vec![0x01, 7, b'h', b'e', b'l', b'l', b'o']);
    let decoded = decode_terminal_stream_frame(&bytes).expect("decode");
    assert_eq!(decoded["opcode"], json!(1));
    assert_eq!(decoded["slot"], json!(7));
    assert_eq!(decoded["payload"], json!(vec![104, 101, 108, 108, 111]));
    // slot wraps through & 0xff like TS.
    assert_eq!(encode_terminal_stream_frame(0x01, 263, b"")[1], 7);
    assert_eq!(decode_terminal_stream_frame(&[0xff, 1, 2]), None);
    assert_eq!(decode_terminal_stream_frame(&[0x01]), None);
    assert_eq!(
        parse_terminal_replay_metadata(&json!({"rows": 24, "cols": 80, "retainedHistoryLines": 0})),
        Some(json!({"rows": 24, "cols": 80, "retainedHistoryLines": 0}))
    );
    assert_eq!(
        parse_terminal_replay_metadata(&json!({"rows": 0, "cols": 80, "retainedHistoryLines": 0})),
        None
    );
    assert_eq!(parse_terminal_replay_metadata(&json!([1, 2])), None);

    let payload = encode_terminal_resize_payload(&json!({"rows": 24, "cols": 80})).expect("encode");
    assert_eq!(
        decode_terminal_resize_payload(&payload),
        Some(json!({"rows": 24, "cols": 80}))
    );
    assert_eq!(decode_terminal_resize_payload(b"{"), None);
    assert_eq!(
        decode_terminal_resize_payload(br#"{"rows":24,"cols":80,"intent":"bogus"}"#),
        None
    );
}

#[test]
fn file_transfer_frame_codec() {
    let metadata = json!({
        "mime": "text/plain", "size": 5, "encoding": "utf-8",
        "modifiedAt": "2026-01-01T00:00:00.000Z", "fileName": "a.txt",
    });
    let bytes = encode_file_transfer_begin("req-1", &metadata).expect("begin");
    let decoded = decode_file_transfer_frame(&bytes).expect("decode");
    assert_eq!(decoded["opcode"], json!(0x10));
    assert_eq!(decoded["requestId"], json!("req-1"));
    assert_eq!(decoded["metadata"], metadata);

    let chunk = encode_file_transfer_chunk_or_end(0x11, "req-1", b"hello").expect("chunk");
    let decoded = decode_file_transfer_frame(&chunk).expect("decode chunk");
    assert_eq!(decoded["payload"], json!(vec![104, 101, 108, 108, 111]));

    let end = encode_file_transfer_chunk_or_end(0x12, "req-1", b"ignored").expect("end");
    assert!(decode_file_transfer_frame(&end).is_some());
    assert_eq!(decode_file_transfer_frame(&[0x10, 0]), None);
    assert_eq!(
        encode_file_transfer_begin("", &metadata),
        Err("File transfer requestId is required".to_string())
    );
    assert_eq!(
        encode_file_transfer_begin(&"x".repeat(256), &metadata),
        Err("File transfer requestId is too long".to_string())
    );
}

#[test]
#[allow(clippy::assertions_on_constants)] // pins derived payload bound is positive
fn plugin_frame_codec_and_wire_rule() {
    let event = encode_plugin_event_frame("sub-1", b"data").expect("event");
    let decoded = decode_plugin_frame(&event).expect("decode event");
    assert_eq!(decoded["subscriptionId"], json!("sub-1"));
    assert_eq!(decoded["payload"], json!(vec![100, 97, 116, 97]));

    let output = encode_plugin_output_frame("req-9", b"out").expect("output");
    assert_eq!(
        decode_plugin_frame(&output).expect("decode output")["requestId"],
        json!("req-9")
    );

    let input = encode_plugin_input_frame("req-2", "com.example", "run", b"in").expect("input");
    let decoded = decode_plugin_frame(&input).expect("decode input");
    assert_eq!(decoded["pluginId"], json!("com.example"));
    assert_eq!(decoded["method"], json!("run"));
    assert_eq!(decoded["payload"], json!(vec![105, 110]));

    assert_eq!(decode_plugin_frame(&[0x20, 0]), None);
    assert_eq!(
        encode_plugin_event_frame("", b"x"),
        Err("Plugin frame ID is required".to_string())
    );
    assert!(MAX_PLUGIN_PAYLOAD_BYTES > 0);

    // assertPluginWireValue: byte array top-level ok, nested rejected.
    assert!(assert_plugin_wire_value(&json!([1, 2, 3]), "value").is_ok());
    assert_eq!(
        assert_plugin_wire_value(&json!({"nested": [1, 2]}), "value"),
        Err("value.nested is a Uint8Array. Bytes cross the wire only as the whole value: send the Uint8Array itself, or encode it into the value.".to_string())
    );
    assert!(assert_plugin_wire_value(&json!({"a": {"b": 1}}), "value").is_ok());
}

#[test]
fn binary_frame_demux_routes() {
    let terminal = encode_terminal_stream_frame(0x01, 3, b"hi");
    let routed = decode_binary_frame(&terminal)
        .expect("route")
        .expect("frame");
    assert_eq!(routed["kind"], json!("terminal"));

    let plugin = encode_plugin_event_frame("s", b"x").expect("plugin");
    let routed = decode_binary_frame(&plugin).expect("route").expect("frame");
    assert_eq!(routed["kind"], json!("plugin"));

    assert_eq!(decode_binary_frame(&[0x7f, 1]).expect("unknown"), None);
    assert_eq!(decode_binary_frame(&[]).expect("empty"), None);
    // Malformed diff frame throws (TS InvalidDiffFrameError parity).
    assert!(decode_binary_frame(&[0x41]).is_err());
}

use paseo_core_protocol::create_agent_title::{
    resolve_create_agent_titles, resolve_first_agent_prompt_title,
};
use paseo_core_protocol::terminal_serializer::{
    serialize_additional_modes, terminal_cursor_position_restore,
};

#[test]
fn create_agent_title_resolution() {
    assert_eq!(
        resolve_create_agent_titles(Some("  My Title "), Some("prompt here")),
        json!({"explicitTitle": "My Title", "provisionalTitle": "My Title"})
    );
    assert_eq!(
        resolve_create_agent_titles(Some("   "), Some("\n\n  first line  \nsecond")),
        json!({"explicitTitle": null, "provisionalTitle": "first line"})
    );
    assert_eq!(
        resolve_create_agent_titles(None, Some("collapse   \t whitespace\there")),
        json!({"explicitTitle": null, "provisionalTitle": "collapse whitespace here"})
    );
    assert_eq!(
        resolve_create_agent_titles(None, Some("   ")),
        json!({"explicitTitle": null, "provisionalTitle": null})
    );
    assert_eq!(
        resolve_create_agent_titles(None, None),
        json!({"explicitTitle": null, "provisionalTitle": null})
    );
    let long = "x".repeat(100);
    let clamped = resolve_first_agent_prompt_title(Some(&long)).expect("title");
    assert_eq!(clamped.len(), 60);
    assert_eq!(resolve_first_agent_prompt_title(None), None);
    assert_eq!(
        resolve_first_agent_prompt_title(Some("\r\n  crlf line\r\nrest")),
        Some("crlf line".to_string())
    );
}

#[test]
fn terminal_serializer_tail_strings() {
    assert_eq!(terminal_cursor_position_restore(0, 0, 80), "\u{1b}[1;1H");
    assert_eq!(
        terminal_cursor_position_restore(79, 23, 80),
        "\u{1b}[24;80H"
    );
    assert_eq!(terminal_cursor_position_restore(80, 23, 80), "");
    assert_eq!(
        serialize_additional_modes("SGR", false, Some("block"), false),
        "\u{1b}[?1006h\u{1b}[?25h\u{1b}[2 q"
    );
    assert_eq!(
        serialize_additional_modes("SGR_PIXELS", true, Some("bar"), true),
        "\u{1b}[?1016h\u{1b}[?25l\u{1b}[5 q"
    );
    assert_eq!(
        serialize_additional_modes("", false, None, false),
        "\u{1b}[?25h"
    );
    assert_eq!(
        serialize_additional_modes("OTHER", true, Some("underline"), false),
        "\u{1b}[?25l\u{1b}[4 q"
    );
}

use paseo_core_protocol::change_request_checkout::{
    build_fork_local_branch_name, build_pull_head_checkout_refs, normalize_forge_owner_for_branch,
};
use paseo_core_protocol::yaml_stringify::yaml_stringify;

#[test]
fn change_request_checkout_refs() {
    assert_eq!(
        build_pull_head_checkout_refs(42),
        vec![
            json!({"remoteName": "origin", "remoteRef": "refs/pull/42/head"}),
            json!({"remoteName": "upstream", "remoteRef": "refs/pull/42/head"}),
        ]
    );
    assert_eq!(
        normalize_forge_owner_for_branch(Some("  OctoCat ")).as_deref(),
        Some("octocat")
    );
    assert_eq!(normalize_forge_owner_for_branch(Some("-bad")), None);
    assert_eq!(normalize_forge_owner_for_branch(Some("a..b")), None);
    assert_eq!(normalize_forge_owner_for_branch(Some("a.")), None);
    assert_eq!(normalize_forge_owner_for_branch(Some("a.lock")), None);
    assert_eq!(normalize_forge_owner_for_branch(None), None);
    assert_eq!(normalize_forge_owner_for_branch(Some("")), None);

    assert_eq!(
        build_fork_local_branch_name("feature/x", 42, false, Some("octocat"), None),
        "feature/x"
    );
    assert_eq!(
        build_fork_local_branch_name("feature/x", 42, true, Some("OctoCat"), None),
        "octocat/feature/x"
    );
    assert_eq!(
        build_fork_local_branch_name("feature/x", 42, true, None, None),
        "pr-42/feature/x"
    );
    assert_eq!(
        build_fork_local_branch_name("refs/pull/42/head", 42, true, None, Some("pull-ref")),
        "pr-42"
    );
    assert_eq!(
        build_fork_local_branch_name(
            "refs/pull/42/head",
            42,
            true,
            Some("octocat"),
            Some("pull-ref")
        ),
        "octocat/pr-42"
    );
}

#[test]
fn yaml_stringify_shapes() {
    assert_eq!(
        yaml_stringify(&json!({"a": 1, "b": "x", "c": [1, 2]})),
        "a: 1\nb: x\nc:\n  - 1\n  - 2\n"
    );
    assert_eq!(
        yaml_stringify(&json!([{"a": 1}, {"a": 2}])),
        "- a: 1\n- a: 2\n"
    );
    assert_eq!(yaml_stringify(&json!("plain")), "plain\n");
    assert_eq!(yaml_stringify(&json!(42)), "42\n");
    assert_eq!(yaml_stringify(&Value::Null), "null\n");
    assert_eq!(
        yaml_stringify(&json!({"empty": "", "arr": [], "obj": {}})),
        "empty: \"\"\narr: []\nobj: {}\n"
    );
    assert_eq!(
        yaml_stringify(&json!({"nested": {"deep": {"list": [{"x": "y"}]}}})),
        "nested:\n  deep:\n    list:\n      - x: y\n"
    );
}

use paseo_core_protocol::json_render::{
    render_json_line, render_json_plain, render_json_serialized, render_quiet_ids,
};
use paseo_core_protocol::resolve_workspace_id::resolve_workspace_id_for_path;
use paseo_core_protocol::shallow_equal::shallow_equal;

#[test]
fn json_render_selection() {
    assert_eq!(render_json_plain(&json!({"a": 1})), "{\n  \"a\": 1\n}");
    assert_eq!(render_json_line(&json!({"a": 1})), "{\"a\":1}");
    // All-identical list collapses to the single object.
    let same = vec![json!({"id": "1"}), json!({"id": "1"})];
    assert_eq!(
        render_json_serialized(true, &same, None),
        "{\n  \"id\": \"1\"\n}"
    );
    let varied = vec![json!({"id": "1"}), json!({"id": "2"})];
    assert_eq!(
        render_json_serialized(true, &varied, None),
        "[\n  {\n    \"id\": \"1\"\n  },\n  {\n    \"id\": \"2\"\n  }\n]"
    );
    assert_eq!(
        render_json_serialized(false, &[], Some(&json!({"x": 2}))),
        "{\n  \"x\": 2\n}"
    );
    assert_eq!(render_quiet_ids(&["a".into(), "b".into()]), "a\nb");
    assert_eq!(render_quiet_ids(&[]), "");
}

#[test]
fn resolve_workspace_id_for_path_cases() {
    let ws = |cwd: &str, id: &str, archived: Option<&str>| json!({"cwd": cwd, "workspaceId": id, "archivedAt": archived});
    let records = vec![
        ws("/workspace/project", "ws-1", None),
        ws("/workspace/other", "ws-3", None),
    ];
    assert_eq!(
        resolve_workspace_id_for_path("/workspace/project", &records, "/home/u", "/"),
        Some("ws-1".to_string())
    );
    let archived_only = vec![ws("/workspace/project", "ws-archived", Some("2026-03-05"))];
    assert_eq!(
        resolve_workspace_id_for_path("/workspace/project", &archived_only, "/home/u", "/"),
        Some("ws-archived".to_string())
    );
    let reopened = vec![
        ws("/workspace/project", "old", Some("2026-03-05")),
        ws("/workspace/project", "current", None),
    ];
    assert_eq!(
        resolve_workspace_id_for_path("/workspace/project", &reopened, "/home/u", "/"),
        Some("current".to_string())
    );
    let nested = vec![
        ws("/workspace/project", "parent", None),
        ws(
            "/workspace/project/sub",
            "archived-child",
            Some("2026-03-05"),
        ),
    ];
    assert_eq!(
        resolve_workspace_id_for_path("/workspace/project/sub", &nested, "/home/u", "/"),
        Some("archived-child".to_string())
    );
    let deep = vec![
        ws("/workspace/project", "ws-1", None),
        ws("/workspace", "ws-root", None),
    ];
    assert_eq!(
        resolve_workspace_id_for_path("/workspace/project/packages/app", &deep, "/home/u", "/"),
        Some("ws-1".to_string())
    );
    let at_home = vec![ws("/home/u", "ws-home", None)];
    assert_eq!(
        resolve_workspace_id_for_path("/home/u/child", &at_home, "/home/u", "/"),
        None
    );
    assert_eq!(
        resolve_workspace_id_for_path("/home/u", &at_home, "/home/u", "/"),
        Some("ws-home".to_string())
    );
    assert_eq!(
        resolve_workspace_id_for_path("/nowhere", &deep, "/home/u", "/"),
        None
    );
}

#[test]
fn shallow_equal_json_cases() {
    assert!(shallow_equal(&json!({"a": 1}), &json!({"a": 1})));
    assert!(!shallow_equal(&json!({"a": 1}), &json!({"a": 2})));
    assert!(shallow_equal(&json!([1, "x"]), &json!([1, "x"])));
    assert!(!shallow_equal(&json!([1, 2]), &json!([1])));
    assert!(shallow_equal(&json!(null), &json!(null)));
    assert!(!shallow_equal(&json!({"a": 1}), &json!([1])));
    assert!(!shallow_equal(&json!(0), &json!(-0.0)));
}

use paseo_core_protocol::unattended_permission_policy::{
    build_unattended_hub_permission_deny_response, is_unattended_hub_execution_agent,
    UNATTENDED_HUB_PERMISSION_DENY_MESSAGE,
};
use std::collections::HashMap;

#[test]
fn unattended_permission_policy_walk() {
    let label = paseo_core_protocol::agent_labels::PARENT_AGENT_ID_LABEL;
    let agent = |id: &str, owner: Option<Value>, parent: Option<&str>| {
        let mut a = json!({"id": id});
        if let Some(owner) = owner {
            a["owner"] = owner;
        }
        if let Some(parent) = parent {
            a["labels"] = json!({label: parent});
        }
        a
    };
    let hub_owner = json!({"kind": "daemon", "daemonId": "d1", "executionId": "e1"});

    let mut parents: HashMap<String, Value> = HashMap::new();
    parents.insert(
        "hub-root".into(),
        agent("hub-root", Some(hub_owner.clone()), None),
    );
    parents.insert("child".into(), agent("child", None, Some("hub-root")));
    assert!(is_unattended_hub_execution_agent(
        &agent("hub-root", Some(hub_owner.clone()), None),
        &parents
    ));
    assert!(is_unattended_hub_execution_agent(
        &agent("grandchild", None, Some("child")),
        &parents
    ));
    assert!(!is_unattended_hub_execution_agent(
        &agent("user-root", None, None),
        &parents
    ));
    assert!(!is_unattended_hub_execution_agent(
        &agent("orphan", None, Some("missing")),
        &parents
    ));

    let mut cyclic: HashMap<String, Value> = HashMap::new();
    cyclic.insert("a".into(), agent("a", None, Some("b")));
    cyclic.insert("b".into(), agent("b", None, Some("a")));
    assert!(!is_unattended_hub_execution_agent(
        &agent("a", None, Some("b")),
        &cyclic
    ));

    assert_eq!(
        build_unattended_hub_permission_deny_response(),
        json!({"behavior": "deny", "message": UNATTENDED_HUB_PERMISSION_DENY_MESSAGE})
    );
    assert!(UNATTENDED_HUB_PERMISSION_DENY_MESSAGE.contains("rm -rf"));
}

use paseo_core_protocol::claude_hook_activity::{
    claude_hook_resolve_activity, claude_is_idle_prompt,
};

#[test]
fn claude_hook_activity_resolution() {
    assert_eq!(
        claude_hook_resolve_activity("UserPromptSubmit", None),
        Some("running")
    );
    assert_eq!(claude_hook_resolve_activity("Stop", None), Some("idle"));
    assert_eq!(
        claude_hook_resolve_activity("StopFailure", None),
        Some("idle")
    );
    assert_eq!(
        claude_hook_resolve_activity("SessionEnd", None),
        Some("idle")
    );
    assert_eq!(claude_hook_resolve_activity("PreToolUse", None), None);
    assert_eq!(
        claude_hook_resolve_activity(
            "Notification",
            Some(r#"{"notification_type":"idle_prompt"}"#)
        ),
        Some("needs-input")
    );
    assert_eq!(
        claude_hook_resolve_activity(
            "Notification",
            Some(r#"{"notification_type":"permission_prompt"}"#)
        ),
        None
    );
    assert_eq!(claude_hook_resolve_activity("Notification", None), None);
    assert!(claude_is_idle_prompt(Some(
        r#"{"notification_type":"idle_prompt","message":"x"}"#
    )));
    assert!(!claude_is_idle_prompt(Some("not json")));
    assert!(!claude_is_idle_prompt(Some("")));
    assert!(!claude_is_idle_prompt(None));
    assert!(!claude_is_idle_prompt(Some(r#"{"notification_type":42}"#)));
}

use paseo_core_protocol::agent_configuration_validator::validate_agent_configuration;

#[test]
fn agent_configuration_validation_issues() {
    let provider = json!({
        "models": [
            {"id": "m1", "isDefault": true, "thinkingOptions": [{"id": "t1"}]},
            {"id": "m2", "aliases": ["alias2"], "isSelectable": false},
            {"id": "m3"},
        ],
        "modes": [{"id": "auto"}],
    });
    // Known model + mode + thinking option: clean.
    assert_eq!(
        validate_agent_configuration(
            &json!({"provider": "Muse", "model": "m1", "modeId": "auto", "thinkingOptionId": "t1"}),
            &provider,
        ),
        Vec::<Value>::new()
    );
    // Unknown model, unknown mode, thinking against no model: 3 issues in order.
    let issues = validate_agent_configuration(
        &json!({"provider": "Muse", "model": "nope", "modeId": "zzz", "thinkingOptionId": "t9"}),
        &provider,
    );
    assert_eq!(issues.len(), 3);
    assert_eq!(issues[0]["path"], json!(["model"]));
    assert_eq!(
        issues[0]["message"],
        json!("Model 'nope' is not available for provider 'Muse'")
    );
    assert_eq!(issues[1]["path"], json!(["modeId"]));
    assert_eq!(issues[2]["path"], json!(["thinkingOptionId"]));
    // Non-selectable model is invisible even by alias.
    let issues =
        validate_agent_configuration(&json!({"provider": "Muse", "model": "alias2"}), &provider);
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0]["path"], json!(["model"]));
    // Default model carries thinking options for the thinking check.
    let issues = validate_agent_configuration(
        &json!({"provider": "Muse", "thinkingOptionId": "t1"}),
        &provider,
    );
    assert_eq!(issues, Vec::<Value>::new());
}

use paseo_core_protocol::terminal_capture::{
    capture_terminal_lines, resolve_capture_line_index, strip_ansi_codes,
};
use paseo_core_protocol::workspace_bootstrap_dedupe::should_emit_pending_bootstrap_update;

#[test]
fn bootstrap_dedupe_decisions() {
    let snap = json!({"status": "idle", "statusEnteredAt": "t1", "activityAtMs": 100});
    let same = json!({"status": "idle", "statusEnteredAt": "t1", "activityAtMs": 100});
    assert!(should_emit_pending_bootstrap_update(None, &same));
    assert!(!should_emit_pending_bootstrap_update(Some(&snap), &same));
    let newer = json!({"status": "idle", "statusEnteredAt": "t1", "activityAtMs": 101});
    assert!(should_emit_pending_bootstrap_update(Some(&snap), &newer));
    let other_status = json!({"status": "running", "statusEnteredAt": "t1", "activityAtMs": 100});
    assert!(should_emit_pending_bootstrap_update(
        Some(&snap),
        &other_status
    ));
    let other_entered = json!({"status": "idle", "statusEnteredAt": null, "activityAtMs": 100});
    assert!(should_emit_pending_bootstrap_update(
        Some(&snap),
        &other_entered
    ));
    let no_activity_snap = json!({"status": "idle", "statusEnteredAt": "t1", "activityAtMs": null});
    assert!(should_emit_pending_bootstrap_update(
        Some(&no_activity_snap),
        &newer
    ));
    let no_activity_update =
        json!({"status": "idle", "statusEnteredAt": "t1", "activityAtMs": null});
    assert!(!should_emit_pending_bootstrap_update(
        Some(&snap),
        &no_activity_update
    ));
}

#[test]
fn terminal_capture_ranges_and_ansi() {
    assert_eq!(resolve_capture_line_index(None, 0, true), 0);
    assert_eq!(resolve_capture_line_index(None, 0, false), -1);
    assert_eq!(resolve_capture_line_index(None, 10, true), 0);
    assert_eq!(resolve_capture_line_index(None, 10, false), 9);
    assert_eq!(resolve_capture_line_index(Some(-1), 10, true), 9);
    assert_eq!(resolve_capture_line_index(Some(-25), 10, true), 0);
    assert_eq!(resolve_capture_line_index(Some(99), 10, true), 9);
    assert_eq!(resolve_capture_line_index(Some(3), 10, false), 3);

    assert_eq!(strip_ansi_codes("\u{1b}[31mred\u{1b}[0m"), "red");
    assert_eq!(strip_ansi_codes("\u{1b}[?25lhidden"), "hidden");
    assert_eq!(strip_ansi_codes("plain"), "plain");
    assert_eq!(
        strip_ansi_codes("\u{1b}]8;;http://x\u{7}link\u{1b}]8;;\u{7}"),
        "link"
    );
    assert_eq!(strip_ansi_codes("\u{1b}(Btext"), "text");

    let data: Vec<String> = (0..5).map(|i| format!("line{i}")).collect();
    let (lines, total) = capture_terminal_lines(&data, None, None, true);
    assert_eq!(total, 5);
    assert_eq!(lines.len(), 5);
    let (lines, _) = capture_terminal_lines(&data, Some(-2), Some(-1), true);
    assert_eq!(lines, vec!["line3".to_string(), "line4".to_string()]);
    let (lines, _) = capture_terminal_lines(&data, Some(4), Some(1), true);
    assert!(lines.is_empty());
    let (lines, total) = capture_terminal_lines(&[], None, None, true);
    assert!(lines.is_empty());
    assert_eq!(total, 0);
}

use paseo_core_protocol::agent_attention_policy::compute_notification_plan;
use paseo_core_protocol::plugin_provider_options::read_plugin_option_state;

#[test]
fn plugin_option_state_modern_and_legacy() {
    let modern = json!({
        "controls": [
            {"type": "toggle", "key": "fast", "label": "Fast"},
            {"type": "select", "key": "effort", "label": "Effort", "choices": [{"value": "low", "label": "Low"}]},
        ],
        "providerOptions": {"fast": true},
    });
    let state = read_plugin_option_state(&modern);
    assert_eq!(state["legacySettings"], json!(false));
    assert_eq!(state["options"], json!({"fast": true}));
    assert_eq!(state["controls"][1]["choices"][0]["value"], json!("low"));

    let legacy = json!({
        "settings": [
            {"id": "fast", "type": "toggle", "label": "Fast", "value": true},
            {"id": "effort", "type": "select", "label": "Effort", "description": "Pick", "value": "low",
             "options": [{"value": "low", "label": "Low"}, {"value": "high", "label": "High"}]},
        ],
    });
    let state = read_plugin_option_state(&legacy);
    assert_eq!(state["legacySettings"], json!(true));
    assert_eq!(state["options"], json!({"fast": true, "effort": "low"}));
    assert_eq!(
        state["controls"][0],
        json!({"type": "toggle", "key": "fast", "label": "Fast"})
    );
    assert_eq!(
        state["controls"][1],
        json!({
            "type": "select", "key": "effort", "label": "Effort", "description": "Pick",
            "choices": [{"value": "low", "label": "Low"}, {"value": "high", "label": "High"}],
        })
    );

    let empty = read_plugin_option_state(&json!({}));
    assert_eq!(empty["legacySettings"], json!(true));
    assert_eq!(empty["controls"], json!([]));
}

#[test]
fn attention_notification_plan_cases() {
    let state =
        |visible: bool, activity: Option<i64>, agent: Option<&str>, terminal: Option<&str>| {
            json!({
                "appVisible": visible,
                "lastActivityAtMs": activity,
                "focusedAgentId": agent,
                "focusedTerminalId": terminal,
            })
        };
    assert_eq!(
        compute_notification_plan(&[], None, 1_000_000),
        json!({"inAppRecipientIndex": null})
    );
    // Present + visible + focused on target suppresses.
    let states = vec![state(true, Some(900_000), Some("a1"), None)];
    assert_eq!(
        compute_notification_plan(
            &states,
            Some(&json!({"kind": "agent", "id": "a1"})),
            1_000_000
        ),
        json!({"inAppRecipientIndex": null})
    );
    // Present but not focused: most recent present wins.
    let states = vec![
        state(false, Some(800_000), None, None),
        state(true, Some(950_000), Some("other"), None),
    ];
    assert_eq!(
        compute_notification_plan(
            &states,
            Some(&json!({"kind": "agent", "id": "a1"})),
            1_000_000
        ),
        json!({"inAppRecipientIndex": 1})
    );
    // Stale presence (>180s) is skipped; future activity clamps to now.
    let states = vec![
        state(true, Some(1_000_000 - 180_001), None, None),
        state(true, Some(2_000_000), None, Some("t1")),
    ];
    assert_eq!(
        compute_notification_plan(
            &states,
            Some(&json!({"kind": "terminal", "id": "other"})),
            1_000_000
        ),
        json!({"inAppRecipientIndex": 1})
    );
    // Boundary: exactly 180s ago is still present.
    let states = vec![state(false, Some(1_000_000 - 180_000), None, None)];
    assert_eq!(
        compute_notification_plan(&states, None, 1_000_000),
        json!({"inAppRecipientIndex": 0})
    );
}

// --- skill selection coercion ---

#[test]
fn coerce_skill_selection_contract() {
    use paseo_core_protocol::skill_selection::{coerce_skill_names, coerce_skill_selection};
    assert_eq!(coerce_skill_selection(&json!(null)), json!({"mode": "all"}));
    assert_eq!(coerce_skill_selection(&json!(42)), json!({"mode": "all"}));
    assert_eq!(
        coerce_skill_selection(&json!({"mode": "all", "skills": ["x"]})),
        json!({"mode": "all"})
    );
    assert_eq!(
        coerce_skill_selection(
            &json!({"mode": "custom", "skills": ["paseo-loop", "paseo", "paseo", " ls ", 7, ""]})
        ),
        json!({"mode": "custom", "skills": ["ls", "paseo", "paseo-loop"]})
    );
    assert_eq!(
        coerce_skill_selection(&json!({"mode": "weird"})),
        json!({"mode": "all"})
    );
    assert_eq!(coerce_skill_names(&json!("notarray")), Vec::<String>::new());
    // astral skill names sort by UTF-16 units (😀 = D83D DE00 sorts before
    // U+FFFD), unlike Rust's scalar order.
    let names = coerce_skill_names(&json!(["�", "😀", "z"]));
    assert_eq!(
        names,
        vec!["z".to_string(), "😀".to_string(), "�".to_string()]
    );
}

// --- subscription replies: isReply ---

#[test]
fn is_reply_contract() {
    use paseo_core_protocol::subscription_replies::is_reply;
    let req = |t: &str| json!({"type": t, "requestId": "r1"});
    let resp = |t: &str, payload: Value| json!({"type": t, "payload": payload});
    // rpc_error echoes the originating request type
    assert!(is_reply(
        &req("create_agent_request"),
        &resp(
            "rpc_error",
            json!({"requestId": "r1", "requestType": "create_agent_request"})
        )
    ));
    assert!(!is_reply(
        &req("create_agent_request"),
        &resp(
            "rpc_error",
            json!({"requestId": "r1", "requestType": "other"})
        )
    ));
    // declared exceptions
    assert!(is_reply(
        &req("ping"),
        &resp("pong", json!({"requestId": "r1"}))
    ));
    assert!(!is_reply(
        &req("create_agent_request"),
        &resp("pong", json!({"requestId": "r1"}))
    ));
    // declared statuses
    assert!(is_reply(
        &req("import_agent_request"),
        &resp(
            "status",
            json!({"requestId": "r1", "status": "agent_create_failed"})
        )
    ));
    assert!(!is_reply(
        &req("other_request"),
        &resp(
            "status",
            json!({"requestId": "r1", "status": "agent_create_failed"})
        )
    ));
    assert!(!is_reply(
        &req("create_agent_request"),
        &resp(
            "status",
            json!({"requestId": "r1", "status": "unknown_status"})
        )
    ));
    // conventional naming
    assert!(is_reply(
        &req("a.b.request"),
        &resp("a.b.response", json!({"requestId": "r1"}))
    ));
    assert!(is_reply(
        &req("legacy_request"),
        &resp("legacy_response", json!({"requestId": "r1"}))
    ));
    assert!(is_reply(
        &req("slash/op"),
        &resp("slash/op/response", json!({"requestId": "r1"}))
    ));
    // mismatched ids / missing requestId
    assert!(!is_reply(
        &req("x.request"),
        &resp("x.response", json!({"requestId": "r2"}))
    ));
    assert!(!is_reply(
        &json!({"type": "x.request"}),
        &resp("x.response", json!({"requestId": "r1"}))
    ));
    assert!(!is_reply(
        &req("x.request"),
        &resp("x.response", json!({"foo": 1}))
    ));
}

// --- wire error mapping ---

#[test]
fn worktree_and_checkout_error_contract() {
    use paseo_core_protocol::checkout_error::to_checkout_error;
    use paseo_core_protocol::worktree_errors::to_worktree_wire_error;
    assert_eq!(
        to_worktree_wire_error(Some("branch_already_checked_out"), "busy"),
        json!({"code": "branch_already_checked_out", "message": "busy"})
    );
    assert_eq!(
        to_worktree_wire_error(None, "mystery"),
        json!({"code": "unknown", "message": "mystery"})
    );
    assert_eq!(
        to_checkout_error(Some("not_git_repo"), "nope"),
        json!({"code": "NOT_GIT_REPO", "message": "nope"})
    );
    assert_eq!(
        to_checkout_error(Some("merge_conflict"), "clash"),
        json!({"code": "MERGE_CONFLICT", "message": "clash"})
    );
    assert_eq!(
        to_checkout_error(None, "other"),
        json!({"code": "UNKNOWN", "message": "other"})
    );
}

// --- checkout git utils (pure subset) ---

#[test]
fn checkout_git_utils_contract() {
    use paseo_core_protocol::checkout_git_utils::{read_only_git_env, to_checkout_error};
    assert_eq!(read_only_git_env(), json!({"GIT_OPTIONAL_LOCKS":"0"}));
    assert_eq!(
        to_checkout_error(Some("not_git_repo"), "nope"),
        json!({"code":"NOT_GIT_REPO","message":"nope"})
    );
    assert_eq!(
        to_checkout_error(Some("merge_conflict"), "clash"),
        json!({"code":"MERGE_CONFLICT","message":"clash"})
    );
    assert_eq!(
        to_checkout_error(None, "other"),
        json!({"code":"UNKNOWN","message":"other"})
    );
}

// --- pairing instructions ---

#[test]
fn pairing_format_contract() {
    use paseo_core_protocol::pairing_format::{format_pairing_instructions, redact_connection_uri};
    let qr = "\u{1b}[47m\u{1b}[30m      \n ████ \n      \u{1b}[0m";
    assert!(
        format_pairing_instructions("https://app.paseo.sh/#offer=x", Some(qr), Some(7), None)
            .contains(qr)
    );
    assert!(
        format_pairing_instructions("https://app.paseo.sh/#offer=x", Some(qr), Some(6), None)
            .contains("Resize the terminal to at least 7 columns")
    );
    assert!(
        format_pairing_instructions("https://app.paseo.sh/#offer=x", Some(qr), None, None)
            .contains("terminal width could not be detected")
    );
    assert!(
        format_pairing_instructions("https://app.paseo.sh/#offer=x", None, Some(7), None)
            .contains("QR code is unavailable")
    );
    assert_eq!(
        redact_connection_uri(
            "relay://relay.paseo.sh:443/srv_test?key=public&password=private-value"
        ),
        "relay://relay.paseo.sh:443/srv_test?key=public&password=%5Bredacted%5D"
    );
    assert_eq!(redact_connection_uri("not a url"), "Invalid connection URI");
    assert_eq!(
        redact_connection_uri("https://H.Example.COM:443/x?password=p"),
        "https://h.example.com/x?password=%5Bredacted%5D"
    );
}

// --- runtime MCP config ---

#[test]
fn runtime_mcp_config_contract() {
    use paseo_core_protocol::runtime_mcp_config::{
        strip_internal_paseo_mcp_server, with_runtime_paseo_mcp_server,
    };
    let base = json!({"provider": "claude", "cwd": "/tmp/agent"});
    assert_eq!(
        with_runtime_paseo_mcp_server(
            &base,
            "agent-1",
            Some("http://127.0.0.1:6767/mcp/agents"),
            Some("cap-token")
        ),
        json!({"provider": "claude", "cwd": "/tmp/agent", "mcpServers": {"paseo": {"type": "http", "url": "http://127.0.0.1:6767/mcp/agents?callerAgentId=agent-1", "headers": {"Authorization": "Bearer cap-token"}}}})
    );
    assert_eq!(
        with_runtime_paseo_mcp_server(
            &base,
            "agent-1",
            Some("http://127.0.0.1:6767/mcp/agents"),
            None
        ),
        json!({"provider": "claude", "cwd": "/tmp/agent", "mcpServers": {"paseo": {"type": "http", "url": "http://127.0.0.1:6767/mcp/agents?callerAgentId=agent-1"}}})
    );
    assert_eq!(
        with_runtime_paseo_mcp_server(&base, "agent-1", None, Some("tok")),
        base
    );
    // internal paseo server is stripped before re-injection
    let with_internal = json!({"provider": "claude", "cwd": "/tmp/agent", "mcpServers": {"paseo": {"type": "http", "url": "http://old/mcp/agents?callerAgentId=x"}, "other": {"type": "stdio", "command": "x"}}});
    assert_eq!(
        strip_internal_paseo_mcp_server(&with_internal),
        json!({"provider": "claude", "cwd": "/tmp/agent", "mcpServers": {"other": {"type": "stdio", "command": "x"}}})
    );
    // external paseo server (different pathname) is kept and blocks injection
    let with_external = json!({"provider": "claude", "cwd": "/tmp/agent", "mcpServers": {"paseo": {"type": "http", "url": "http://mine/elsewhere"}}});
    assert_eq!(
        strip_internal_paseo_mcp_server(&with_external),
        with_external
    );
    assert_eq!(
        with_runtime_paseo_mcp_server(&with_external, "a", Some("http://h/mcp/agents"), None),
        with_external
    );
    // WHATWG pathname resolves dot segments before the match:
    // `/x/../mcp/agents` and the `%2e%2e` spelling are internal.
    for url in [
        "http://old/x/../mcp/agents?callerAgentId=x",
        "http://old/x/%2e%2e/mcp/agents",
        "http://old/./mcp/agents",
    ] {
        let config = json!({"mcpServers": {"paseo": {"type": "sse", "url": url}}});
        assert_eq!(strip_internal_paseo_mcp_server(&config), json!({}), "{url}");
    }
    // ...and `/mcp/../elsewhere` resolves away from the internal path.
    let resolved_external =
        json!({"mcpServers": {"paseo": {"type": "http", "url": "http://mine/mcp/../elsewhere"}}});
    assert_eq!(
        strip_internal_paseo_mcp_server(&resolved_external),
        resolved_external
    );
}

// --- config environment ---

#[test]
fn config_environment_contract() {
    use paseo_core_protocol::config_environment::{
        configuration_environment, daemon_launch_environment,
    };
    use serde_json::Map;
    let mut env = Map::new();
    env.insert("PASEO_LOG_LEVEL".into(), json!("debug"));
    env.insert("PASEO_NODE_ENV".into(), json!("production"));
    env.insert("UNRELATED".into(), json!("x"));
    let cfg = configuration_environment(&env);
    assert_eq!(cfg.get("PASEO_LOG_LEVEL"), Some(&json!("debug")));
    assert_eq!(cfg.get("PASEO_NODE_ENV"), Some(&json!("production")));
    assert!(!cfg.contains_key("UNRELATED"));
    assert!(!cfg.contains_key("MCP_DEBUG"));

    let mut env2 = Map::new();
    for (k, v) in [
        ("APPIMAGE", "/home/user/app/Paseo-x86_64.AppImage"),
        ("APPDIR", "/tmp/.mount_Paseo-abcdef"),
        ("ARGV0", "/home/user/app/Paseo-x86_64.AppImage"),
        ("OWD", "/home/user"),
        ("APPIMAGE_LIBRARY_PATH", "/tmp/.mount_Paseo-abcdef/usr/lib"),
        (
            "PATH",
            "/tmp/.mount_Paseo-abcdef:/tmp/.mount_Paseo-abcdef/usr/sbin:/usr/local/bin:/usr/bin",
        ),
        (
            "LD_LIBRARY_PATH",
            "/tmp/.mount_Paseo-abcdef/usr/lib:/opt/lib",
        ),
        (
            "XDG_DATA_DIRS",
            "/tmp/.mount_Paseo-abcdef/usr/share:/usr/local/share",
        ),
        (
            "GSETTINGS_SCHEMA_DIR",
            "/tmp/.mount_Paseo-abcdef/usr/share/glib-2.0/schemas",
        ),
        ("PASEO_LOG_LEVEL", "debug"),
    ] {
        env2.insert(k.into(), json!(v));
    }
    let managed = daemon_launch_environment(&env2, "/home/user/.paseo", "managed", true, "linux");
    assert!(!managed.contains_key("APPIMAGE"));
    assert!(!managed.contains_key("APPDIR"));
    assert_eq!(managed.get("PATH"), Some(&json!("/usr/local/bin:/usr/bin")));
    assert_eq!(managed.get("LD_LIBRARY_PATH"), Some(&json!("/opt/lib")));
    assert_eq!(
        managed.get("XDG_DATA_DIRS"),
        Some(&json!("/usr/local/share"))
    );
    assert!(!managed.contains_key("GSETTINGS_SCHEMA_DIR"));
    assert_eq!(managed.get("PASEO_HOME"), Some(&json!("/home/user/.paseo")));
    assert_eq!(managed.get("PASEO_DESKTOP_MANAGED"), Some(&json!("1")));
    assert!(!managed.contains_key("PASEO_LOG_LEVEL"));

    let deployment =
        daemon_launch_environment(&env2, "/home/user/.paseo", "deployment", false, "linux");
    assert_eq!(deployment.get("PASEO_LOG_LEVEL"), Some(&json!("debug")));
    assert!(!deployment.contains_key("PASEO_DESKTOP_MANAGED"));

    // non-linux: AppImage vars untouched
    let darwin = daemon_launch_environment(&env2, "/Users/me/.paseo", "managed", false, "darwin");
    assert_eq!(
        darwin.get("APPIMAGE"),
        Some(&json!("/home/user/app/Paseo-x86_64.AppImage"))
    );
    assert_eq!(
        darwin.get("APPDIR"),
        Some(&json!("/tmp/.mount_Paseo-abcdef"))
    );
}

// --- CLI provider/model resolution ---

#[test]
fn cli_provider_model_contract() {
    use paseo_core_protocol::cli_provider_model::{parse_model_option, resolve_provider_and_model};
    assert_eq!(parse_model_option("  gpt-5  ").unwrap(), "gpt-5");
    let err = parse_model_option("   ").unwrap_err();
    assert_eq!(err["code"], "INVALID_MODEL");
    assert_eq!(
        resolve_provider_and_model(None, None, Some("claude")).unwrap(),
        json!({"provider": "claude", "model": null})
    );
    assert_eq!(
        resolve_provider_and_model(Some("codex/gpt-5.4"), None, None).unwrap(),
        json!({"provider": "codex", "model": "gpt-5.4"})
    );
    assert_eq!(
        resolve_provider_and_model(Some("codex/gpt-5.4"), Some("gpt-5.4"), None).unwrap(),
        json!({"provider": "codex", "model": "gpt-5.4"})
    );
    assert_eq!(
        resolve_provider_and_model(Some("codex"), Some("gpt.x"), None).unwrap(),
        json!({"provider": "codex", "model": "gpt.x"})
    );
    assert_eq!(
        resolve_provider_and_model(Some(" codex / gpt-5 "), None, None).unwrap(),
        json!({"provider": "codex", "model": "gpt-5"})
    );
    let err = resolve_provider_and_model(Some("codex/gpt-5.4"), Some("mini"), None).unwrap_err();
    assert_eq!(err["code"], "CONFLICTING_MODEL_OPTIONS");
    assert_eq!(
        err["details"],
        "--provider specifies model gpt-5.4, but --model specifies mini"
    );
    let err = resolve_provider_and_model(None, None, None).unwrap_err();
    assert_eq!(err["code"], "MISSING_PROVIDER");
    let err = resolve_provider_and_model(Some("/model"), None, None).unwrap_err();
    assert_eq!(err["code"], "INVALID_PROVIDER");
    let err = resolve_provider_and_model(Some("codex/"), None, None).unwrap_err();
    assert_eq!(err["code"], "INVALID_PROVIDER");
}

// --- forge web entries ---

#[test]
fn forge_web_contract() {
    use paseo_core_protocol::forge_web::{forge_web_for_resolution, resolve_forge_web_reference};
    let fresh = forge_web_for_resolution(
        "https://github.com/o/r.git",
        "github",
        "github.com",
        None,
        1_700_000_000_000,
        true,
    );
    assert_eq!(fresh["forgeWeb"]["host"], "github.com");
    assert_eq!(fresh["retryAtMs"], 1_700_000_000_000_i64);
    assert_eq!(fresh["remoteKey"], "github\0https://github.com/o/r.git");
    // settled previous entry stands verbatim when remoteKey matches
    let same = forge_web_for_resolution(
        "https://github.com/o/r.git",
        "github",
        "github.com",
        Some(&fresh),
        9_999,
        false,
    );
    assert_eq!(same, fresh);
    // different remote misses the cache
    let miss = forge_web_for_resolution(
        "https://github.com/o/other.git",
        "github",
        "github.com",
        Some(&fresh),
        5,
        false,
    );
    assert_eq!(miss["retryAtMs"], Value::Null);
    // no lookup capability -> retryAtMs null on fresh entry
    let no_lookup = forge_web_for_resolution(
        "https://github.com/o/r.git",
        "github",
        "ssh.github.com",
        None,
        42,
        false,
    );
    assert_eq!(no_lookup["forgeWeb"]["host"], "github.com");
    assert_eq!(no_lookup["retryAtMs"], Value::Null);
    assert_eq!(
        paseo_core_protocol::git_remote::forge_web_host("github", "ssh.github.com"),
        "github.com"
    );
    // resolve: no lookup clears a pending retry
    let pending =
        json!({"remoteUrl": "u", "remoteKey": "k", "forgeWeb": {"host": "h"}, "retryAtMs": 123});
    assert_eq!(
        resolve_forge_web_reference(&pending, "/cwd", false, true, Some("o/r"), 1000, 60_000)
            ["retryAtMs"],
        Value::Null
    );
    let settled =
        json!({"remoteUrl": "u", "remoteKey": "k", "forgeWeb": {"host": "h"}, "retryAtMs": null});
    assert_eq!(
        resolve_forge_web_reference(&settled, "/cwd", false, true, None, 1000, 60_000),
        settled
    );
    // resolve: success enriches
    let enriched =
        resolve_forge_web_reference(&pending, "/cwd", true, true, Some("o/r"), 1000, 60_000);
    assert_eq!(
        enriched["forgeWeb"],
        json!({"host": "h", "referenceRepository": "o/r"})
    );
    assert_eq!(enriched["retryAtMs"], Value::Null);
    // resolve: success without repo keeps host-only
    let host_only = resolve_forge_web_reference(&pending, "/cwd", true, true, None, 1000, 60_000);
    assert_eq!(host_only["forgeWeb"], json!({"host": "h"}));
    // resolve: failure schedules retry
    let failed = resolve_forge_web_reference(&pending, "/cwd", true, false, None, 1000, 60_000);
    assert_eq!(failed["retryAtMs"], 61_000);
    assert_eq!(failed["forgeWeb"], json!({"host": "h"}));
}

// --- submitted / projected message ids ---

#[test]
fn submitted_contract() {
    use paseo_core_protocol::agent_message_submitted::{find_submitted, projected_message_ids};
    assert_eq!(
        projected_message_ids(
            &json!({"type": "user_message", "clientMessageId": "c1", "messageId": "m1"})
        ),
        vec!["c1".to_string(), "m1".to_string()]
    );
    assert_eq!(
        projected_message_ids(&json!({"type": "user_message", "messageId": "m1"})),
        vec!["m1".to_string()]
    );
    assert_eq!(
        projected_message_ids(&json!({"type": "tool_call", "callId": "paseo-agent-message:abc"})),
        vec!["abc".to_string()]
    );
    assert_eq!(
        projected_message_ids(&json!({"type": "tool_call", "callId": "paseo-change-request:xyz"})),
        vec!["xyz".to_string()]
    );
    assert_eq!(
        projected_message_ids(&json!({"type": "tool_call", "callId": "other"})),
        Vec::<String>::new()
    );
    assert_eq!(
        projected_message_ids(&json!({"type": "assistant_message", "text": "x"})),
        Vec::<String>::new()
    );

    let history = vec![
        json!({"type": "user_message", "clientMessageId": "c1", "text": "hi"}),
        json!({"type": "user_message", "text": "  padded  "}),
    ];
    let candidates = vec![
        json!({"id": "c1", "text": "hi", "source": null}),
        json!({"id": "nope", "text": "other", "source": null}),
    ];
    assert_eq!(
        find_submitted(&history, &candidates),
        vec!["c1".to_string()]
    );
    // single person-prompt fallback: last user message text (trimmed) matches
    let single = vec![json!({"id": "only", "text": "padded", "source": null})];
    assert_eq!(find_submitted(&history, &single), vec!["only".to_string()]);
    // fallback blocked when the last user message carries a clientMessageId
    let with_id = vec![
        json!({"type": "user_message", "text": "hi"}),
        json!({"type": "user_message", "clientMessageId": "c9", "text": "padded"}),
    ];
    assert_eq!(find_submitted(&with_id, &single), Vec::<String>::new());
    // fallback blocked when source is non-null
    let sourced =
        vec![json!({"id": "only", "text": "padded", "source": {"kind": "agent-message"}})];
    assert_eq!(find_submitted(&history, &sourced), Vec::<String>::new());
}

// --- finish notification body ---

#[test]
fn finish_notification_contract() {
    use paseo_core_protocol::finish_notification::{
        finish_notification_event, format_finish_notification_body,
    };
    assert_eq!(finish_notification_event("finished"), Some("finished"));
    assert_eq!(
        finish_notification_event("needs permission"),
        Some("permission-required")
    );
    assert_eq!(finish_notification_event("host removed"), Some("errored"));
    assert_eq!(finish_notification_event("bogus"), None);

    let base = json!({
        "childAgentId": "child-1",
        "serverId": "srv_1",
        "title": "Fix tests",
        "reason": "finished",
        "lastAssistantMessage": "all green",
    });
    let body = format_finish_notification_body(&base);
    assert!(body.contains("Agent child-1 (Fix tests) finished."));
    assert!(body.contains("Server: srv_1"));
    assert!(body.contains("<agent-response>\nall green\n</agent-response>"));

    let perm = json!({
        "childAgentId": "child-1",
        "serverId": "srv_1",
        "title": "Fix tests",
        "reason": "needs permission",
        "lastAssistantMessage": null,
        "permissionRequest": {"id": "req-1", "kind": "tool", "name": "Bash"},
    });
    let pbody = format_finish_notification_body(&perm);
    assert!(pbody.contains("Respond with `respond_to_permission`"));
    assert!(pbody.contains("\"requestId\": \"req-1\""));
    assert!(pbody.contains("\"agentId\": \"child-1\""));

    let removed = json!({
        "childAgentId": "child-1",
        "serverId": "srv_1",
        "title": "Fix tests",
        "reason": "host removed",
        "lastAssistantMessage": "ignored",
    });
    let r = format_finish_notification_body(&removed);
    assert!(r.contains("Host srv_1 was removed or is unavailable."));
    assert!(r.contains("reconnecting will not resume notifications"));
    assert!(!r.contains("<agent-response>"));

    let truncated = json!({
        "childAgentId": "c",
        "title": "t",
        "reason": "finished",
        "lastAssistantMessage": "a".repeat(4100),
    });
    let t = format_finish_notification_body(&truncated);
    assert!(t.contains("truncated 100 chars"));
}

// --- workspace service env ---

#[test]
fn workspace_service_env_contract() {
    use paseo_core_protocol::workspace_service_env::{
        assert_no_service_env_name_collisions, build_workspace_service_env,
        normalize_service_env_name, resolve_service_bind_host,
    };
    assert_eq!(normalize_service_env_name("app-server"), "APP_SERVER");
    assert_eq!(normalize_service_env_name("app.server"), "APP_SERVER");
    assert_eq!(normalize_service_env_name("app server"), "APP_SERVER");
    assert_eq!(normalize_service_env_name("  app server  "), "APP_SERVER");
    assert_eq!(normalize_service_env_name("über"), "BER");
    assert_eq!(resolve_service_bind_host(None), "127.0.0.1");
    assert_eq!(resolve_service_bind_host(Some("localhost")), "127.0.0.1");
    assert_eq!(resolve_service_bind_host(Some(" LOCALHOST ")), "127.0.0.1");
    assert_eq!(resolve_service_bind_host(Some("[::1]")), "127.0.0.1");
    assert_eq!(resolve_service_bind_host(Some("100.64.0.20")), "0.0.0.0");
    assert!(assert_no_service_env_name_collisions(&["a".into(), "b".into()]).is_ok());
    assert_eq!(
        assert_no_service_env_name_collisions(&["app-server".into(), "app.server".into()])
            .unwrap_err(),
        "Service env name collision for APP_SERVER: app-server, app.server"
    );
    let env = build_workspace_service_env(&json!({
        "scriptName": "web",
        "daemonListenHost": null,
        "peers": [{"scriptName": "api", "port": 4000}, {"scriptName": "web", "port": 5173}],
    }))
    .unwrap();
    assert_eq!(env.get("HOST"), Some(&json!("127.0.0.1")));
    assert_eq!(env.get("PASEO_PORT"), Some(&json!("5173")));
    assert_eq!(env.get("PASEO_URL"), Some(&json!("http://localhost:5173")));
    assert_eq!(env.get("PASEO_SERVICE_API_PORT"), Some(&json!("4000")));
    assert_eq!(
        env.get("PASEO_SERVICE_WEB_URL"),
        Some(&json!("http://localhost:5173"))
    );
    assert_eq!(
        build_workspace_service_env(
            &json!({"scriptName": "x", "daemonListenHost": null, "peers": []})
        )
        .unwrap_err(),
        "Service 'x' is missing from workspace service peers"
    );
}

// --- hub starter agent runtime ---

#[test]
fn hub_starter_agent_contract() {
    use paseo_core_protocol::hub_starter_agent::{
        available_starter_agent_providers, selected_starter_agent_runtime,
        starter_agent_provider_snapshot_state, suggested_starter_agent_choice_index,
    };
    let entries = vec![json!({
        "provider": "codex", "status": "ready", "enabled": true, "label": "Codex",
        "models": [
            {"provider": "codex", "id": "gpt-5", "label": "GPT-5", "isDefault": true},
            {"provider": "codex", "id": "gpt-5-mini", "label": "GPT-5 mini"},
        ],
        "modes": [
            {"id": "read-only", "label": "Read only"},
            {"id": "full-access", "label": "Full access"},
        ],
        "defaultModeId": "full-access",
    })];
    let providers = available_starter_agent_providers(&entries);
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0]["models"][0]["suggested"], true);
    assert_eq!(providers[0]["models"][1]["suggested"], false);
    assert_eq!(providers[0]["modes"][1]["suggested"], true);
    assert_eq!(
        selected_starter_agent_runtime(&providers[0], "gpt-5", Some("full-access")).unwrap(),
        json!({"provider": "codex", "model": "gpt-5", "mode": "full-access"})
    );
    assert_eq!(
        selected_starter_agent_runtime(&providers[0], "gpt-5", None),
        None
    );
    assert_eq!(
        selected_starter_agent_runtime(&providers[0], "nope", Some("full-access")),
        None
    );

    // unavailable/disabled/model-less providers excluded
    let excluded = vec![
        json!({"provider": "claude", "status": "unavailable", "enabled": true}),
        json!({"provider": "codex", "status": "ready", "enabled": false, "models": []}),
        json!({"provider": "opencode", "status": "ready", "enabled": true, "models": []}),
    ];
    assert_eq!(
        available_starter_agent_providers(&excluded),
        Vec::<Value>::new()
    );
    assert_eq!(
        starter_agent_provider_snapshot_state(&excluded)["kind"],
        "unavailable"
    );
    assert_eq!(
        starter_agent_provider_snapshot_state(&[])["kind"],
        "loading"
    );
    let loading = vec![json!({"provider": "claude", "status": "loading", "enabled": true})];
    assert_eq!(
        starter_agent_provider_snapshot_state(&loading)["kind"],
        "loading"
    );
    assert_eq!(
        starter_agent_provider_snapshot_state(&entries)["kind"],
        "ready"
    );

    // non-selectable models filtered; invalid default mode suggests nothing
    let filtered = vec![json!({
        "provider": "claude", "status": "ready", "enabled": true,
        "models": [{"id": "hidden", "label": "H", "isSelectable": false}, {"id": "sonnet", "label": "Sonnet", "isDefault": true}],
        "modes": [{"id": "auto", "label": "Auto"}],
        "defaultModeId": "missing",
    })];
    let fp = available_starter_agent_providers(&filtered);
    assert_eq!(fp[0]["models"].as_array().unwrap().len(), 1);
    assert_eq!(fp[0]["modes"][0]["suggested"], false);
    assert_eq!(fp[0]["label"], "claude"); // label falls back to provider id

    // mode-less runtime
    let pi = json!({"id": "pi", "label": "Pi", "models": [{"id": "default", "label": "Default", "suggested": true}], "modes": []});
    assert_eq!(
        selected_starter_agent_runtime(&pi, "default", None).unwrap(),
        json!({"provider": "pi", "model": "default"})
    );
    assert_eq!(
        selected_starter_agent_runtime(&pi, "default", Some("x")),
        None
    );
    assert_eq!(suggested_starter_agent_choice_index(&[]), None);
    assert_eq!(
        suggested_starter_agent_choice_index(&[
            json!({"suggested": false}),
            json!({"suggested": true})
        ]),
        Some(1)
    );
}

// --- create-agent intent scalars ---

#[test]
fn create_agent_intent_contract() {
    use paseo_core_protocol::create_agent_intent::{
        apply_parent_agent_label, inherit_agent_background, inherit_workspace_background,
    };
    assert!(inherit_agent_background(Some(true), None));
    assert!(!inherit_agent_background(Some(false), Some(true)));
    assert!(!inherit_agent_background(None, None));
    assert!(inherit_agent_background(None, Some(true)));
    assert_eq!(
        inherit_workspace_background(Some(false), Some(true)),
        Some(false)
    );
    assert_eq!(inherit_workspace_background(None, Some(true)), Some(true));
    assert_eq!(inherit_workspace_background(None, Some(false)), None);
    assert_eq!(inherit_workspace_background(None, None), None);

    let empty = serde_json::Map::new();
    let with_parent = apply_parent_agent_label(&empty, Some("agent-1"), false);
    assert_eq!(
        with_parent.get("paseo.parent-agent-id"),
        Some(&json!("agent-1"))
    );
    let mut seeded = serde_json::Map::new();
    seeded.insert("paseo.parent-agent-id".to_string(), json!("injected"));
    seeded.insert("keep".to_string(), json!("v"));
    let stripped = apply_parent_agent_label(&seeded, None, true);
    assert!(!stripped.contains_key("paseo.parent-agent-id"));
    assert_eq!(stripped.get("keep"), Some(&json!("v")));
}

// --- workspace automation gate (pure message) ---

#[test]
fn workspace_automation_gate_contract() {
    use paseo_core_protocol::workspace_automation_gate::{
        format_workspace_automation_blocked_message, workspace_automation_blocked_message,
    };
    let gh =
        json!({"kind":"change_request","forge":"github","number":42,"headRepository":"fork/repo"});
    assert_eq!(
        format_workspace_automation_blocked_message(&gh),
        "Scripts are blocked for PR #42 from fork/repo. Run setup to allow them."
    );
    let gl = json!({"kind":"change_request","forge":"gitlab","number":7,"headRepository":"a/b"});
    assert_eq!(
        format_workspace_automation_blocked_message(&gl),
        "Scripts are blocked for MR #7 from a/b. Run setup to allow them."
    );
    assert_eq!(
        workspace_automation_blocked_message(Some(&gh)),
        Some(format_workspace_automation_blocked_message(&gh))
    );
    assert_eq!(workspace_automation_blocked_message(None), None);
    assert_eq!(
        workspace_automation_blocked_message(Some(&Value::Null)),
        None
    );
}

// --- session authorization ---

#[test]
fn session_authorization_contract() {
    use paseo_core_protocol::session_authorization::{
        daemon_permissions, is_daemon_permission, parse_daemon_permissions,
        permissions_for_legacy_hub_scopes,
    };
    let perms = daemon_permissions();
    assert!(perms.contains(&"daemon.read".to_string()));
    assert!(perms.contains(&"hub.execute".to_string()));
    assert!(is_daemon_permission("hub.execute"));
    assert!(!is_daemon_permission("hub.execution.*"));
    assert_eq!(
        parse_daemon_permissions(&[json!("hub.execute"), json!("hub.execute")]).unwrap(),
        vec!["hub.execute".to_string()]
    );
    assert!(parse_daemon_permissions(&[json!("hub.execution.*")]).is_err());
    assert_eq!(
        permissions_for_legacy_hub_scopes(&[json!("hub.execution.*")]),
        vec!["hub.execute".to_string()]
    );
    assert!(permissions_for_legacy_hub_scopes(&[json!("*")]).is_empty());
}

// --- project key (seam: TS supplies selected_path + canonical_local_path) ---

#[test]
fn project_key_contract() {
    use paseo_core_protocol::project_key::{
        derive_project_grouping_display_name, derive_project_key, last_path_segment,
        looks_like_windows_path,
    };
    assert_eq!(
        derive_project_key(
            "/repo",
            Some("git@github.com:getpaseo/paseo.git"),
            None,
            "/repo",
            None,
        ),
        "remote:github.com/getpaseo/paseo"
    );
    assert_eq!(
        derive_project_key(
            "/repo",
            Some("https://github.com/GetPaseo/Paseo.git"),
            None,
            "/repo",
            None,
        ),
        "remote:github.com/getpaseo/paseo"
    );
    assert_eq!(
        derive_project_key(
            "/repo/packages/app",
            Some("git@github.com:getpaseo/paseo.git"),
            Some("packages/app"),
            "/repo/packages/app",
            None,
        ),
        "remote:github.com/getpaseo/paseo#subdir:packages/app"
    );
    assert_eq!(
        derive_project_key("/x", None, None, "/canon/path", Some("host-a")),
        "host:host-a:/canon/path"
    );
    assert_eq!(
        derive_project_grouping_display_name("/acme/app", None, None,),
        "app"
    );
    assert_eq!(
        derive_project_grouping_display_name(
            "/acme/repo/packages/server",
            Some("git@github.com:acme/repo.git"),
            Some("packages/server"),
        ),
        "server"
    );
    assert_eq!(last_path_segment("/a/b/c"), "c");
    assert_eq!(last_path_segment("C:\\a\\b"), "b");
    assert!(looks_like_windows_path("C:/repo"));
    assert!(looks_like_windows_path("\\\\server\\share\\x"));
    assert!(!looks_like_windows_path("/repo"));
}

// --- plugin registry pure helpers ---

#[test]
fn plugin_registry_contract() {
    use paseo_core_protocol::plugin_registry::*;
    assert_eq!(
        parse_plugin_registry_reference("omercnet/dracula", None).unwrap(),
        json!({"url":"https://plugins.paseo.sh","id":"omercnet/dracula"})
    );
    assert_eq!(
        parse_plugin_registry_reference("acme/plugin", Some("https://internal.example/registry/"))
            .unwrap(),
        json!({"url":"https://internal.example/registry","id":"acme/plugin"})
    );
    assert_eq!(
        parse_plugin_registry_reference("internal.example:8443/acme/plugin", None).unwrap(),
        json!({"url":"https://internal.example:8443","id":"acme/plugin"})
    );
    assert!(parse_plugin_registry_reference("github:acme/plugin", None).is_none());
    assert!(parse_plugin_registry_reference("npm:@acme/plugin", None).is_none());

    assert_eq!(plugin_media_kind("https://x/a.png"), "image");
    assert_eq!(plugin_media_kind("https://x/a.WebM?x=1"), "video");
    assert_eq!(plugin_known_health_grade("good"), Some("good"));
    assert_eq!(plugin_known_health_grade("stale"), None);
    assert_eq!(
        plugin_known_review_status("passed_with_notes"),
        Some("passed_with_notes")
    );
    assert_eq!(plugin_health_score("low"), 1);
    assert_eq!(plugin_health_tone("fair"), "warning");
    assert_eq!(plugin_review_tone("unreviewed"), "danger");

    assert_eq!(
        plugin_safe_https_url(Some("https://example.com/docs")),
        Some("https://example.com/docs".to_string())
    );
    assert_eq!(plugin_safe_https_url(Some("http://example.com")), None);
    assert_eq!(plugin_safe_https_url(Some("javascript:alert(1)")), None);

    let links = plugin_safe_links(
        &json!({"links":[{"label":"Docs","url":"https://example.com","icon":"book"},{"label":"Bad","url":"javascript:x"}]}),
    );
    assert_eq!(links.len(), 1);
    assert_eq!(links[0]["label"], "Docs");

    assert_eq!(
        normalize_plugin_funding_platform(Some("GITHUB"), Some("https://github.com/sponsors/acme")),
        Some("github")
    );
    assert_eq!(
        normalize_plugin_funding_platform(Some("KO_FI"), None),
        Some("kofi")
    );
    assert_eq!(
        normalize_plugin_funding_platform(
            Some("CUSTOM"),
            Some("https://www.paypal.com/paypalme/acme")
        ),
        Some("paypal")
    );
    assert_eq!(
        normalize_plugin_funding_platform(None, Some("https://paypal.me/acme")),
        Some("paypal")
    );
    assert_eq!(
        normalize_plugin_funding_platform(Some("individual"), Some("https://ko-fi.com/acme")),
        Some("kofi")
    );
    assert_eq!(
        normalize_plugin_funding_platform(Some("CUSTOM"), Some("https://ifdian.net/a/xrsec")),
        None
    );
    assert_eq!(
        normalize_plugin_funding_platform(Some("constructor"), Some("https://example.com/sponsor")),
        None
    );
    assert_eq!(
        normalize_plugin_funding_platform(Some("toString"), Some("https://ko-fi.com/acme")),
        Some("kofi")
    );

    let funding = plugin_funding_links(&json!({"funding":[
        {"platform":"GITHUB","url":"https://github.com/sponsors/Acme/","label":"  Sponsor  "},
        {"platform":"github","url":"https://www.github.com/sponsors/acme"},
        {"platform":"CUSTOM","url":"https://www.paypal.com/paypalme/acme"},
        {"platform":"CUSTOM","url":"https://ifdian.net/a/xrsec"},
        {"url":"https://buymeacoff.ee/acme","label":"   "}
    ]}));
    assert_eq!(funding.len(), 4);
    assert_eq!(funding[0]["label"], "Sponsor");
    assert_eq!(funding[1]["platform"], "paypal");
    assert_eq!(funding[2].get("platform"), None);
    assert_eq!(funding[3]["platform"], "buymeacoffee");
    assert_eq!(funding[3].get("label"), None);

    assert_eq!(
        plugin_report_bug_url("https://github.com/acme/monorepo/tree/HEAD/packages/theme"),
        Some("https://github.com/acme/monorepo/issues/new".to_string())
    );
    assert_eq!(
        plugin_releases_url("https://github.com/acme/monorepo/tree/HEAD/packages/theme"),
        Some("https://github.com/acme/monorepo/releases".to_string())
    );
    assert_eq!(plugin_report_bug_url("https://gitlab.com/acme/theme"), None);
    assert_eq!(
        plugin_revision_destination_kind(&json!({"kind":"npm"})),
        "npm"
    );
    assert_eq!(
        plugin_revision_destination_kind(
            &json!({"kind":"git","tag":"v1.0.0","commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
        ),
        "release"
    );
    assert_eq!(
        plugin_revision_destination_kind(
            &json!({"kind":"git","commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
        ),
        "commit"
    );
    assert_eq!(
        plugin_revision_destination_kind(&json!({"kind":"oci"})),
        "source"
    );
    assert_eq!(
        plugin_revision_badge(&json!({"kind":"git","tag":"v1.0.0","commit":"1234567890"})),
        "git · 1234567"
    );
    assert_eq!(plugin_revision_badge(&json!({"kind":"npm"})), "npm");
    assert_eq!(
        plugin_author_count(
            &[
                json!({"id":"alice/a"}),
                json!({"id":"alice/b"}),
                json!({"id":"bob/c"})
            ],
            "alice"
        ),
        2
    );

    let glance = plugin_scorecard_glance(&json!({}), None);
    assert_eq!(glance, json!({}));
    let glance2 = plugin_scorecard_glance(
        &json!({"scorecardSummary":{"health":{"grade":"good"}}}),
        Some(
            &json!({"review":{"status":"passed_with_notes","score":3,"notes":[{"id":"n1","summary":"Caveat"}],"passed":[],"capabilities":[]}}),
        ),
    );
    assert_eq!(glance2["health"]["score"], 3);
    assert_eq!(glance2["review"]["tone"], "warning");
    assert_eq!(plugin_review_note_count(&json!({}), None), 0);

    let related = select_related_plugins(
        &[
            json!({"id":"alice/radar","categories":["git","sidebar"],"installs":500}),
            json!({"id":"bob/theme","categories":["themes"],"installs":5000}),
            json!({"id":"alice/other","categories":["themes"],"installs":10}),
            json!({"id":"carol/git-ui","categories":["git","sidebar"],"installs":200}),
            json!({"id":"dave/git-only","categories":["git"],"installs":900}),
        ],
        &json!({"id":"alice/radar","categories":["git","sidebar"],"installs":500}),
        Some(3),
        None,
    );
    let ids: Vec<String> = related
        .iter()
        .map(|v| v["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids, vec!["carol/git-ui", "dave/git-only", "alice/other"]);

    let revs = plugin_revisions(&json!({
        "artifact":{"kind":"git","commit":"0123456789abcdef0123456789abcdef01234567"},
        "repository":{"url":"https://github.com/acme/theme"},
        "updatedAt":"2026-11-27T00:00:00.000Z"
    }));
    assert_eq!(revs.len(), 1);
    assert_eq!(revs[0]["label"], "0123456");
    assert_eq!(
        revs[0]["url"],
        "https://github.com/acme/theme/commit/0123456789abcdef0123456789abcdef01234567"
    );
}

// --- plugin source reference ---

#[test]
fn plugin_source_reference_contract() {
    use paseo_core_protocol::plugin_source_reference::*;
    assert!(is_portable_relative_plugin_path("."));
    assert!(is_portable_relative_plugin_path("plugins/review"));
    assert!(!is_portable_relative_plugin_path("/abs"));
    assert!(!is_portable_relative_plugin_path("C:/abs"));
    assert!(!is_portable_relative_plugin_path("..\\evil"));

    assert_eq!(
        parse_plugin_source_reference("./owner/slug"),
        json!({"kind":"directory","source":"./owner/slug"})
    );
    assert_eq!(
        parse_plugin_source_reference("npm:review@1.2.0:nested"),
        json!({"kind":"managed","source":"npm:review@1.2.0","pluginPath":"nested"})
    );
    assert_eq!(
        parse_plugin_source_reference("owner/repository"),
        json!({"kind":"managed","source":"owner/repository"})
    );
    assert_eq!(
        parse_plugin_source_reference("git:git@example.test:owner/repository.git"),
        json!({"kind":"managed","source":"git:git@example.test:owner/repository.git"})
    );
    assert_eq!(
        parse_plugin_source_reference("plugins.example.com:8443/owner/slug"),
        json!({"kind":"managed","source":"plugins.example.com:8443/owner/slug"})
    );
    assert_eq!(
        format_plugin_source_reference("github:acme/repo", Some("plugins/main")).unwrap(),
        "github:acme/repo:plugins/main"
    );
    assert!(format_plugin_source_reference("x", Some("/abs")).is_err());

    assert_eq!(
        format_plugin_identity(&json!({"kind":"directory","path":"/tmp/x"})),
        "/tmp/x"
    );
    assert_eq!(
        format_plugin_identity(
            &json!({"kind":"managed","registry":{"url":"https://plugins.paseo.sh","id":"omercnet/dracula"}})
        ),
        "plugins.paseo.sh/omercnet/dracula"
    );
    assert_eq!(
        format_plugin_identity(&json!({"kind":"npm","packageName":"review","pluginPath":"."})),
        "npm:review"
    );
    assert_eq!(
        format_plugin_installation(
            &json!({"identity":{"kind":"git","remote":"https://github.com/acme/theme"},"currentRevision":"0123456789abcdef"})
        ),
        "git:https://github.com/acme/theme:undefined · 0123456789ab"
    );
}

// --- session admission decision ---

#[test]
fn session_admission_contract() {
    use paseo_core_protocol::session_admission::decide_session_admission;
    // localCredential checked first, even without passwordHash.
    assert_eq!(
        decide_session_admission(Some("localCredential"), false, true, None),
        json!({"kind":"admission","authMethod":"local_credential"})
    );
    assert_eq!(
        decide_session_admission(Some("localCredential"), true, false, None),
        json!({"kind":"rejection","reason":"incorrect_password"})
    );
    assert_eq!(
        decide_session_admission(Some("localCredential"), false, false, None),
        json!({"kind":"admission","authMethod":"unprotected"})
    );
    // no password hash -> unprotected
    assert_eq!(
        decide_session_admission(None, false, false, None),
        json!({"kind":"admission","authMethod":"unprotected"})
    );
    assert_eq!(
        decide_session_admission(None, true, false, None),
        json!({"kind":"rejection","reason":"password_required"})
    );
    assert_eq!(
        decide_session_admission(
            Some("password"),
            true,
            false,
            Some(&json!({"ok":true,"throttled":false}))
        ),
        json!({"kind":"admission","authMethod":"password"})
    );
    assert_eq!(
        decide_session_admission(
            Some("password"),
            true,
            false,
            Some(&json!({"ok":false,"throttled":false}))
        ),
        json!({"kind":"rejection","reason":"incorrect_password"})
    );
    assert_eq!(
        decide_session_admission(
            Some("password"),
            true,
            false,
            Some(&json!({"ok":true,"throttled":true}))
        ),
        json!({"kind":"rejection","reason":"throttled"})
    );
    assert_eq!(
        decide_session_admission(Some("password"), true, false, None),
        json!({"kind":"compare_password"})
    );
    assert_eq!(
        decide_session_admission(Some("token"), true, false, None),
        json!({"kind":"rejection","reason":"incorrect_password"})
    );
}

// --- fetch-page pure core ---

#[test]
fn fetch_page_contract() {
    use paseo_core_protocol::fetch_page::compute_fetch_page;
    let history = json!({"epoch":"e1","minSeq":10,"nextSeq":100,"retirementCount":3,"activeSegmentStartSeq":50});
    let selection = json!({"hasOlder":true,"hasNewer":false,"startSeq":80,"endSeq":99,"entries":[],"retirements":[]});

    let tail = compute_fetch_page(&history, &json!({}), &selection);
    assert_eq!(tail["direction"], "tail");
    assert_eq!(tail["reset"], false);
    assert_eq!(tail["staleCursor"], false);
    assert_eq!(tail["gap"], false);
    assert_eq!(
        tail["window"],
        json!({"minSeq":10,"maxSeq":99,"nextSeq":100})
    );
    assert_eq!(tail["pageOptions"]["direction"], "tail");
    assert_eq!(tail["pageOptions"]["limit"], 200);
    assert_eq!(
        tail["pageOptions"]["bounds"],
        json!({"minSeq":10,"maxSeq":99,"nextSeq":100})
    );

    let stale_epoch = compute_fetch_page(
        &history,
        &json!({"direction":"after","cursor":{"epoch":"old","seq":50}}),
        &selection,
    );
    assert_eq!(stale_epoch["staleCursor"], true);
    assert_eq!(stale_epoch["reset"], true);
    assert_eq!(stale_epoch["pageOptions"]["direction"], "tail");

    let stale_ret = compute_fetch_page(
        &history,
        &json!({"direction":"after","cursor":{"epoch":"e1","seq":50,"retirementCount":2}}),
        &selection,
    );
    assert_eq!(stale_ret["staleCursor"], true);
    assert_eq!(stale_ret["reset"], true);

    let gap_low = compute_fetch_page(
        &history,
        &json!({"direction":"after","cursor":{"epoch":"e1","seq":5}}),
        &selection,
    );
    assert_eq!(gap_low["gap"], true);
    assert_eq!(gap_low["reset"], true);

    let gap_high = compute_fetch_page(
        &history,
        &json!({"direction":"after","cursor":{"epoch":"e1","seq":150}}),
        &selection,
    );
    assert_eq!(gap_high["gap"], true);

    let ok_after = compute_fetch_page(
        &history,
        &json!({"direction":"after","cursor":{"epoch":"e1","seq":50},"limit":10}),
        &selection,
    );
    assert_eq!(ok_after["reset"], false);
    assert_eq!(ok_after["pageOptions"]["direction"], "after");
    assert_eq!(ok_after["pageOptions"]["cursorSeq"], 50);
    assert_eq!(ok_after["pageOptions"]["limit"], 10);
}

// --- cli table layout core ---

#[test]
fn cli_table_contract() {
    use paseo_core_protocol::cli_table::{
        calculate_widths, pad_cell, render_plain_table, strip_ansi, visible_len,
    };
    assert_eq!(strip_ansi("\x1b[31mred\x1b[0m"), "red");
    assert_eq!(strip_ansi("\x1b[1m\x1b[32mgreen\x1b[0m"), "green");
    assert_eq!(visible_len("\x1b[31mred\x1b[0m"), 3);
    assert_eq!(pad_cell("ab", 5, "left"), "ab   ");
    assert_eq!(pad_cell("ab", 5, "right"), "   ab");
    assert_eq!(pad_cell("ab", 5, "center"), " ab  ");
    assert_eq!(
        pad_cell("\x1b[31mab\x1b[0m", 5, "left"),
        "\x1b[31mab\x1b[0m   "
    );

    let widths = calculate_widths(
        &["ID".to_string(), "Name".to_string()],
        &[
            vec!["1".to_string(), "alice".to_string()],
            vec!["22".to_string(), "bo".to_string()],
        ],
        &[None, Some(2)],
        true,
    );
    assert_eq!(widths, vec![2, 5]);

    let out = render_plain_table(
        &["ID".to_string(), "Name".to_string()],
        &[
            vec!["1".to_string(), "alice".to_string()],
            vec!["22".to_string(), "bo".to_string()],
        ],
        &["left".to_string(), "left".to_string()],
        &[None, None],
        true,
    );
    assert_eq!(out, "ID  Name \n1   alice\n22  bo   ");
    assert_eq!(render_plain_table(&[], &[], &[], &[], true), "");
}

// --- collection reducer fold core ---

#[test]
fn collection_reducer_contract() {
    use paseo_core_protocol::collection_reducer::{
        apply_delta_with_field, apply_snapshot_with_field,
    };
    let snap = apply_snapshot_with_field(
        &[
            json!({"seq":1,"value":{"id":"a","v":1}}),
            json!({"seq":1,"value":{"id":"b","v":1}}),
        ],
        &json!("meta0"),
        "id",
    );
    assert_eq!(snap["meta"], "meta0");
    assert_eq!(snap["byId"]["a"]["v"], 1);
    assert_eq!(snap["seqById"]["a"], 1);

    let next = apply_delta_with_field(
        &snap,
        &json!({
            "removals":[{"id":"a","seq":2}],
            "upserts":[{"seq":2,"value":{"id":"b","v":2}}]
        }),
        "id",
    );
    assert_eq!(next["byId"].get("a"), None);
    assert_eq!(next["byId"]["b"]["v"], 2);
    assert_eq!(next["meta"], "meta0");

    // stale upsert ignored (seq not newer)
    let stale = apply_delta_with_field(
        &next,
        &json!({"removals":[],"upserts":[{"seq":1,"value":{"id":"b","v":99}}]}),
        "id",
    );
    assert_eq!(stale["byId"]["b"]["v"], 2);

    // meta replaces when present
    let with_meta = apply_delta_with_field(
        &next,
        &json!({"removals":[],"upserts":[],"meta":"meta1"}),
        "id",
    );
    assert_eq!(with_meta["meta"], "meta1");

    // no change + no meta -> same contents
    let noop = apply_delta_with_field(&next, &json!({"removals":[],"upserts":[]}), "id");
    assert_eq!(noop["byId"], next["byId"]);
}

// --- pagination cursor codec ---

#[test]
fn pagination_cursor_contract() {
    use paseo_core_protocol::pagination_cursor::{decode_cursor, encode_cursor};
    let sort = json!([
        {"key":"updated_at","direction":"desc"},
        {"key":"title","direction":"asc"}
    ]);
    let values = json!({"updated_at":200,"title":"first"});
    let token = encode_cursor(&sort, &values, "agent-1");
    let decoded = decode_cursor(
        &token,
        &sort,
        &["created_at".into(), "title".into(), "updated_at".into()],
        "things",
    )
    .unwrap();
    assert_eq!(decoded["id"], "agent-1");
    assert_eq!(decoded["sort"], sort);
    assert_eq!(decoded["values"], values);

    let bad = decode_cursor(
        "@@@",
        &sort,
        &["title".into(), "updated_at".into()],
        "things",
    );
    assert!(bad.unwrap_err().contains("Invalid things cursor"));

    let flipped = encode_cursor(
        &json!([{"key":"updated_at","direction":"asc"},{"key":"title","direction":"asc"}]),
        &values,
        "x",
    );
    let mismatch = decode_cursor(
        &flipped,
        &sort,
        &["title".into(), "updated_at".into()],
        "things",
    );
    assert!(mismatch
        .unwrap_err()
        .contains("cursor does not match current sort"));
}

// --- ssh transport ---

#[test]
fn ssh_transport_contract() {
    use paseo_core_protocol::ssh_transport::{
        build_ssh_tunnel_args, parse_ssh_transport_uri, serialize_ssh_transport_uri, validate_port,
        validate_ssh_host,
    };

    assert_eq!(validate_ssh_host("build-box").unwrap(), "build-box");
    assert!(validate_ssh_host("").is_err());
    assert!(validate_ssh_host("-oProxyCommand=bad").is_err());
    assert!(validate_ssh_host("bad host").is_err());
    assert_eq!(validate_port(&json!("6767"), "Daemon port").unwrap(), 6767);
    assert!(validate_port(&json!(0), "Daemon port").is_err());

    let p = parse_ssh_transport_uri("ssh://deploy@example.com:2222").unwrap();
    assert_eq!(p["host"], "deploy@example.com");
    assert_eq!(p["sshPort"], 2222);
    assert_eq!(p["daemonPort"], 6767);

    let p2 = parse_ssh_transport_uri("ssh://build-box?daemonPort=7777").unwrap();
    assert_eq!(p2["host"], "build-box");
    assert!(p2.get("sshPort").is_none() || p2["sshPort"].is_null());
    assert_eq!(p2["daemonPort"], 7777);

    let p3 = parse_ssh_transport_uri("ssh://deploy@[2001:db8::1]:2222").unwrap();
    assert_eq!(p3["host"], "deploy@2001:db8::1");

    for bad in [
        "http://build-box",
        "ssh://build-box/path",
        "ssh://build-box?unknown=true",
        "ssh://build-box?daemonPort=0",
        "ssh://user:secret@build-box",
    ] {
        assert!(parse_ssh_transport_uri(bad).is_err(), "should reject {bad}");
    }

    let args =
        build_ssh_tunnel_args(&json!({"host":"deploy@build-box","sshPort":2222,"daemonPort":7777}))
            .unwrap();
    assert_eq!(
        args,
        vec![
            "-T",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            "-o",
            "ClearAllForwardings=yes",
            "-o",
            "ExitOnForwardFailure=yes",
            "-p",
            "2222",
            "-W",
            "127.0.0.1:7777",
            "deploy@build-box"
        ]
    );

    let cases = vec![
        (
            json!({"host":"build-box","daemonPort":6767}),
            "ssh://build-box",
        ),
        (
            json!({"host":"deploy@example.com","sshPort":2222,"daemonPort":7777}),
            "ssh://deploy@example.com:2222?daemonPort=7777",
        ),
        (
            json!({"host":"::1","sshPort":2222,"daemonPort":6767}),
            "ssh://[::1]:2222",
        ),
        (
            json!({"host":"[::1]","sshPort":2222,"daemonPort":6767}),
            "ssh://[::1]:2222",
        ),
        (
            json!({"host":"me@[::1]","daemonPort":7000}),
            "ssh://me@[::1]?daemonPort=7000",
        ),
        (
            json!({"host":"me@fe80::1","daemonPort":6767}),
            "ssh://me@[fe80::1]",
        ),
        (
            json!({"host":"first.last+ci@box","daemonPort":6767}),
            "ssh://first.last%2Bci@box",
        ),
    ];
    for (target, uri) in cases {
        let ser = serialize_ssh_transport_uri(&target).unwrap();
        assert_eq!(ser, uri);
        let parsed = parse_ssh_transport_uri(&ser).unwrap();
        let round = serialize_ssh_transport_uri(&parsed).unwrap();
        assert_eq!(round, uri);
    }
}

// --- option controls COMPAT(featureValues) ---

#[test]
fn option_controls_contract() {
    use paseo_core_protocol::option_controls::{
        controls_from_features, features_from_controls, options_from_features,
    };

    let controls = json!([
        {"type":"toggle","key":"autoApprove","label":"Auto approve","defaultValue":false},
        {"type":"select","key":"model","label":"Model","defaultValue":"gpt-4","choices":[
            {"value":"gpt-4","label":"GPT-4","description":"default"},
            {"value":"o3","label":"o3"}
        ]}
    ]);
    let options = json!({"autoApprove":true,"model":"o3"});
    let features = features_from_controls(Some(&controls), Some(&options));
    assert_eq!(features.len(), 2);
    assert_eq!(features[0]["id"], "autoApprove");
    assert_eq!(features[0]["value"], true);
    assert_eq!(features[1]["id"], "model");
    assert_eq!(features[1]["value"], "o3");
    assert_eq!(features[1]["options"][0]["isDefault"], true);

    // defaults when missing
    let defaults = features_from_controls(Some(&controls), Some(&json!({})));
    assert_eq!(defaults[0]["value"], false);
    assert_eq!(defaults[1]["value"], "gpt-4");

    // reverse
    let back = controls_from_features(Some(&json!(features)));
    assert_eq!(back[0]["key"], "autoApprove");
    assert_eq!(back[1]["defaultValue"], "gpt-4");
    assert_eq!(back[1]["choices"][0]["value"], "gpt-4");

    let opts = options_from_features(Some(&json!(features)));
    assert_eq!(opts["autoApprove"], true);
    assert_eq!(opts["model"], "o3");
}

// --- server agent/option-controls compat helpers ---

#[test]
fn agent_option_controls_contract() {
    use paseo_core_protocol::option_controls::{
        apply_provider_options_patch, convert_legacy_claude_ultracode, convert_legacy_options,
        fold_feature_values, fold_hook_feature_values, resolve_adapter,
    };
    use std::collections::BTreeMap;

    // convertLegacyClaudeUltracode
    let cfg =
        json!({"provider":"claude","thinkingOptionId":"ultracode","providerOptions":{"keep":1}});
    let out = convert_legacy_claude_ultracode(&cfg, None);
    assert_eq!(out["thinkingOptionId"], "xhigh");
    assert_eq!(out["providerOptions"]["ultracode"], true);
    assert_eq!(out["providerOptions"]["keep"], 1);
    assert_eq!(convert_legacy_claude_ultracode(&cfg, Some("codex")), cfg);

    // applyProviderOptionsPatch: replace + null deletes
    let patched =
        apply_provider_options_patch(Some(&json!({"a":1,"b":2})), &json!({"b":null,"c":3}));
    assert_eq!(patched, json!({"a":1,"c":3}));

    // convertLegacyOptions: codex fast_mode -> service_tier
    assert_eq!(
        convert_legacy_options(
            Some("codex"),
            Some(&json!({"fast_mode":true,"plan_mode":true}))
        )
        .unwrap(),
        Some(json!({"plan_mode":true,"service_tier":"fast"}))
    );
    assert_eq!(
        convert_legacy_options(
            Some("codex"),
            Some(&json!({"service_tier":"default","fast_mode":true}))
        )
        .unwrap(),
        Some(json!({"service_tier":"default"}))
    );
    assert_eq!(
        convert_legacy_options(Some("codex"), Some(&json!({"fast_mode":"yes"}))),
        Err("Codex fast_mode must be true, false or null".to_string())
    );
    assert_eq!(
        convert_legacy_options(Some("claude"), Some(&json!({"fast_mode":true}))).unwrap(),
        Some(json!({"fast_mode":true}))
    );

    // resolveAdapter chain + cycle
    let mut ext: BTreeMap<String, Option<String>> = BTreeMap::new();
    ext.insert("mine".into(), Some("codex".into()));
    ext.insert("codex".into(), None);
    assert_eq!(resolve_adapter("mine", &ext), "codex");
    ext.insert("codex".into(), Some("mine".into()));
    assert_eq!(resolve_adapter("mine", &ext), "codex");

    // foldFeatureValues: providerOptions win
    let folded = fold_feature_values(&json!({
        "providerOptions":{"a":"opts"},
        "featureValues":{"a":"fv","b":2}
    }));
    assert_eq!(folded, json!({"providerOptions":{"a":"opts","b":2}}));

    // foldHookFeatureValues: hook replaced speed via fast_mode (converted seam)
    let hook = fold_hook_feature_values(
        &json!({"providerOptions":{"service_tier":"default"},"featureValues":{"fast_mode":true}}),
        Some(&json!({"service_tier":"default"})),
        Some(&json!({"service_tier":"fast"})),
    );
    assert_eq!(hook["providerOptions"], json!({"service_tier":"fast"}));
}

// --- paseo tool presentation index helpers ---

#[test]
fn paseo_tool_presentation_index_contract() {
    use paseo_core_protocol::activity_curator::{
        build_paseo_tool_display, get_paseo_tool_action_label, get_paseo_tool_target_agent_id,
        paseo_tool_names,
    };

    let detail = serde_json::json!({"type":"unknown","input":{"agentId":"agt_1","prompt":"Fix it"},"output":null});
    let disp = build_paseo_tool_display("mcp__paseo__send_agent_prompt", &detail, None).unwrap();
    assert_eq!(disp["displayName"], "Send message");
    assert_eq!(disp["summary"], "Fix it");

    let label = get_paseo_tool_action_label("paseo.kill_agent").unwrap();
    assert_eq!(label, "Killed agent");
    assert_eq!(get_paseo_tool_action_label("Bash"), None);
    assert_eq!(
        get_paseo_tool_action_label("mcp__paseo__brand_new_tool").unwrap(),
        "Brand new tool"
    );

    assert_eq!(
        get_paseo_tool_target_agent_id("paseo.cancel_agent", Some(&detail)).as_deref(),
        Some("agt_1")
    );
    assert_eq!(get_paseo_tool_target_agent_id("Bash", Some(&detail)), None);

    let names = paseo_tool_names();
    assert!(names.contains(&"send_agent_prompt".to_string()));
    assert!(names
        .iter()
        .all(|n| n.chars().all(|c| c.is_ascii_lowercase() || c == '_')));
}

// --- terminal restore policy ---

#[test]
fn terminal_restore_contract() {
    use paseo_core_protocol::terminal_restore::{
        resolve_restore_after_output_overflow, resolve_terminal_restore_snapshot_options,
        MAX_CLIENT_BUFFERED_BYTES, MAX_TERMINAL_OUTPUT_FRAME_BYTES,
    };
    assert_eq!(MAX_TERMINAL_OUTPUT_FRAME_BYTES, 256 * 1024);
    assert_eq!(MAX_CLIENT_BUFFERED_BYTES, 4 * 1024 * 1024);

    assert_eq!(
        resolve_restore_after_output_overflow(None),
        json!({"mode":"visible-snapshot","scrollbackLines":500})
    );
    assert_eq!(
        resolve_restore_after_output_overflow(Some(&json!({"scrollbackLines": 999}))),
        json!({"mode":"visible-snapshot","scrollbackLines":500})
    );
    assert_eq!(
        resolve_restore_after_output_overflow(Some(&json!({"scrollbackLines": 20}))),
        json!({"mode":"visible-snapshot","scrollbackLines":20})
    );

    assert_eq!(
        resolve_terminal_restore_snapshot_options(&json!({"mode":"live"}), true),
        Some(Value::Null)
    );
    assert_eq!(
        resolve_terminal_restore_snapshot_options(
            &json!({"mode":"full-snapshot","scrollbackLines":10}),
            true
        ),
        Some(json!({"scrollbackLines":10}))
    );
    assert_eq!(
        resolve_terminal_restore_snapshot_options(&json!({"mode":"full-snapshot"}), true),
        Some(json!({}))
    );
    assert_eq!(
        resolve_terminal_restore_snapshot_options(&json!({"mode":"full-snapshot"}), false),
        None
    );
    assert_eq!(
        resolve_terminal_restore_snapshot_options(&json!({"mode":"visible-snapshot"}), true),
        Some(json!({"scrollbackLines":200}))
    );
    assert_eq!(
        resolve_terminal_restore_snapshot_options(
            &json!({"mode":"visible-snapshot","scrollbackLines":999}),
            false
        ),
        Some(json!({"scrollbackLines":500}))
    );
}

// --- sortable pager ---

#[test]
fn sortable_pager_contract() {
    use paseo_core_protocol::sortable_pager::{compare_values, normalize_sort};
    let def = json!([{"key":"updated_at","direction":"desc"}]);
    assert_eq!(normalize_sort(None, &def), def.as_array().unwrap().clone());
    assert_eq!(
        normalize_sort(Some(&json!([])), &def),
        def.as_array().unwrap().clone()
    );
    let sort = json!([{"key":"a","direction":"asc"},{"key":"a","direction":"desc"},{"key":"b","direction":"asc"}]);
    let norm = normalize_sort(Some(&sort), &def);
    assert_eq!(norm.len(), 2);
    assert_eq!(norm[0]["key"], "a");
    assert_eq!(norm[1]["key"], "b");

    assert_eq!(compare_values(&json!(1), &json!(2)), -1);
    assert_eq!(compare_values(&json!(2), &json!(1)), 1);
    assert_eq!(compare_values(&json!(1), &json!(1)), 0);
    assert_eq!(compare_values(&Value::Null, &json!(1)), -1);
    assert_eq!(compare_values(&json!(1), &Value::Null), 1);
    assert_eq!(compare_values(&json!("a"), &json!("b")), -1);
}

// --- connection offer wire ---

#[test]
fn connection_offer_contract() {
    use paseo_core_protocol::connection_offer::{
        parse_connection_offer, parse_connection_offer_from_url,
    };
    let offer = json!({
        "v":2,
        "serverId":"srv1",
        "daemonPublicKeyB64":"abc123",
        "relay":{"endpoint":"wss://relay.example","useTls":true},
        "minimumSecurityMode":"protected"
    });
    assert_eq!(parse_connection_offer(&offer).unwrap(), offer);

    let no_optional =
        json!({"v":2,"serverId":"s","daemonPublicKeyB64":"k","relay":{"endpoint":"wss://r"}});
    assert_eq!(parse_connection_offer(&no_optional).unwrap(), no_optional);

    assert!(parse_connection_offer(&json!({"v":1}))
        .unwrap_err()
        .contains("Unsupported connection offer version"));
    assert!(parse_connection_offer(
        &json!({"v":2,"serverId":"","daemonPublicKeyB64":"k","relay":{"endpoint":"wss://r"}})
    )
    .is_err());
    assert!(parse_connection_offer(&Value::Array(vec![]))
        .unwrap_err()
        .contains("Invalid connection offer payload"));

    // url roundtrip: encode with same base64url as TS (no padding handling beyond our decoder)
    let encoded = {
        let text = serde_json::to_string(&offer).unwrap();
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let bytes = text.as_bytes();
        let mut out = String::new();
        let mut i = 0;
        while i + 3 <= bytes.len() {
            let n = ((bytes[i] as u32) << 16) | ((bytes[i + 1] as u32) << 8) | bytes[i + 2] as u32;
            out.push(ALPHABET[(n >> 18) as usize & 63] as char);
            out.push(ALPHABET[(n >> 12) as usize & 63] as char);
            out.push(ALPHABET[(n >> 6) as usize & 63] as char);
            out.push(ALPHABET[n as usize & 63] as char);
            i += 3;
        }
        let rem = bytes.len() - i;
        if rem == 1 {
            let n = (bytes[i] as u32) << 16;
            out.push(ALPHABET[(n >> 18) as usize & 63] as char);
            out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        } else if rem == 2 {
            let n = ((bytes[i] as u32) << 16) | ((bytes[i + 1] as u32) << 8);
            out.push(ALPHABET[(n >> 18) as usize & 63] as char);
            out.push(ALPHABET[(n >> 12) as usize & 63] as char);
            out.push(ALPHABET[(n >> 6) as usize & 63] as char);
        }
        out
    };
    let url = format!("https://app.paseo.sh/#offer={encoded}");
    assert_eq!(
        parse_connection_offer_from_url(&url).unwrap(),
        Some(offer.clone())
    );
    assert_eq!(
        parse_connection_offer_from_url("https://app.paseo.sh/").unwrap(),
        None
    );
    assert_eq!(parse_connection_offer_from_url("").unwrap(), None);
}

// --- notification preferences ---

#[test]
fn notification_preferences_contract() {
    use paseo_core_protocol::notification_preferences::{
        default_notification_preferences, normalize_notification_preferences,
        should_deliver_notification,
    };
    let d = default_notification_preferences();
    assert_eq!(d["enabled"], true);
    assert_eq!(d["events"]["agentFinished"], false);
    assert_eq!(d["plugins"]["muted"], json!([]));

    let n = normalize_notification_preferences(Some(&json!({
        "enabled": false,
        "events": {"agentFinished": true},
        "plugins": {"muted": [" z ", "a", "z", ""]}
    })));
    assert_eq!(n["enabled"], false);
    assert_eq!(n["events"]["agentFinished"], true);
    assert_eq!(n["events"]["agentPermission"], true); // default preserved
    assert_eq!(n["plugins"]["muted"], json!(["a", "z"]));

    let prefs = default_notification_preferences();
    assert!(should_deliver_notification(
        &prefs,
        &json!({"kind":"agent","reason":"permission"})
    ));
    assert!(!should_deliver_notification(
        &prefs,
        &json!({"kind":"agent","reason":"finished"})
    ));
    assert!(should_deliver_notification(
        &prefs,
        &json!({"kind":"terminal","reason":"needs_input"})
    ));
    assert!(!should_deliver_notification(
        &json!({"enabled":false,"events":{},"plugins":{"enabled":true,"muted":[]}}),
        &json!({"kind":"agent","reason":"permission"})
    ));
    assert!(
        should_deliver_notification(&prefs, &json!({"kind":"plugin","pluginId":"x"}))
    ); // enabled+not muted
}

// --- agent attention notification (pure parts) ---

#[test]
fn agent_attention_notification_contract() {
    use paseo_core_protocol::agent_attention_notification::{
        build_agent_attention_notification_payload, build_notification_preview,
        strip_markdown_to_text,
    };
    assert_eq!(strip_markdown_to_text("**hi** `code`"), "hi code");
    assert_eq!(
        build_notification_preview(Some("  Hello   **world**  ")),
        Some("Hello world".to_string())
    );
    assert_eq!(build_notification_preview(Some("   ")), None);

    let p = build_agent_attention_notification_payload("finished", "s1", "w1", "a1", Some("done"));
    assert_eq!(p["title"], "Agent finished");
    assert_eq!(p["body"], "done");
    assert_eq!(p["data"]["agentId"], "a1");
    let p2 = build_agent_attention_notification_payload("error", "s1", "w1", "a1", None);
    assert_eq!(p2["title"], "Agent needs attention");
    assert_eq!(p2["body"], "Encountered an error.");
}

// --- plugin refs ---

#[test]
fn plugin_refs_contract() {
    use paseo_core_protocol::plugin_refs::{
        agent_ref, make_ref, project_ref, terminal_ref, workspace_ref,
    };
    let r = make_ref("workspace", "host1", "ws1");
    assert_eq!(r.key, "workspace:host1:ws1");
    assert_eq!(r.kind, "workspace");
    assert_eq!(workspace_ref("h", "w").key, "workspace:h:w");
    assert_eq!(agent_ref("h", "a").kind, "agent");
    assert_eq!(project_ref("h", "p").key, "project:h:p");
    assert_eq!(terminal_ref("h", "t").kind, "terminal");
}

// --- provider snapshot codec ---

#[test]
fn provider_snapshot_codec_contract() {
    use paseo_core_protocol::provider_snapshot_codec::{
        compact_provider_snapshot, expand_provider_snapshot,
    };
    let thinking = vec![
        serde_json::json!({"id":"off","label":"Off"}),
        serde_json::json!({"id":"high","label":"High","isDefault":true}),
    ];
    let entry = serde_json::json!({
        "provider":"pi","status":"ready","enabled":true,
        "models":[
            {"provider":"pi","id":"m1","label":"A","thinkingOptions":thinking,"defaultThinkingOptionId":"high"},
            {"provider":"pi","id":"m2","label":"B","thinkingOptions":thinking.clone(),"defaultThinkingOptionId":"high"}
        ]
    });
    let compact = compact_provider_snapshot(vec![entry.clone()]);
    assert_eq!(compact.thinking_sets.len(), 1);
    assert_eq!(compact.entries[0]["models"][0]["thinkingSet"], 0);
    assert_eq!(compact.entries[0]["models"][1]["thinkingSet"], 0);
    assert!(compact.entries[0]["models"][0].get("provider").is_none());
    let expanded = expand_provider_snapshot(compact).expect("expand");
    assert_eq!(expanded[0]["models"][0]["provider"], "pi");
    assert_eq!(expanded[0]["models"][0]["defaultThinkingOptionId"], "high");
    assert_eq!(expanded[0]["models"][1]["thinkingOptions"][0]["id"], "off");
}

// --- json sanitize ---

#[test]
fn json_sanitize_contract() {
    use paseo_core_protocol::json_sanitize::ensure_valid_json;
    assert_eq!(
        ensure_valid_json(&serde_json::json!({"a":1,"b":[true,null,"x"]})),
        serde_json::json!({"a":1,"b":[true,null,"x"]})
    );
    assert_eq!(
        ensure_valid_json(&serde_json::json!(null)),
        serde_json::json!(null)
    );
}

// --- task graph ---

#[test]
fn task_graph_contract() {
    use paseo_core_protocol::task_graph::{
        build_children_map, build_task_map, candidate_ids, done_task_ids, get_tasks_by_id,
        is_blocked_task, is_ready_task, is_task_executable_in_order, sort_by_priority_then_created,
        TaskGraphState,
    };
    use std::collections::BTreeSet;
    let mut tasks = vec![
        serde_json::json!({"id":"b","title":"B","status":"open","deps":[],"created":"2026-01-02"}),
        serde_json::json!({"id":"a","title":"A","status":"open","deps":["b"],"created":"2026-01-01","priority":2}),
        serde_json::json!({"id":"c","title":"C","status":"done","deps":[],"created":"2026-01-03","parentId":"a"}),
    ];
    sort_by_priority_then_created(&mut tasks);
    assert_eq!(tasks[0]["id"], "a"); // priority wins
    let map = build_task_map(&tasks);
    assert_eq!(map.len(), 3);
    let children = build_children_map(&tasks);
    assert_eq!(children["a"].len(), 1);
    let graph = TaskGraphState {
        task_map: map.clone(),
        children_map: children,
        candidate_ids: candidate_ids(&tasks),
        done_task_ids: done_task_ids(&tasks),
    };
    assert!(graph.done_task_ids.contains("c"));
    assert_eq!(
        get_tasks_by_id(&graph, &["a".to_string(), "missing".to_string()]).len(),
        1
    );
    // a blocked (dep b not done), b ready (no deps, children none)
    let b_task = map.get("b").unwrap().clone();
    assert!(is_ready_task(&b_task, &graph));
    let a_task = map.get("a").unwrap().clone();
    assert!(!is_ready_task(&a_task, &graph));
    assert!(is_blocked_task(&a_task, &graph));
    // executable in order: with b completed and a's child c not in candidates-exempt? c is candidate, must be completed.
    let completed: BTreeSet<String> = ["b".to_string()].into_iter().collect();
    assert!(!is_task_executable_in_order("a", &graph, &completed)); // child c not completed
    let completed2: BTreeSet<String> = ["b".to_string(), "c".to_string()].into_iter().collect();
    assert!(is_task_executable_in_order("a", &graph, &completed2));
}

// --- hub run inputs ---

#[test]
fn hub_run_inputs_contract() {
    use paseo_core_protocol::hub_run_inputs::{
        encode_invocation, missing_declared_names, parse_input_flags, InputValue,
    };
    let parsed = parse_input_flags(&["name=value".to_string(), "n=42".to_string()]).expect("ok");
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].name, "name");
    assert!(parse_input_flags(&["novalue".to_string()]).is_err());
    assert!(parse_input_flags(&["1bad=x".to_string()]).is_err());
    assert!(parse_input_flags(&["good=has space".to_string()]).is_err());
    let inputs = vec![InputValue {
        name: "a".into(),
        value: "1".into(),
    }];
    assert_eq!(encode_invocation(&inputs, "hello"), "a=1 hello");
    assert_eq!(encode_invocation(&inputs, ""), "a=1");
    let declared = vec![
        serde_json::json!({"name":"req","type":"string","required":true}),
        serde_json::json!({"name":"opt","type":"string"}),
        serde_json::json!({"name":"dflt","type":"string","required":true,"default":"x"}),
    ];
    let missing = missing_declared_names(&declared, &["other".to_string()]);
    assert_eq!(missing, vec!["req".to_string()]);
    let desc = paseo_core_protocol::hub_run_inputs::describe_inputs(
        &serde_json::json!({"name":"t","inputs":[]}),
    );
    assert!(desc.contains("declares no inputs"));
}

// --- hub failure advice ---

#[test]
fn hub_failure_advice_contract() {
    use paseo_core_protocol::hub_failure_advice::{
        advise_details, available_triggers, classify_hub_failure, HubAttemptShape, HubErrorShape,
        HubFailureKind,
    };
    let err = HubErrorShape {
        code: "X".into(),
        message: "m".into(),
        details: None,
        problem_status: Some(401),
        problem_code: Some("nope".into()),
    };
    let attempt = HubAttemptShape {
        project_undefined: true,
        trigger: "t".into(),
        origin: "https://hub".into(),
        delivery_key: "k".into(),
        key_from_caller: true,
    };
    assert_eq!(
        classify_hub_failure(&err, &attempt),
        HubFailureKind::SignIn401
    );
    let mut err2 = err.clone();
    err2.problem_status = Some(500);
    assert_eq!(
        classify_hub_failure(&err2, &attempt),
        HubFailureKind::RetryWithDeliveryKey
    );
    err2.problem_status = None;
    err2.problem_code = None;
    assert_eq!(
        classify_hub_failure(&err2, &attempt),
        HubFailureKind::RetryWithDeliveryKey
    );
    err2.code = "HUB_INVALID_RESPONSE".into();
    assert_eq!(
        classify_hub_failure(&err2, &attempt),
        HubFailureKind::RetryWithDeliveryKey
    );
    assert_eq!(advise_details(None, "adv"), "adv");
    assert_eq!(advise_details(Some("d"), "adv"), "d\nadv");
    assert_eq!(
        available_triggers(&[]),
        "No manual triggers yet. Add `manual.run: {}` under `on` and deploy one."
    );
    assert_eq!(
        available_triggers(&["b".into(), "a".into()]),
        "Manual triggers: a, b"
    );
}

// --- provider history plan ---

#[test]
fn provider_history_plan_contract() {
    use paseo_core_protocol::provider_history_plan::plan_provider_history;
    let rows = vec![
        serde_json::json!({"seqStart":1,"item":{"type":"user_message","text":"hello"},"providerPromptText":"hello"}),
    ];
    let prompts = vec![
        serde_json::json!({"seqStart":1,"messageId":"m1","providerMessageId":"p1","submitted":true}),
    ];
    let provider = vec![
        serde_json::json!({"item":{"type":"user_message","text":"hello","messageId":"p1"},"providerMessageId":"p1"}),
        serde_json::json!({"item":{"type":"assistant_message","text":"hi"}}),
    ];
    let plan = plan_provider_history(&rows, &prompts, &provider, 0);
    assert_eq!(plan["kind"], "unchanged");
    // diverged: provider shorter
    let plan2 = plan_provider_history(&rows, &prompts, &[], 0);
    assert_eq!(plan2["kind"], "diverged");
    assert_eq!(
        plan2["reason"],
        "The provider history is missing turns Paseo shows"
    );
    // append: provider has extra turn
    let provider3 = vec![
        serde_json::json!({"item":{"type":"user_message","text":"hello","messageId":"p1"},"providerMessageId":"p1"}),
        serde_json::json!({"item":{"type":"user_message","text":"second","messageId":"p2"},"providerMessageId":"p2"}),
    ];
    let plan3 = plan_provider_history(&rows, &prompts, &provider3, 0);
    assert_eq!(plan3["kind"], "append");
    assert_eq!(plan3["entries"].as_array().unwrap().len(), 1);
}

// --- cli output / dispatch ---

#[test]
fn cli_output_contract() {
    use paseo_core_protocol::cli_output::{
        format_human_error, render_quiet_list, render_quiet_single,
    };
    assert_eq!(
        render_quiet_single(
            &serde_json::json!({"id":"abc"}),
            &serde_json::json!("id"),
            None
        ),
        "abc"
    );
    assert_eq!(
        render_quiet_list(
            &[serde_json::json!({"id":"a"}), serde_json::json!({"id":"b"})],
            &serde_json::json!("id")
        ),
        "a\nb"
    );
    assert_eq!(
        format_human_error("Error: ", "boom", Some("stack")),
        "Error: boom\nstack"
    );
    assert_eq!(format_human_error("Error: ", "boom", None), "Error: boom");
}

#[test]
fn cli_dispatch_contract() {
    use paseo_core_protocol::cli_dispatch::{
        decide_render, decide_render_error, merged_opts, RenderDecision, RenderErrorDecision,
    };
    let o = merged_opts(&serde_json::json!({"format":"json"}));
    assert_eq!(decide_render(false, &o), RenderDecision::Json);
    let o2 = merged_opts(&serde_json::json!({"quiet":true}));
    assert_eq!(decide_render(false, &o2), RenderDecision::Quiet);
    let o3 = merged_opts(&serde_json::json!({"format":"table"}));
    assert_eq!(decide_render(true, &o3), RenderDecision::Custom);
    assert_eq!(decide_render(false, &o3), RenderDecision::Table);
    let o4 = merged_opts(&serde_json::json!({"format":"yaml"}));
    assert_eq!(decide_render(false, &o4), RenderDecision::Yaml);
    let e1 = merged_opts(&serde_json::json!({"format":"json"}));
    assert_eq!(decide_render_error(&e1), RenderErrorDecision::Json);
    let e2 = merged_opts(&serde_json::json!({"format":"table","noColor":true}));
    assert_eq!(decide_render_error(&e2), RenderErrorDecision::Human);
    let e3 = merged_opts(&serde_json::json!({"format":"table"}));
    assert_eq!(decide_render_error(&e3), RenderErrorDecision::RedPrefix);
}

// --- plugin update preview ---

#[test]
fn plugin_update_preview_contract() {
    use paseo_core_protocol::plugin_update_preview::format_update_preview;
    let items = vec![
        serde_json::json!({"id":"p","outcome":"update","current":{"currentRevision":"abc"},"target":{"kind":"git","commit":"def"},"links":["https://x"]}),
        serde_json::json!({"id":"q","outcome":"current","current":{"currentRevision":"1"},"target":{"kind":"npm","version":"1"},"links":[]}),
        serde_json::json!({"id":"r","outcome":"error","error":"boom","links":[]}),
    ];
    let s = format_update_preview(&items);
    assert!(s.contains("p: abc → def"));
    assert!(s.contains("Review: https://x"));
    assert!(s.contains("q: up to date (1)"));
    assert!(s.contains("r: boom"));
}

// --- provider model normalize ---

#[test]
fn provider_model_normalize_contract() {
    use paseo_core_protocol::provider_model_normalize::{
        normalize_agent_model_catalog, normalize_agent_model_definition,
        normalize_list_provider_models_payload,
    };
    let m = serde_json::json!({"id":"m1","label":"M","thinkingOptions":[{"id":"high","label":"High","isDefault":true}]});
    let n = normalize_agent_model_definition(&m);
    assert_eq!(n["defaultThinkingOptionId"], "high");
    let already = serde_json::json!({"id":"m1","defaultThinkingOptionId":"high"});
    assert_eq!(normalize_agent_model_definition(&already), already);
    let models = vec![
        serde_json::json!({"id":"a"}),
        serde_json::json!({"id":"a"}),
        serde_json::json!({"id":"b"}),
    ];
    let cat = normalize_agent_model_catalog(&models);
    assert_eq!(cat.len(), 2);
    let payload = serde_json::json!({"models":[m]});
    let out = normalize_list_provider_models_payload(&payload);
    assert_eq!(out["models"][0]["defaultThinkingOptionId"], "high");
}

// --- workspace label sequence sync ---

#[test]
fn sequence_state_contract() {
    use paseo_core_protocol::sequence_state::synchronize_labels;
    let journal = vec![
        serde_json::json!({"generation":"g","seq":1,"change":{"kind":"upsert","label":{"name":"A"}}}),
        serde_json::json!({"generation":"g","seq":2,"change":{"kind":"remove","name":"A"}}),
        serde_json::json!({"generation":"g","seq":3,"change":{"kind":"upsert","label":{"name":"B"}}}),
    ];
    let catalog = vec![serde_json::json!({"name":"B"})];
    // cursor too old / mismatch -> snapshot
    let snap = synchronize_labels(&journal, &catalog, Some("other"), Some(0), "g", 3);
    assert_eq!(snap["mode"], "snapshot");
    // catch up from seq 0
    let ch = synchronize_labels(&journal, &catalog, Some("g"), Some(0), "g", 3);
    assert_eq!(ch["mode"], "changes");
    assert_eq!(ch["labels"].as_array().unwrap().len(), 1);
    assert_eq!(ch["labels"][0]["name"], "B");
    assert_eq!(ch["removals"].as_array().unwrap().len(), 0);
}

// --- report tracker ---

#[test]
fn report_tracker_contract() {
    use paseo_core_protocol::report_tracker::{is_send_agent_prompt_tool, ReportTrackerState};
    assert!(is_send_agent_prompt_tool("send_agent_prompt"));
    assert!(is_send_agent_prompt_tool("paseo_send_agent_prompt"));
    assert!(is_send_agent_prompt_tool("mcp_paseo_send_agent_prompt"));
    assert!(is_send_agent_prompt_tool("x__send_agent_prompt"));
    assert!(is_send_agent_prompt_tool("x.send_agent_prompt"));
    assert!(!is_send_agent_prompt_tool("other_tool"));

    let mut t = ReportTrackerState::new(false);
    assert!(!t.is_reported());
    t.mark_reported();
    assert!(t.is_reported());
    t.on_activity("tool_call", "c1", "bash", "running");
    assert!(!t.is_reported()); // worked after report
                               // turn started before completion ignored
    let mut t2 = ReportTrackerState::new(false);
    t2.mark_reported();
    t2.on_activity("turn_started", "", "", "");
    assert!(t2.is_reported());
    t2.on_activity("turn_completed", "", "", "");
    t2.on_activity("turn_started", "", "", "");
    assert!(!t2.is_reported());
}

// --- terminal replay ---

#[test]
fn terminal_replay_contract() {
    use paseo_core_protocol::terminal_replay::{
        controller_buffer_stalled, replay_chunk_len, replay_chunk_offsets,
        TERMINAL_REPLAY_CHUNK_BYTES,
    };
    assert_eq!(TERMINAL_REPLAY_CHUNK_BYTES, 64 * 1024);
    assert_eq!(replay_chunk_offsets(0).len(), 0);
    assert_eq!(replay_chunk_offsets(10).len(), 1);
    assert_eq!(replay_chunk_offsets(64 * 1024).len(), 1);
    assert_eq!(replay_chunk_offsets(64 * 1024 + 1).len(), 2);
    assert_eq!(replay_chunk_len(10, 0), 10);
    assert_eq!(replay_chunk_len(100, 200), 0);
    assert!(!controller_buffer_stalled(1024));
    assert!(controller_buffer_stalled(4 * 1024 * 1024 + 1));
}

// --- worktree create input ---

#[test]
fn worktree_create_input_contract() {
    use paseo_core_protocol::worktree_create_input::build_create_worktree_request;
    let opts = serde_json::json!({"mode":"branch-off","newBranch":"feat","base":"main"});
    let out = build_create_worktree_request(&opts, "/repo").expect("ok");
    assert_eq!(out["action"], "branch-off");
    assert_eq!(out["worktreeSlug"], "feat");
    assert_eq!(out["refName"], "main");
    let err = build_create_worktree_request(&serde_json::json!({}), "/repo").unwrap_err();
    assert_eq!(err["code"], "MISSING_MODE");
    let pr = build_create_worktree_request(
        &serde_json::json!({"mode":"checkout-pr","prNumber":"12"}),
        "/repo",
    )
    .expect("ok");
    assert_eq!(pr["githubPrNumber"], 12);
    let bad = build_create_worktree_request(
        &serde_json::json!({"mode":"checkout-pr","prNumber":"0"}),
        "/repo",
    )
    .unwrap_err();
    assert_eq!(bad["code"], "INVALID_PR_NUMBER");
}

// --- physical socket ---

#[test]
fn physical_socket_contract() {
    use paseo_core_protocol::physical_socket::{
        lease_claim_deadline, lease_is_expired, physical_socket_has_capacity,
    };
    assert!(physical_socket_has_capacity(None, 999999999));
    assert!(!physical_socket_has_capacity(Some(64 * 1024 * 1024), 1));
    assert!(lease_is_expired(100, 100));
    assert!(!lease_is_expired(101, 100));
    assert_eq!(lease_claim_deadline(1000), 46000);
}

// --- service tunnel ---

#[test]
fn service_tunnel_contract() {
    use paseo_core_protocol::service_tunnel::{
        build_service_tunnel_exposure_id, build_service_tunnel_slug,
        parse_service_tunnel_exposure_id, to_tunnel_slug_label,
    };
    assert_eq!(
        build_service_tunnel_exposure_id("ws", "app"),
        "service:ws:app"
    );
    let parsed = parse_service_tunnel_exposure_id("service:ws:app").unwrap();
    assert_eq!(parsed.0, "ws");
    assert_eq!(parsed.1, "app");
    assert!(parse_service_tunnel_exposure_id("bad").is_none());
    assert_eq!(to_tunnel_slug_label("Hello World!!"), "hello-world");
    assert_eq!(to_tunnel_slug_label("..."), "untitled");
    let slug = build_service_tunnel_slug("dev", Some("main"), "My Project");
    assert_eq!(slug, "dev--my-project");
    let slug2 = build_service_tunnel_slug("dev", Some("feat/x"), "My Project");
    assert!(slug2.contains("feat-x"));
}

// --- hook settings ---

#[test]
fn hook_settings_contract() {
    use paseo_core_protocol::hook_settings::{hooks_config_is_installed, remove_paseo_hooks};
    let hooks = serde_json::json!({
        "PreToolUse":[
            {"hooks":[{"type":"command","command":"echo hi"},{"type":"command","command":"paseo-hook marker"}]}
        ]
    });
    let cleaned = remove_paseo_hooks(hooks.get("PreToolUse"), "marker", false);
    assert_eq!(cleaned.len(), 1);
    assert_eq!(cleaned[0]["hooks"].as_array().unwrap().len(), 1);
    let installed = serde_json::json!({
        "PreToolUse":[{"hooks":[{"type":"command","command":"paseo-hook marker"}]}]
    });
    assert!(hooks_config_is_installed(
        &installed,
        &["PreToolUse".to_string()],
        "marker",
        false
    ));
    assert!(!hooks_config_is_installed(
        &serde_json::json!({}),
        &["PreToolUse".to_string()],
        "marker",
        false
    ));
}

// --- provider usage env ---

#[test]
fn provider_usage_env_contract() {
    use paseo_core_protocol::provider_usage_env::{
        select_provider_usage_env, targets_foreign_usage_endpoint,
    };
    let env = serde_json::json!({"HOME":"/h","CLAUDE_CONFIG_DIR":"/c","ANTHROPIC_API_KEY":"x"});
    assert!(targets_foreign_usage_endpoint("claude", &env, None));
    let clean = serde_json::json!({"HOME":"/h","CLAUDE_CONFIG_DIR":"/c"});
    assert!(!targets_foreign_usage_endpoint("claude", &clean, None));
    let sel =
        select_provider_usage_env("claude", &clean, Some(&["HOME".to_string()]), None).unwrap();
    assert_eq!(sel["HOME"], "/h");
    assert!(select_provider_usage_env(
        "claude",
        &serde_json::json!({"FOO":"bar"}),
        Some(&["HOME".to_string()]),
        None
    )
    .is_none());
}

// --- provider options ---

#[test]
fn provider_options_contract() {
    use paseo_core_protocol::provider_options::{
        format_provider_option_path, merge_provider_options, non_live_changed_keys,
    };
    assert_eq!(merge_provider_options(None, None), None);
    let base = serde_json::json!({"a":1,"nested":{"x":1,"y":2}});
    let over = serde_json::json!({"nested":{"y":3},"b":2});
    let merged = merge_provider_options(Some(&base), Some(&over)).unwrap();
    assert_eq!(merged["nested"]["x"], 1);
    assert_eq!(merged["nested"]["y"], 3);
    assert_eq!(merged["b"], 2);
    let path = vec![
        serde_json::json!("foo"),
        serde_json::json!(0),
        serde_json::json!("bar-baz"),
    ];
    assert_eq!(
        format_provider_option_path(&path),
        "providerOptions.foo[0][\"bar-baz\"]"
    );
    let patch = serde_json::json!({"a":2,"b":3});
    let current = serde_json::json!({"a":1,"b":3});
    let changed = non_live_changed_keys(&patch, Some(&current), &["a".to_string()]);
    assert!(changed.is_empty()); // a is live, b unchanged
    let changed2 = non_live_changed_keys(&patch, Some(&current), &[]);
    assert_eq!(changed2, vec!["a".to_string()]);
}

// --- npm source ---

#[test]
fn npm_source_contract() {
    use paseo_core_protocol::npm_source::{is_npm_source, is_same_npm_artifact, parse_npm_source};
    assert!(is_npm_source("npm:pkg"));
    assert!(is_npm_source("pkg"));
    assert!(is_npm_source("@scope/pkg@1.0.0"));
    assert!(!is_npm_source("Bad Name"));
    let (name, spec) = parse_npm_source("npm:@scope/pkg@^1.0.0").expect("ok");
    assert_eq!(name, "@scope/pkg");
    assert_eq!(spec, "^1.0.0");
    let (name2, spec2) = parse_npm_source("npm:pkg").expect("ok");
    assert_eq!(name2, "pkg");
    assert_eq!(spec2, "latest");
    assert!(parse_npm_source("npm:Bad Name").is_err());
    assert!(is_same_npm_artifact("1", "sha", "1", "sha"));
    assert!(!is_same_npm_artifact("1", "sha", "2", "sha"));
}

// --- versioned collection ---

#[test]
fn versioned_collection_contract() {
    use paseo_core_protocol::versioned_collection::{
        read_after_is_expired, should_remove, should_upsert,
    };
    assert!(read_after_is_expired(1, 2, 10));
    assert!(read_after_is_expired(11, 0, 10));
    assert!(!read_after_is_expired(2, 2, 10));
    assert!(!should_upsert(Some("fp"), "fp"));
    assert!(should_upsert(Some("fp"), "fp2"));
    assert!(should_upsert(None, "fp"));
    assert!(!should_remove(false, true)); // tombstone exists
    assert!(!should_remove(false, false)); // nothing
    assert!(should_remove(true, false));
}

// --- collection query ---

#[test]
fn collection_query_contract() {
    use paseo_core_protocol::collection_query::{
        compare_values, filter_by_hosts, group_keys, sort_by_field,
    };
    let a = serde_json::json!({"hostId":"one","title":"A","n":1});
    let b = serde_json::json!({"hostId":"two","title":"B","n":2});
    let items = vec![a.clone(), b.clone()];
    let filtered = filter_by_hosts(&items, Some(&["two".to_string()]));
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0]["title"], "B");
    assert_eq!(
        compare_values(&serde_json::json!(1), &serde_json::json!(2), 1),
        -1
    );
    assert_eq!(
        compare_values(&serde_json::json!(null), &serde_json::json!(2), 1),
        1
    );
    let mut sorted = vec![
        serde_json::json!({"title":"Z"}),
        serde_json::json!({"title":null}),
        serde_json::json!({"title":"A"}),
    ];
    sort_by_field(&mut sorted, "title", 1);
    assert_eq!(sorted[0]["title"], "A");
    assert!(sorted[2]["title"].is_null());
    let keys = group_keys(&serde_json::json!("work"));
    assert_eq!(keys.len(), 1);
}

// --- usage presentation ---

#[test]
fn usage_presentation_contract() {
    use paseo_core_protocol::usage_presentation::{successful_time, usage_summary_lines};
    let entry = serde_json::json!({
        "id":"x","fetchedAt":"t1",
        "report":{"status":"available","windows":[{"label":"Five hours","usedPct":12.5,"remainingPct":87.5}],"balances":[]},
    });
    let lines = usage_summary_lines(&entry);
    assert!(lines[0].contains("Five hours: 12.5% used"));
    assert_eq!(successful_time(&entry).unwrap(), "t1");
    let bad = serde_json::json!({"report":{"status":"error","error":"boom"}});
    let lines2 = usage_summary_lines(&bad);
    assert_eq!(lines2[0], "boom");
}

// --- hub problem formatting ---

#[test]
fn hub_problem_contract() {
    use paseo_core_protocol::hub_problem::{
        format_field_issues, format_issue_path, hub_problem_code, redact_secret,
    };
    let issues = serde_json::json!([{"field":"name","message":"required"}, {"path":[".paseo/x.yaml","spec","a"],"message":"bad"}]);
    let s = format_field_issues(None, Some(&issues)).unwrap();
    assert!(s.contains("name: required"));
    assert!(s.contains(".paseo/x.yaml: spec.a: bad"));
    let path = serde_json::json!([".paseo/x.yaml", "spec", 0, "name"]);
    assert_eq!(
        format_issue_path(Some(&path)).unwrap(),
        ".paseo/x.yaml: spec[0].name"
    );
    assert_eq!(redact_secret("token abc", Some("abc")), "token [redacted]");
    assert_eq!(hub_problem_code(422), "HUB_VALIDATION_FAILED");
    assert_eq!(hub_problem_code(404), "HUB_NOT_FOUND");
    assert_eq!(hub_problem_code(500), "HUB_REQUEST_FAILED");
}

// --- usage inspect ---

#[test]
fn usage_inspect_contract() {
    use paseo_core_protocol::usage_presentation::usage_inspect_lines;
    let entry = serde_json::json!({
        "id":"e1","sourceLabel":"Plugin Source","sourceId":"plugin.source",
        "account":{"label":"Work"},"fetchedAt":"t1",
        "report":{"status":"available","planLabel":"Pro","windows":[{"id":"5h","label":"Five hours","usedPct":12.5,"remainingPct":87.5,"resetsAt":"t2"}],"balances":[],"details":[{"label":"Tier","value":"Enterprise"}]},
    });
    let lines = usage_inspect_lines(&entry);
    assert_eq!(lines[0], "Report ID: e1");
    assert!(lines.iter().any(|l| l.contains("Plan: Pro")));
    assert!(lines.iter().any(|l| l.contains("Five hours")));
    assert!(lines.iter().any(|l| l.contains("Tier: Enterprise")));
}

// --- daemon endpoints ---

#[test]
fn daemon_endpoints_contract() {
    use paseo_core_protocol::daemon_endpoints::{
        build_daemon_websocket_url, derive_label_from_endpoint, normalize_host_port,
        normalize_loopback_to_localhost, normalize_relay_protocol_version, parse_host_port,
        should_use_tls_for_default_hosted_relay,
    };
    let p = parse_host_port("[::1]:6767").unwrap();
    assert_eq!(p.host, "::1");
    assert_eq!(p.port, 6767);
    assert!(p.is_ipv6);
    assert_eq!(
        normalize_host_port("localhost:6767").unwrap(),
        "localhost:6767"
    );
    assert_eq!(normalize_host_port("[::1]:6767").unwrap(), "[::1]:6767");
    assert!(parse_host_port("localhost").is_err());
    assert!(parse_host_port("").is_err());
    assert_eq!(
        build_daemon_websocket_url("localhost:6767", false).unwrap(),
        "ws://localhost:6767/ws"
    );
    assert_eq!(
        build_daemon_websocket_url("localhost:6767", true).unwrap(),
        "wss://localhost:6767/ws"
    );
    assert_eq!(
        normalize_loopback_to_localhost("127.0.0.1:6767").unwrap(),
        "localhost:6767"
    );
    assert_eq!(
        normalize_loopback_to_localhost("[::1]:6767").unwrap(),
        "localhost:6767"
    );
    assert_eq!(derive_label_from_endpoint("localhost:6767"), "localhost");
    assert_eq!(derive_label_from_endpoint("nope"), "Unnamed Host");
    assert!(should_use_tls_for_default_hosted_relay(
        "relay.paseo.sh:443"
    ));
    assert!(!should_use_tls_for_default_hosted_relay(
        "relay.paseo.sh:80"
    ));
    assert_eq!(
        normalize_relay_protocol_version(Some(&serde_json::json!("1"))).unwrap(),
        "1"
    );
    assert_eq!(
        normalize_relay_protocol_version(Some(&serde_json::json!(2))).unwrap(),
        "2"
    );
    assert_eq!(normalize_relay_protocol_version(None).unwrap(), "2");
    assert!(normalize_relay_protocol_version(Some(&serde_json::json!("3"))).is_err());
    // JS trims
    assert_eq!(
        parse_host_port("  localhost:6767  ").unwrap().host,
        "localhost"
    );
}

// --- git metadata event rules ---

#[test]
fn git_metadata_event_rules_contract() {
    use paseo_core_protocol::git_metadata_event_rules::{
        affects_git_diff_interpretation, classify_git_metadata_path, get_pruned_git_metadata_paths,
        GitMetadataEffect, GitMetadataScope,
    };
    assert!(matches!(
        classify_git_metadata_path(GitMetadataScope::Worktree, "index"),
        GitMetadataEffect::Owner {
            refresh_base: false
        }
    ));
    assert!(matches!(
        classify_git_metadata_path(GitMetadataScope::Common, "config"),
        GitMetadataEffect::All { refresh_base: true }
    ));
    let e = classify_git_metadata_path(GitMetadataScope::Common, "refs/remotes/origin/main");
    match e {
        GitMetadataEffect::Ref { namespace, r#ref } => {
            assert_eq!(namespace, "remote");
            assert_eq!(r#ref, "origin/main");
        }
        _ => panic!("wrong"),
    }
    assert!(affects_git_diff_interpretation(
        GitMetadataScope::Common,
        "config"
    ));
    assert!(!affects_git_diff_interpretation(
        GitMetadataScope::Common,
        "HEAD"
    ));
    let pruned = get_pruned_git_metadata_paths(GitMetadataScope::Common);
    assert!(pruned.contains(&"hooks".to_string()));
}

// --- image dimensions ---

#[test]
fn image_dimensions_contract() {
    use paseo_core_protocol::image_dimensions::{
        is_animated_container, read_image_dimensions, sniff_raster_mime_type,
    };
    let mut png = vec![0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
    png.extend_from_slice(&[0; 8]); // chunk len + type filler
    png.extend_from_slice(&[0, 0, 0, 10]); // width 10
    png.extend_from_slice(&[0, 0, 0, 20]); // height 20
    assert_eq!(sniff_raster_mime_type(&png).unwrap(), "image/png");
    let d = read_image_dimensions(&png).unwrap();
    assert_eq!(d.width, 10);
    assert_eq!(d.height, 20);
    let gif = vec![0x47, 0x49, 0x46, 0x38, 0x39, 0x61, 5, 0, 6, 0];
    assert_eq!(sniff_raster_mime_type(&gif).unwrap(), "image/gif");
    assert!(is_animated_container(&gif));
}

// --- checkout status projection ---

#[test]
fn checkout_status_projection_contract() {
    use paseo_core_protocol::checkout_status_projection::{
        build_checkout_pr_status_payload_from_snapshot,
        build_checkout_status_payload_from_snapshot, normalize_checkout_pr_status_payload,
    };
    let snap = serde_json::json!({"git":{"isGit":false}});
    let out = build_checkout_status_payload_from_snapshot("/repo", "r1", &snap).unwrap();
    assert_eq!(out["isGit"], false);
    assert_eq!(out["repoRoot"], serde_json::json!(null));

    let snap2 = serde_json::json!({"git":{"isGit":true,"repoRoot":"/repo","isDirty":false,"isPaseoOwnedWorktree":false,"currentBranch":"main","baseRef":"main","hasRemote":true,"remoteUrl":null}});
    let out2 = build_checkout_status_payload_from_snapshot("/repo", "r1", &snap2).unwrap();
    assert_eq!(out2["repoRoot"], "/repo");
    assert_eq!(out2["isDirty"], false);

    let pr = serde_json::json!({"number":1,"url":"u","title":"t","state":"open","repoOwner":"o","repoName":"r","baseRefName":"main","headRefName":"feat","isMerged":false,"forgeSpecific":{"forge":"github","mergeStateStatus":"clean"}});
    let norm = normalize_checkout_pr_status_payload(Some(&pr), Some("github"));
    assert_eq!(norm["projectPath"], "o/r");
    assert_eq!(norm["mergeable"], "UNKNOWN");
    assert!(norm.get("github").is_some());
    assert!(norm["github"].get("forge").is_none());

    let snap3 = serde_json::json!({"forge":{"forge":"github","pullRequest":pr,"featuresEnabled":true,"authState":"authenticated","error":null}});
    let out3 = build_checkout_pr_status_payload_from_snapshot("/repo", "r1", &snap3);
    assert_eq!(out3["forge"], "github");
    assert_eq!(out3["error"], serde_json::json!(null));
}

// --- stale provider session error ---

#[test]
fn stale_provider_session_error_contract() {
    use paseo_core_protocol::stale_provider_session_error::{
        stale_provider_session_message, STALE_PROVIDER_SESSION_ERROR_NAME,
    };
    assert_eq!(
        STALE_PROVIDER_SESSION_ERROR_NAME,
        "StaleProviderSessionError"
    );
    assert_eq!(
        stale_provider_session_message("s1", None),
        "Provider session s1 is stale after its plugin reloaded"
    );
    assert_eq!(
        stale_provider_session_message("s2", Some("after exit")),
        "Provider session s2 is stale after exit"
    );
}

// --- send-while-running-stuck-test-utils ---

#[test]
fn send_while_running_stuck_test_utils_contract() {
    use paseo_core_protocol::send_while_running_stuck_test_utils::apply_agent_input_processing_transition;

    // stale non-running snapshot after reconnect clears processing and resets previousIsRunning while keeping latestUpdatedAt
    let stale_non_running =
        apply_agent_input_processing_transition("idle", 1_000.0, true, true, 2_000.0);
    assert_eq!(
        stale_non_running,
        serde_json::json!({
            "isProcessing": false,
            "previousIsRunning": false,
            "latestUpdatedAt": 2_000.0
        })
    );

    // stale running snapshot keeps processing/previousIsRunning/latestUpdatedAt unchanged
    let stale_running =
        apply_agent_input_processing_transition("running", 1_000.0, true, true, 2_000.0);
    assert_eq!(
        stale_running,
        serde_json::json!({
            "isProcessing": true,
            "previousIsRunning": true,
            "latestUpdatedAt": 2_000.0
        })
    );

    // fresh update that stops running clears processing, sets previousIsRunning false, advances latestUpdatedAt
    let fresh_stop = apply_agent_input_processing_transition("idle", 3_000.0, true, true, 2_000.0);
    assert_eq!(
        fresh_stop,
        serde_json::json!({
            "isProcessing": false,
            "previousIsRunning": false,
            "latestUpdatedAt": 3_000.0
        })
    );
}

// --- paseo-tool-presentation/detail-sections ---

#[test]
fn paseo_tool_presentation_detail_sections_contract() {
    use paseo_core_protocol::paseo_tool_presentation_detail_sections::build_paseo_tool_detail_sections;

    // 1) spec-driven mapping (all three name forms)
    for name in [
        "mcp__paseo__create_agent",
        "paseo.create_agent",
        "paseo_remote.create_agent",
    ] {
        let got = build_paseo_tool_detail_sections(
            name,
            &serde_json::json!({
                "workspaceId": "wks_123",
                "provider": "codex/gpt-5.4",
                "title": "Greeter",
                "initialPrompt": "Say hello back.\nDo nothing else.",
                "notifyOnFinish": true
            }),
            &serde_json::json!({"agentId": "agt_123", "status": "idle"}),
        )
        .unwrap();
        assert_eq!(
            got,
            vec![
                serde_json::json!({
                    "kind": "prose",
                    "title": "Prompt",
                    "text": "Say hello back.\nDo nothing else."
                }),
                serde_json::json!({
                    "kind": "fields",
                    "title": "Details",
                    "fields": [
                        {"label": "Title", "value": "Greeter"},
                        {"label": "Provider", "value": "codex/gpt-5.4"},
                        {"label": "Workspace", "value": "wks_123"},
                        {"label": "Notify on finish", "value": "Yes"}
                    ]
                }),
                serde_json::json!({
                    "kind": "fields",
                    "title": "Result",
                    "fields": [
                        {"label": "Agent", "value": "agt_123"},
                        {"label": "Status", "value": "idle"}
                    ]
                })
            ],
            "name={name}"
        );
    }

    // 2) non-paseo tool returns None
    assert_eq!(
        build_paseo_tool_detail_sections(
            "mcp__github__create_issue",
            &serde_json::json!({}),
            &serde_json::json!({})
        ),
        None
    );

    // 3) schedule formatting: booleans/number, nested object flattened into lines, no JSON syntax, Result filtered/ordered
    let schedule = build_paseo_tool_detail_sections(
        "mcp__paseo__create_schedule",
        &serde_json::json!({
            "prompt": "Say hello back.",
            "cron": "0 9 * * 1",
            "timezone": "Europe/Berlin",
            "provider": "codex/gpt-5.4",
            "archiveOnFinish": false,
            "maxRuns": 1
        }),
        &serde_json::json!({
            "id": "sch_123",
            "status": "active",
            "nextRunAt": "2026-09-07T09:00:00.000Z",
            "target": {"type": "new-agent", "mode": "read-only"}
        }),
    )
    .unwrap();
    assert_eq!(
        schedule[0],
        serde_json::json!({"kind":"prose","title":"Prompt","text":"Say hello back."})
    );
    assert_eq!(
        schedule[1],
        serde_json::json!({
            "kind":"fields",
            "title":"Details",
            "fields":[
                {"label":"Cron","value":"0 9 * * 1"},
                {"label":"Timezone","value":"Europe/Berlin"},
                {"label":"Provider","value":"codex/gpt-5.4"},
                {"label":"Archive on finish","value":"No"},
                {"label":"Maximum runs","value":"1"}
            ]
        })
    );
    // Result keeps only spec.outputFields in order.
    assert_eq!(
        schedule[2],
        serde_json::json!({
            "kind":"fields",
            "title":"Result",
            "fields":[
                {"label":"ID","value":"sch_123"},
                {"label":"Status","value":"active"},
                {"label":"Next run","value":"2026-09-07T09:00:00.000Z"}
            ]
        })
    );
    let rendered = serde_json::to_string(&schedule).unwrap();
    assert!(!rendered.contains("\"new-agent\""));

    // 4) MCP output unwrap: structuredContent wins over content text JSON
    let send = build_paseo_tool_detail_sections(
        "mcp__paseo__send_agent_prompt",
        &serde_json::json!({"prompt": "Say hello back."}),
        &serde_json::json!({
            "meta": null,
            "content": [{"type":"text","text":"{\"success\":true,\"status\":\"idle\",\"lastMessage\":\"Hello back.\"}"}],
            "structuredContent": {"success": true, "status": "idle", "lastMessage": "Hello back."}
        }),
    )
    .unwrap();
    assert_eq!(
        send.last().unwrap(),
        &serde_json::json!({
            "kind":"fields",
            "title":"Result",
            "fields":[
                {"label":"Status","value":"idle"},
                {"label":"Last message","value":"Hello back."}
            ]
        })
    );

    // 5) Unknown/new Paseo tool fallback + formatting: null/arrays/objects/booleans
    let future = build_paseo_tool_detail_sections(
        "mcp__paseo__future_tool",
        &serde_json::json!({"opaqueThing": ["one", "two"], "enabled": false, "gone": null, "nested": {"innerKey": 2}}),
        &serde_json::json!({"success": true}),
    )
    .unwrap();
    assert_eq!(
        future,
        vec![
            serde_json::json!({
                "kind":"fields",
                "title":"Details",
                "fields":[
                    {"label":"Enabled","value":"No"},
                    {"label":"Gone","value":"None"},
                    {"label":"Nested","value":"Inner key: 2"},
                    {"label":"Opaque thing","value":"• one\n• two"}
                ]
            }),
            serde_json::json!({
                "kind":"fields",
                "title":"Result",
                "fields":[{"label":"Success","value":"Yes"}]
            })
        ]
    );

    // 6) single text content item (no structuredContent) parses JSON
    let text_only = build_paseo_tool_detail_sections(
        "mcp__paseo__send_agent_prompt",
        &serde_json::json!({"prompt":"hi"}),
        &serde_json::json!({
            "content": [{"type":"text","text":"{\"status\":\"running\",\"lastMessage\":\"ok\"}"}]
        }),
    )
    .unwrap();
    assert_eq!(
        text_only.last().unwrap()["fields"],
        serde_json::json!([{"label":"Status","value":"running"},{"label":"Last message","value":"ok"}])
    );
}

// provider_switch_handoff_context
use paseo_core_protocol::provider_switch_handoff_context::{
    build_provider_switch_handoff, prepend_handoff_attachment, prompt_has_chat_history_attachment,
    render_provider_prompt_text, HANDOFF_TAIL_LIMIT, MAX_HANDOFF_CONTEXT_CHARS,
};

fn handoff_row(seq: i64, item: Value) -> Value {
    serde_json::json!({
        "seq": seq,
        "seqStart": seq,
        "seqEnd": seq,
        "sourceSeqRanges": [[seq, seq]],
        "timestamp": "2026-11-25T10:00:00.000Z",
        "provider": "claude",
        "item": item,
        "collapsed": [],
    })
}

#[test]
fn provider_switch_handoff_context() {
    assert_eq!(HANDOFF_TAIL_LIMIT, 80);
    assert_eq!(MAX_HANDOFF_CONTEXT_CHARS, 100_000);

    // empty + no older -> null, zero summary
    let empty = build_provider_switch_handoff(&json!({
        "rows": [],
        "hasOlder": false,
        "fromProvider": "claude",
        "toProvider": "codex",
        "agentTitle": "Refactor auth",
        "cwd": "/repo",
    }));
    assert_eq!(
        empty,
        json!({
            "attachment": Value::Null,
            "summary": {"includedItems": 0, "truncated": false, "charCount": 0, "budgetChars": 100000},
        })
    );

    // curates user/assistant/tool_call/provider_switch; omits reasoning/error
    let curated = build_provider_switch_handoff(&json!({
        "rows": [
            handoff_row(1, json!({"type":"user_message","text":"Fix the bug","messageId":"m1"})),
            handoff_row(2, json!({"type":"reasoning","text":"Internal chain of thought"})),
            handoff_row(3, json!({"type":"tool_call","callId":"c1","name":"read_file","status":"completed","error":null,"detail":{"type":"read","filePath":"src/app.ts"}})),
            handoff_row(4, json!({"type":"assistant_message","text":"I found the issue in src/app.ts."})),
            handoff_row(5, json!({"type":"error","message":"Transient warning"})),
            handoff_row(6, json!({"type":"provider_switch","fromProvider":"claude","toProvider":"opencode","fromModel":"sonnet","toModel":"gemini","fromSessionId":"s1","toSessionId":"s2","context":{"includedItems":2,"truncated":false,"charCount":100,"budgetChars":100000}})),
        ],
        "hasOlder": false,
        "fromProvider": "opencode",
        "toProvider": "codex",
        "agentTitle": "Bug fix",
        "cwd": "/repo",
    }));
    let att = &curated["attachment"];
    assert_eq!(att["type"], "text");
    assert_eq!(att["mimeType"], "text/plain");
    assert_eq!(att["contextKind"], "chat_history");
    let txt = att["text"].as_str().unwrap();
    assert!(txt.contains("<chat-history-summary>"));
    assert!(txt.contains("[User] Fix the bug"));
    assert!(txt.contains("[Assistant] I found the issue in src/app.ts."));
    assert!(txt.contains("[Switched provider: claude -> opencode]"));
    assert!(!txt.contains("Internal chain of thought"));
    assert!(!txt.contains("Transient warning"));
    assert_eq!(curated["summary"]["includedItems"], 4);
    assert_eq!(curated["summary"]["truncated"], false);
    assert!(curated["summary"].get("omittedReasons").is_none());
    assert_eq!(
        curated["summary"]["charCount"].as_u64().unwrap() as usize,
        txt.encode_utf16().count()
    );

    // hasOlder + over-budget
    let big: String = "x".repeat(500);
    let over = build_provider_switch_handoff(&json!({
        "rows": [
            handoff_row(10, json!({"type":"user_message","text":"First prompt in window","messageId":"m1"})),
            handoff_row(11, json!({"type":"assistant_message","text": big})),
            handoff_row(12, json!({"type":"user_message","text":"Most recent prompt","messageId":"m2"})),
        ],
        "hasOlder": true,
        "fromProvider": "claude",
        "toProvider": "codex",
        "budgetChars": 350,
    }));
    let over_txt = over["attachment"]["text"].as_str().unwrap();
    assert!(
        over_txt.encode_utf16().count() <= 350,
        "len={}",
        over_txt.encode_utf16().count()
    );
    assert!(over_txt.contains("[Earlier chat history omitted]"));
    assert!(over_txt.contains("[User] Most recent prompt"));
    assert_eq!(over["summary"]["truncated"], true);
    assert_eq!(
        over["summary"]["omittedReasons"],
        json!(["tail_window_limit", "char_budget"])
    );
    assert_eq!(over["summary"]["includedItems"], 1);

    // tail limit: 85 rows -> last 80
    let rows: Vec<Value> = (0..85)
        .map(|i| {
            handoff_row(
                i + 1,
                json!({"type":"assistant_message","text": format!("Step {}", i + 1)}),
            )
        })
        .collect();
    let tail = build_provider_switch_handoff(&json!({
        "rows": rows,
        "hasOlder": false,
        "fromProvider": "claude",
        "toProvider": "codex",
    }));
    let tail_txt = tail["attachment"]["text"].as_str().unwrap();
    assert_eq!(tail["summary"]["includedItems"], 80);
    assert_eq!(tail["summary"]["truncated"], true);
    assert_eq!(
        tail["summary"]["omittedReasons"],
        json!(["tail_window_limit"])
    );
    assert!(tail_txt.contains("[Earlier chat history omitted]"));
    assert!(tail_txt.contains("Step 85"));
    assert!(!tail_txt.contains("Step 1\n"));
    assert_eq!(tail["summary"]["budgetChars"], 100000);

    // prompt helpers
    let attachment = json!({
        "type":"text","mimeType":"text/plain","contextKind":"chat_history","title":"Chat history",
        "text":"<chat-history-summary>\n[User] hi\n</chat-history-summary>"
    });
    let combined = prepend_handoff_attachment(&json!("Continue here"), &attachment);
    assert!(combined.is_array());
    let rendered = render_provider_prompt_text(&combined);
    assert!(rendered.contains("<chat-history-summary>"));
    assert!(rendered.contains("Continue here"));

    // has / prepend / render edge cases
    assert!(prompt_has_chat_history_attachment(&combined));
    assert!(!prompt_has_chat_history_attachment(&json!("plain text")));
    assert_eq!(
        prepend_handoff_attachment(&combined, &Value::Null),
        combined
    );
    assert_eq!(render_provider_prompt_text(&json!(42)), "");
    assert_eq!(render_provider_prompt_text(&json!("  hi  ")), "  hi  ");
    let arr = json!([{"type":"text","text":" a "},{"type":"image","text":"skip"},{"type":"text","text":"b"}]);
    assert_eq!(render_provider_prompt_text(&arr), "a \n\nb");
    // non-array non-string passes through prepend unchanged
    assert_eq!(
        prepend_handoff_attachment(&json!(42), &attachment),
        json!(42)
    );
}

#[test]
fn create_agent_mode_contract() {
    use paseo_core_protocol::create_agent_mode::{
        check_mode_ceiling, classify_mode_privilege, format_mode_privilege_label,
        is_default_agent_create_config_unattended, merge_agent_mode_metadata,
        resolve_and_validate_create_agent_mode, resolve_default_agent_create_config,
    };

    // resolveAndValidateCreateAgentMode
    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "requestedMode":"plan","targetProvider":"opencode","parent":null,"unattended":false,
            "availableModes":["build","plan"],"targetUnattendedMode":null
        }))
        .unwrap(),
        Some("plan".to_string())
    );
    let err = resolve_and_validate_create_agent_mode(&json!({
        "requestedMode":"bypassPermissions","targetProvider":"opencode","parent":null,"unattended":false,
        "availableModes":["build","plan"]
    })).unwrap_err();
    assert_eq!(
        err,
        "Invalid mode 'bypassPermissions' for provider 'opencode'. Available modes: build, plan"
    );

    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "requestedMode":"default","targetProvider":"zai-custom","parent":null,"unattended":false
        }))
        .unwrap(),
        Some("default".to_string())
    );

    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "targetProvider":"codex","parent":null,"unattended":true,
            "availableModes":["auto","full-access"],"targetUnattendedMode":"full-access"
        }))
        .unwrap(),
        Some("full-access".to_string())
    );
    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "targetProvider":"claude","parent":null,"unattended":false,
            "availableModes":["default","plan"]
        }))
        .unwrap(),
        None
    );

    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "targetProvider":"claude","parent":{"provider":"claude","modeId":"bypassPermissions","isUnattended":false},"unattended":false,
            "availableModes":["default","bypassPermissions"]
        })).unwrap(),
        Some("bypassPermissions".to_string())
    );
    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "targetProvider":"claude","parent":{"provider":"claude","modeId":null,"isUnattended":false},"unattended":false,
            "availableModes":["default"]
        })).unwrap(),
        None
    );

    let err = resolve_and_validate_create_agent_mode(&json!({
        "targetProvider":"opencode","parent":{"provider":"claude","modeId":"bypassPermissions","isUnattended":false},"unattended":false,
        "availableModes":["build","plan"]
    })).unwrap_err();
    assert_eq!(err, "cannot inherit mode 'bypassPermissions' from caller (provider 'claude') for new agent (provider 'opencode'). Pass an explicit mode in settings.modeId. Available modes for 'opencode': build, plan");

    let err = resolve_and_validate_create_agent_mode(&json!({
        "targetProvider":"zai-custom","parent":{"provider":"claude","modeId":"default","isUnattended":false},"unattended":false
    })).unwrap_err();
    assert_eq!(err, "cannot inherit mode 'default' from caller (provider 'claude') for new agent (provider 'zai-custom'). Pass an explicit mode in settings.modeId. Available modes for 'zai-custom': unknown");

    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "targetProvider":"pi","parent":{"provider":"codex","modeId":"auto","isUnattended":false},"unattended":false,
            "availableModes":[],"targetUnattendedMode":null
        })).unwrap(),
        None
    );
    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "targetProvider":"pi","parent":{"provider":"claude","modeId":"bypassPermissions","isUnattended":true},"unattended":false,
            "availableModes":[]
        })).unwrap(),
        None
    );

    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "targetProvider":"codex","parent":{"provider":"claude","modeId":"bypassPermissions","isUnattended":true},"unattended":false,
            "availableModes":["auto","full-access"],"targetUnattendedMode":"full-access"
        })).unwrap(),
        Some("full-access".to_string())
    );
    assert_eq!(
        resolve_and_validate_create_agent_mode(&json!({
            "requestedMode":"auto","targetProvider":"codex","parent":{"provider":"claude","modeId":"bypassPermissions","isUnattended":true},"unattended":false,
            "availableModes":["auto","full-access"],"targetUnattendedMode":"full-access"
        })).unwrap(),
        Some("auto".to_string())
    );

    let out = resolve_default_agent_create_config(&json!({
        "provider":"opencode",
        "requestedMode":"plan",
        "providerOptions":{"x":1},
        "parent":null,
        "unattended":false,
        "availableModes":[{"id":"build"},{"id":"plan"}]
    }))
    .unwrap();
    assert_eq!(out, json!({"modeId":"plan","providerOptions":{"x":1}}));
    let out = resolve_default_agent_create_config(&json!({
        "provider":"claude",
        "parent":null,
        "unattended":false,
        "availableModes":[{"id":"default"}]
    }))
    .unwrap();
    assert_eq!(out, json!({}));

    assert!(!is_default_agent_create_config_unattended(
        &json!({"modeId":null,"availableModes":[{"id":"bypassPermissions","isUnattended":true}]})
    ));
    assert!(is_default_agent_create_config_unattended(
        &json!({"modeId":"bypassPermissions","availableModes":[{"id":"bypassPermissions","isUnattended":true}]})
    ));
    assert!(!is_default_agent_create_config_unattended(
        &json!({"modeId":"default","availableModes":[{"id":"default"},{"id":"bypassPermissions","isUnattended":true}]})
    ));

    let merged = merge_agent_mode_metadata(
        Some(&json!([{"id":"a","label":"A","icon":"x"},{"id":"b","label":"B"}])),
        Some(
            &json!([{"id":"a","label":"A2","icon":"y","colorTier":"safe","isUnattended":false},{"id":"c","label":"C","icon":"z"}]),
        ),
    );
    assert_eq!(
        merged,
        json!([
            {"id":"a","label":"A","icon":"x","colorTier":"safe","isUnattended":false},
            {"id":"b","label":"B"},
            {"id":"c","label":"C","icon":"z"}
        ])
    );
    assert_eq!(merge_agent_mode_metadata(None, None), json!([]));

    let p = classify_mode_privilege(&json!({
        "provider":"claude","modeId":"bypassPermissions","isUnattended":true,
        "availableModes":[{"id":"bypassPermissions","isUnattended":true,"colorTier":"dangerous"}]
    }));
    assert_eq!(
        p,
        json!({"provider":"claude","explicitModeId":"bypassPermissions","modeId":"bypassPermissions","isUnattended":true,"rank":4})
    );
    let p = classify_mode_privilege(&json!({
        "provider":"claude","modeId":null,"isUnattended":false,"defaultModeId":"plan",
        "availableModes":[{"id":"plan","colorTier":"planning"}]
    }));
    assert_eq!(p["modeId"], json!("plan"));
    assert_eq!(p["rank"], json!(1));
    let p = classify_mode_privilege(&json!({
        "provider":"claude","modeId":null,"isUnattended":false,"defaultModeId":"bp",
        "availableModes":[{"id":"bp","isUnattended":true,"colorTier":"dangerous"}]
    }));
    assert_eq!(p["modeId"], json!(null));
    assert_eq!(p["isUnattended"], json!(false));
    let p = classify_mode_privilege(
        &json!({"provider":"x","modeId":"m","isUnattended":false,"availableModes":[{"id":"m"}]}),
    );
    assert_eq!(p["rank"], json!(null));

    assert_eq!(
        format_mode_privilege_label(&json!({"modeId":"plan","explicitModeId":null})),
        "plan"
    );
    assert_eq!(
        format_mode_privilege_label(&json!({"modeId":null,"explicitModeId":"x"})),
        "x"
    );
    assert_eq!(
        format_mode_privilege_label(&json!({"modeId":null,"explicitModeId":null})),
        "<default>"
    );

    let caller = json!({"provider":"claude","explicitModeId":"plan","modeId":"plan","isUnattended":false,"rank":1});
    let target = json!({"provider":"claude","explicitModeId":"plan","modeId":"plan","isUnattended":false,"rank":1});
    assert_eq!(
        check_mode_ceiling(&caller, &target),
        json!({"allowed":true})
    );
    assert_eq!(
        check_mode_ceiling(
            &json!({"isUnattended":true,"provider":"a","modeId":"x"}),
            &json!({"isUnattended":true,"provider":"b","modeId":"y"})
        ),
        json!({"allowed":true})
    );
    let denied = check_mode_ceiling(
        &json!({"isUnattended":false,"provider":"claude","modeId":"plan","explicitModeId":"plan","rank":1}),
        &json!({"isUnattended":true,"provider":"codex","modeId":"full-access"}),
    );
    assert_eq!(denied["allowed"], json!(false));
    assert_eq!(denied["reason"], json!("Agent caller in mode 'plan' (claude) cannot set unattended mode or options for 'codex'"));
    assert_eq!(
        check_mode_ceiling(
            &json!({"isUnattended":false,"provider":"claude","modeId":"plan","explicitModeId":"plan","rank":1}),
            &json!({"isUnattended":false,"provider":"codex","modeId":null,"rank":null})
        ),
        json!({"allowed":true})
    );
    let denied = check_mode_ceiling(
        &json!({"isUnattended":false,"provider":"claude","modeId":"plan","explicitModeId":"plan","rank":1}),
        &json!({"isUnattended":false,"provider":"codex","modeId":"full-access","explicitModeId":"full-access","rank":4}),
    );
    assert_eq!(denied["allowed"], json!(false));
    assert_eq!(denied["reason"], json!("Agent caller in mode 'plan' (claude) cannot set more permissive mode 'full-access' (codex)"));
    let denied = check_mode_ceiling(
        &json!({"isUnattended":false,"provider":"claude","modeId":"plan","explicitModeId":"plan","rank":null}),
        &json!({"isUnattended":false,"provider":"codex","modeId":"weird","explicitModeId":"weird","rank":null}),
    );
    assert_eq!(denied["allowed"], json!(false));
    assert_eq!(denied["reason"], json!("Agent caller in constrained mode 'plan' (claude) cannot switch to unclassified mode 'weird' (codex)"));
}
#[test]
fn terminal_key_input_contract() {
    use paseo_core_protocol::terminal_key_input::encode_terminal_key_input;

    let no_mode = json!({"inputMode": {"kittyKeyboardFlags": 0, "win32InputMode": false}});
    let app_cursor = json!({"inputMode": {"kittyKeyboardFlags": 0, "win32InputMode": false, "applicationCursorKeys": true, "bracketedPaste": false}});

    // Plain arrows: CSI inactive, SS3 in application cursor mode.
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowUp"}), Some(&no_mode)),
        "\x1b[A"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowDown"}), Some(&no_mode)),
        "\x1b[B"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowLeft"}), Some(&no_mode)),
        "\x1b[D"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowRight"}), Some(&no_mode)),
        "\x1b[C"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowUp"}), Some(&app_cursor)),
        "\x1bOA"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowDown"}), Some(&app_cursor)),
        "\x1bOB"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowLeft"}), Some(&app_cursor)),
        "\x1bOD"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowRight"}), Some(&app_cursor)),
        "\x1bOC"
    );

    // Modified arrows keep CSI modifier form in application cursor mode.
    assert_eq!(
        encode_terminal_key_input(
            &json!({"key": "ArrowLeft", "shift": true}),
            Some(&app_cursor)
        ),
        "\x1b[1;2D"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowDown", "alt": true}), Some(&app_cursor)),
        "\x1b[1;3B"
    );
    assert_eq!(
        encode_terminal_key_input(
            &json!({"key": "ArrowRight", "ctrl": true}),
            Some(&app_cursor)
        ),
        "\x1b[1;5C"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowUp", "meta": true}), Some(&app_cursor)),
        "\x1b[1;9A"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "ArrowLeft", "shift": true}), None),
        "\x1b[1;2D"
    );

    // Ctrl / alt printable.
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "b", "ctrl": true}), None),
        "\x02"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "B", "ctrl": true}), None),
        "\x02"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "b", "ctrl": true, "alt": true}), None),
        "\x1b\x02"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "[", "ctrl": true}), None),
        "\x1b"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": " ", "ctrl": true}), None),
        "\x00"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "?", "ctrl": true}), None),
        "\x7f"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "x", "alt": true}), None),
        "\x1bx"
    );
    assert_eq!(encode_terminal_key_input(&json!({"key": "x"}), None), "x");
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "x", "shift": true}), None),
        "X"
    );

    // Basics.
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter"}), None),
        "\r"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Backspace"}), None),
        "\x7f"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Backspace", "alt": true}), None),
        "\x1b\x7f"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Tab"}), None),
        "\t"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Tab", "shift": true}), None),
        "\x1b[Z"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Escape"}), None),
        "\x1b"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "shift": true}), None),
        "\r"
    );

    // Kitty mode (flags > 0), incl. meta-only.
    let kitty = json!({"inputMode": {"kittyKeyboardFlags": 7, "win32InputMode": false}});
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "shift": true}), Some(&kitty)),
        "\x1b[13;2u"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "ctrl": true}), Some(&kitty)),
        "\x1b[13;5u"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "alt": true}), Some(&kitty)),
        "\x1b[13;3u"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "meta": true}), Some(&kitty)),
        "\x1b[13;9u"
    );
    assert_eq!(
        encode_terminal_key_input(
            &json!({"key": "Enter", "shift": true, "ctrl": true}),
            Some(&kitty)
        ),
        "\x1b[13;6u"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter"}), Some(&kitty)),
        "\r"
    );

    // Win32 mode (any of shift/ctrl/alt; meta alone does not gate),
    // preferred over Kitty; control-key-state bits 16/8/2.
    let win32 = json!({"inputMode": {"kittyKeyboardFlags": 0, "win32InputMode": true}});
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "shift": true}), Some(&win32)),
        "\x1b[13;28;13;1;16;1_"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "ctrl": true}), Some(&win32)),
        "\x1b[13;28;13;1;8;1_"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "alt": true}), Some(&win32)),
        "\x1b[13;28;13;1;2;1_"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "meta": true}), Some(&win32)),
        "\r"
    );
    let both = json!({"inputMode": {"kittyKeyboardFlags": 7, "win32InputMode": true}});
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "shift": true}), Some(&both)),
        "\x1b[13;28;13;1;16;1_"
    );

    // Function keys: F1-F4 SS3 vs CSI-modifier, F5-F12 tilde.
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F1"}), None),
        "\x1bOP"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F1", "shift": true}), None),
        "\x1b[1;2P"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F2"}), None),
        "\x1bOQ"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F3", "alt": true}), None),
        "\x1b[1;3R"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F4"}), None),
        "\x1bOS"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F5"}), None),
        "\x1b[15~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F5", "ctrl": true}), None),
        "\x1b[15;5~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F6"}), None),
        "\x1b[17~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F7"}), None),
        "\x1b[18~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F8"}), None),
        "\x1b[19~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F9"}), None),
        "\x1b[20~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F10"}), None),
        "\x1b[21~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F11"}), None),
        "\x1b[23~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "F12"}), None),
        "\x1b[24~"
    );

    // Navigation keys (unaffected by applicationCursorKeys).
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Home"}), Some(&app_cursor)),
        "\x1b[H"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "End", "shift": true}), None),
        "\x1b[1;2F"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Insert"}), None),
        "\x1b[2~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Delete", "ctrl": true}), None),
        "\x1b[3;5~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "PageUp"}), None),
        "\x1b[5~"
    );
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "PageDown"}), None),
        "\x1b[6~"
    );

    // Unsupported / empty / missing key.
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "UnidentifiedKey"}), None),
        ""
    );
    assert_eq!(encode_terminal_key_input(&json!({"key": ""}), None), "");
    assert_eq!(encode_terminal_key_input(&json!({}), None), "");

    // Null modifier fields read as absent (JS truthiness).
    let nulls = json!({"key": "ArrowLeft", "shift": null, "ctrl": null});
    assert_eq!(encode_terminal_key_input(&nulls, None), "\x1b[D");
    let null_mode = json!({"inputMode": null});
    assert_eq!(
        encode_terminal_key_input(&json!({"key": "Enter", "shift": true}), Some(&null_mode)),
        "\r"
    );
}

// --- execution-order buildSortedChildrenMap ---

#[test]
fn execution_order_build_sorted_children_map_contract() {
    use paseo_core_protocol::task_graph::build_sorted_children_map;
    use std::collections::BTreeMap;
    let tasks = vec![
        serde_json::json!({"id":"b","parentId":"p"}),
        serde_json::json!({"id":"a","parentId":"p"}),
        serde_json::json!({"id":"c","parentId":"p"}),
        serde_json::json!({"id":"x","parentId":"q"}),
    ];
    let mut order = BTreeMap::new();
    order.insert("a".to_string(), 0_i64);
    order.insert("b".to_string(), 2_i64);
    // c missing -> Infinity (kept last among ranked group)
    let map = build_sorted_children_map(&tasks, &order);
    let children: Vec<&str> = map["p"].iter().map(|t| t["id"].as_str().unwrap()).collect();
    assert_eq!(children, vec!["a", "b", "c"]);
    assert_eq!(map["q"].len(), 1);
    assert_eq!(map["q"][0]["id"], "x");
}

// --- terminal-input-mode ---

#[test]
fn terminal_input_mode_contract() {
    use paseo_core_protocol::terminal_input_mode::{
        default_terminal_input_mode_state, feed_terminal_input_mode, public_state,
        terminal_input_mode_preamble, terminal_input_mode_supports_modified_enter,
        TerminalInputModeStateInternal,
    };
    let s0 = TerminalInputModeStateInternal::default();
    assert_eq!(default_terminal_input_mode_state().kitty_keyboard_flags, 0);
    let out = feed_terminal_input_mode(s0.clone(), "\x1b[>7u");
    assert!(out.changed);
    assert_eq!(out.state.kitty_keyboard_flags, 7);
    assert!(terminal_input_mode_supports_modified_enter(&public_state(
        &out.state
    )));
    assert_eq!(
        terminal_input_mode_preamble(&public_state(&out.state)),
        "\x1b[=7;1u"
    );

    // split chunk
    let a = feed_terminal_input_mode(s0.clone(), "\x1b[>");
    assert!(!a.changed);
    assert_eq!(a.state.pending, "\x1b[>");
    let b = feed_terminal_input_mode(a.state, "1u");
    assert!(b.changed);
    assert_eq!(b.state.kitty_keyboard_flags, 1);

    // push/pop
    let p1 = feed_terminal_input_mode(s0.clone(), "\x1b[>1u");
    let p2 = feed_terminal_input_mode(p1.state, "\x1b[>7u");
    assert_eq!(p2.state.kitty_keyboard_flags, 7);
    let p3 = feed_terminal_input_mode(p2.state, "\x1b[<u");
    assert!(p3.changed);
    assert_eq!(p3.state.kitty_keyboard_flags, 1);

    // query
    let q1 = feed_terminal_input_mode(s0.clone(), "\x1b[=3;1u");
    let q2 = feed_terminal_input_mode(q1.state, "\x1b[?u");
    assert_eq!(q2.responses, vec!["\x1b[?3u".to_string()]);
    assert!(!q2.changed);

    // win32 independent + key input ignored
    let w = feed_terminal_input_mode(s0.clone(), "\x1b[?9001h");
    assert!(w.changed);
    assert!(w.state.win32_input_mode);
    assert_eq!(
        terminal_input_mode_preamble(&public_state(&w.state)),
        "\x1b[?9001h"
    );
    let k = feed_terminal_input_mode(s0.clone(), "\x1b[13;2u");
    assert!(!k.changed);
}

// --- agent-timeline-content ---

#[test]
fn agent_timeline_content_contract() {
    use paseo_core_protocol::agent_timeline_content::{
        assert_plugin_timeline_data_size, assert_plugin_timeline_kind,
        limit_agent_timeline_item_content, PLUGIN_TIMELINE_DATA_MAX_BYTES,
    };

    assert_eq!(PLUGIN_TIMELINE_DATA_MAX_BYTES, 64 * 1024);
    assert!(assert_plugin_timeline_kind("a").is_ok());
    assert!(assert_plugin_timeline_kind("my-kebab-1").is_ok());
    assert_eq!(
        assert_plugin_timeline_kind("Bad"),
        Err("Plugin timeline item kind must start with a lowercase letter and contain only lowercase letters, digits, and dashes: \"Bad\"".to_string())
    );
    assert!(assert_plugin_timeline_kind("").is_err());
    assert!(assert_plugin_timeline_kind("1abc").is_err());
    assert!(assert_plugin_timeline_kind("a_b").is_err());
    assert!(assert_plugin_timeline_kind("a/b").is_err());

    assert!(assert_plugin_timeline_data_size(&json!({"k": "v"})).is_ok());
    assert!(assert_plugin_timeline_data_size(&json!("🙂".repeat(4096))).is_ok());
    // 70000 ASCII inside a JSON string exceeds 64 KiB utf8 length.
    assert_eq!(
        assert_plugin_timeline_data_size(&json!("x".repeat(70_000))),
        Err("Plugin timeline item data exceeds 65536 bytes".to_string())
    );

    // Within budget: unchanged-equivalent.
    let small = json!({
        "type": "tool_call", "callId": "small", "name": "Bash", "status": "completed",
        "error": null,
        "detail": {"type": "shell", "command": "ls", "output": "x".repeat(60 * 1024)}
    });
    assert_eq!(limit_agent_timeline_item_content(&small), small);

    // Oversized shell output cut to TOOL_CALL_BUDGET, short fields preserved.
    let text = format!("{}🙂", "x".repeat(1024 * 1024));
    let big = json!({
        "type": "tool_call", "callId": "large-shell", "name": "Bash", "status": "completed",
        "error": null,
        "detail": {"type": "shell", "command": "echo large", "output": text.clone()}
    });
    let limited = limit_agent_timeline_item_content(&big);
    assert_eq!(limited["callId"], "large-shell");
    assert_eq!(limited["detail"]["command"], "echo large");
    let output = limited["detail"]["output"].as_str().unwrap();
    assert!(output.starts_with("xxxx"), "output prefix kept");
    assert!(
        output.contains("…[truncated "),
        "marker present: {}",
        output
    );
    assert!(
        serde_json::to_string(&limited).unwrap().len() <= 64 * 1024,
        "within tool_call budget"
    );
    // Idempotent on the limited value.
    assert_eq!(limit_agent_timeline_item_content(&limited), limited);

    // Oversized data URL replaced whole with marker.
    let url = format!("data:image/jpeg;base64,{}", "A".repeat(14 * 1024 * 1024));
    let shot = json!({
        "type": "tool_call", "callId": "screenshot", "name": "node_repl.js",
        "status": "completed", "error": null,
        "detail": {"type": "unknown", "input": {"index": 1},
                   "output": {"content": [{"type": "image", "url": url}], "note": "captured"}}
    });
    let shot_limited = limit_agent_timeline_item_content(&shot);
    assert_eq!(
        shot_limited["detail"]["output"]["content"][0]["url"],
        "…[truncated 14.0 MB]"
    );
    assert_eq!(shot_limited["detail"]["output"]["note"], "captured");

    // Non-tool items use the 256 KiB budget.
    let msg = json!({"type": "assistant_message", "text": "a".repeat(10 * 1024 * 1024)});
    let msg_limited = limit_agent_timeline_item_content(&msg);
    let msg_text = msg_limited["text"].as_str().unwrap();
    assert!(msg_text.starts_with("aaaa"));
    assert!(msg_text.contains("…[truncated "));
    assert!(serde_json::to_string(&msg_limited).unwrap().len() <= 256 * 1024);

    // Giant arrays drop trailing elements when structure exceeds budget.
    let many = json!({
        "type": "tool_call", "callId": "many", "name": "query", "status": "completed",
        "error": null,
        "detail": {"type": "unknown", "input": null, "output": vec![json!(1); 100_000]}
    });
    let many_limited = limit_agent_timeline_item_content(&many);
    let arr = many_limited["detail"]["output"].as_array().unwrap();
    assert!(arr.len() < 100_000, "trailing dropped");
    assert!(arr.iter().all(|v| *v == json!(1)));
    assert!(serde_json::to_string(&many_limited).unwrap().len() <= 64 * 1024);
}

// --- message defaults engine ---

#[test]
fn message_defaults_contract() {
    use paseo_core_protocol::message_defaults::apply_defaults_node;
    // d/p default insertion
    let node = serde_json::json!({"k":"o","p":{"a":{"k":"d","v":1},"b":{"k":"p","v":{"x":1},"i":{"k":"o","p":{"x":{"k":"d","v":2}}}}}});
    let out = apply_defaults_node(serde_json::json!({}), &node);
    assert_eq!(out, serde_json::json!({"a":1,"b":{"x":1}}));
    // fallback from
    let node =
        serde_json::json!({"k":"o","p":{"workspaceDirectory":{"k":"f","from":"projectRootPath"}}});
    let out = apply_defaults_node(serde_json::json!({"projectRootPath":"/p"}), &node);
    assert_eq!(out["workspaceDirectory"], "/p");
    // matcher
    let node = serde_json::json!({"k":"m","b":[{"m":{"type":"x"},"n":{"k":"o","p":{"y":{"k":"d","v":9}}}}]});
    let out = apply_defaults_node(serde_json::json!({"type":"x"}), &node);
    assert_eq!(out["y"], 9);
}

// workflow_machine
use paseo_core_protocol::workflow_machine::{resolve_transition, validate_state_graph};

#[test]
fn workflow_machine_vectors() {
    // validate: {next} target missing
    assert_eq!(
        validate_state_graph(&json!({
            "a": {"id":"a","on":{"ok":{"next":"missing"}}}
        })),
        json!([{"path":"states.a.on.ok","message":"transition target \"missing\" does not exist in states"}])
    );

    // validate: on.max_loops_exceeded with next===self (guarded by presence, so no cycle issue)
    assert_eq!(
        validate_state_graph(&json!({
            "a": {"id":"a","maxLoops":3,"on":{"max_loops_exceeded":{"next":"a"}}}
        })),
        json!([
            {"path":"states.a.on.max_loops_exceeded","message":"max_loops_exceeded transition on \"a\" cannot target itself"}
        ])
    );

    // validate: unguarded cycle (no state with maxLoops>=1 AND on.max_loops_exceeded)
    assert_eq!(
        validate_state_graph(&json!({
            "a": {"id":"a","on":{"go":{"next":"b"}}},
            "b": {"id":"b","on":{"back":{"next":"a"}}}
        })),
        json!([{"path":"states.a","message":"unguarded cycle detected (a -> b -> a): at least one state in every cycle must declare both maxLoops and on.max_loops_exceeded"}])
    );

    // validate: cycle through guarded state -> no cycle issue
    let guarded_result = validate_state_graph(&json!({
        "a": {"id":"a","on":{"go":{"next":"b"}}},
        "b": {"id":"b","maxLoops":2,"on":{"back":{"next":"a"},"max_loops_exceeded":{"terminal":"done"}}}
    }));
    assert_eq!(guarded_result, json!([]));

    // validate: terminal targets never missing; empty states -> []
    assert_eq!(
        validate_state_graph(&json!({
            "a": {"id":"a","on":{"ok":{"terminal":"done"}}}
        })),
        json!([])
    );
    assert_eq!(validate_state_graph(&json!({})), json!([]));

    // resolve: unknown currentStateId or no on[outcome]/on['*'] -> unhandled
    assert_eq!(
        resolve_transition(
            &json!({"a":{"id":"a","on":{"ok":{"next":"a"}}}}),
            "nope",
            "ok",
            &json!({})
        ),
        json!({"kind":"unhandled","outcome":"ok"})
    );
    assert_eq!(
        resolve_transition(
            &json!({"a":{"id":"a","on":{"ok":{"next":"a"}}}}),
            "a",
            "missing",
            &json!({})
        ),
        json!({"kind":"unhandled","outcome":"missing"})
    );

    // resolve: '*' fallback
    assert_eq!(
        resolve_transition(
            &json!({
                "a":{"id":"a","on":{"*":{"next":"b"}}},
                "b":{"id":"b","on":{}}
            }),
            "a",
            "anything",
            &json!({})
        ),
        json!({"kind":"next","stateId":"b"})
    );

    // resolve: terminal echoed verbatim
    let terminal_target = json!({"terminal":"failed","reason":"boom"});
    let states_terminal = json!({
        "a": {"id":"a","on":{"fail": terminal_target.clone()}}
    });
    assert_eq!(
        resolve_transition(&states_terminal, "a", "fail", &json!({})),
        json!({"kind":"terminal","target": terminal_target})
    );

    // resolve: {next} to missing state -> unhandled with next id
    assert_eq!(
        resolve_transition(
            &json!({"a":{"id":"a","on":{"ok":{"next":"ghost"}}}}),
            "a",
            "ok",
            &json!({})
        ),
        json!({"kind":"unhandled","outcome":"ghost"})
    );

    // resolve: loopCounts[step.id] >= maxLoops (boundary ==) -> follows max_loops_exceeded
    assert_eq!(
        resolve_transition(
            &json!({
                "start":{"id":"start","on":{"go":{"next":"loop"}}},
                "loop":{"id":"loop","maxLoops":2,"on":{"max_loops_exceeded":{"next":"end"}}},
                "end":{"id":"end","on":{}}
            }),
            "start",
            "go",
            &json!({"loop":2})
        ),
        json!({"kind":"next","stateId":"end"})
    );

    // resolve: exceeded with no max_loops_exceeded target -> unhandled max_loops_exceeded
    assert_eq!(
        resolve_transition(
            &json!({
                "start":{"id":"start","on":{"go":{"next":"loop"}}},
                "loop":{"id":"loop","maxLoops":1,"on":{}}
            }),
            "start",
            "go",
            &json!({"loop":1})
        ),
        json!({"kind":"unhandled","outcome":"max_loops_exceeded"})
    );

    // resolve: exceeded-chain revisits a state -> unhandled max_loops_exceeded
    assert_eq!(
        resolve_transition(
            &json!({
                "start":{"id":"start","on":{"go":{"next":"a"}}},
                "a":{"id":"a","maxLoops":1,"on":{"max_loops_exceeded":{"next":"b"}}},
                "b":{"id":"b","maxLoops":1,"on":{"max_loops_exceeded":{"next":"a"}}}
            }),
            "start",
            "go",
            &json!({"a":1,"b":1})
        ),
        json!({"kind":"unhandled","outcome":"max_loops_exceeded"})
    );

    // resolve: loopCounts read by step.id field, not record key; missing count defaults 0
    assert_eq!(
        resolve_transition(
            &json!({
                "start":{"id":"start","on":{"go":{"next":"loopKey"}}},
                "loopKey":{"id":"realId","maxLoops":3,"on":{"max_loops_exceeded":{"next":"end"}}},
                "end":{"id":"end","on":{}}
            }),
            "start",
            "go",
            &json!({"realId":3})
        ),
        json!({"kind":"next","stateId":"end"})
    );
    assert_eq!(
        resolve_transition(
            &json!({
                "start":{"id":"start","on":{"go":{"next":"loopKey"}}},
                "loopKey":{"id":"realId","maxLoops":3,"on":{"max_loops_exceeded":{"next":"end"}}},
                "end":{"id":"end","on":{}}
            }),
            "start",
            "go",
            &json!({})
        ),
        json!({"kind":"next","stateId":"realId"})
    );
}

#[test]
fn terminal_profiles_contract() {
    use paseo_core_protocol::terminal_profiles::{
        format_resolved_command, get_terminal_profile_icon, guess_terminal_profile_icon,
        profile_takes_prompt, resolve_terminal_profile_launch, resolve_terminal_profiles,
        substitute_prompt, terminal_default_profiles,
    };
    use serde_json::json;

    // profileTakesPrompt
    assert!(profile_takes_prompt(
        &json!({"command":"claude","args":["{{{prompt}}}"]})
    ));
    assert!(profile_takes_prompt(
        &json!({"command":"echo","args":["hi {{{prompt}}}"]})
    ));
    assert!(profile_takes_prompt(
        &json!({"command":"echo {{{prompt}}}"})
    ));
    assert!(!profile_takes_prompt(
        &json!({"command":"bash","args":["-lc","ls"]})
    ));
    assert!(!profile_takes_prompt(&json!({"command":"bash"})));

    // substitutePrompt
    assert_eq!(
        substitute_prompt(
            &json!({"command":"claude","args":["{{{prompt}}}"]}),
            "fix bug"
        ),
        json!({"command":"claude","args":["fix bug"]})
    );
    assert_eq!(
        substitute_prompt(&json!({"command":"claude","args":["{{{prompt}}}"]}), ""),
        json!({"command":"claude","args":[]})
    );
    let dropped = substitute_prompt(
        &json!({"command":"opencode","args":["--prompt={{{prompt}}}","--model","x"]}),
        "",
    );
    assert_eq!(
        dropped,
        json!({"command":"opencode","args":["--model","x"]})
    );
    let embedded = substitute_prompt(
        &json!({"command":"echo","args":["hello {{{prompt}}}!"]}),
        "",
    );
    assert_eq!(embedded, json!({"command":"echo","args":["hello !"]}));
    let multi = substitute_prompt(
        &json!({"command":"{{{prompt}}}","args":["{{{prompt}}}","--flag={{{prompt}}}"]}),
        "X",
    );
    assert_eq!(multi, json!({"command":"X","args":["X","--flag=X"]}));
    let verbatim = substitute_prompt(
        &json!({"command":"c","args":["{{{prompt}}}"]}),
        "a\" $var `b`",
    );
    assert_eq!(verbatim, json!({"command":"c","args":["a\" $var `b`"]}));
    let no_args = substitute_prompt(&json!({"command":"bash"}), "");
    assert_eq!(no_args, json!({"command":"bash","args":[]}));

    // formatResolvedCommand
    assert_eq!(
        format_resolved_command(&json!({"command":"codex","args":["--yolo","fix"]})),
        "codex --yolo fix"
    );
    assert_eq!(
        format_resolved_command(&json!({"command":"bash","args":[]})),
        "bash"
    );

    // resolveTerminalProfileLaunch
    assert_eq!(
        resolve_terminal_profile_launch(
            &json!({"id":"claude","name":"Claude Code","command":"claude","args":["{{{prompt}}}"]}),
            "",
        ),
        json!({"name":"Claude Code","command":"claude","args":[]})
    );

    // guessTerminalProfileIcon
    for (cmd, expected) in [
        ("claude", "claude"),
        ("codex", "codex"),
        ("opencode", "opencode"),
        ("copilot", "copilot"),
        ("kiro", "kiro"),
        ("omp", "omp"),
        ("pi", "pi"),
        ("gemini", "gemini"),
        ("cursor", "cursor"),
        ("goose", "goose"),
        ("grok", "grok"),
        ("kimi", "kimi"),
        ("Claude", "claude"),
        ("CODEX", "codex"),
        ("/usr/local/bin/claude", "claude"),
        ("C:\\Program Files\\Codex\\codex.exe", "codex"),
        ("cursor-agent", "cursor"),
    ] {
        assert_eq!(
            guess_terminal_profile_icon(cmd).as_deref(),
            Some(expected),
            "{cmd}"
        );
    }
    for cmd in ["zsh", "bash", "fish", "", "/usr/bin/foo", "cursor-tool"] {
        assert_eq!(guess_terminal_profile_icon(cmd), None, "{cmd}");
    }

    // getTerminalProfileIcon
    assert_eq!(
        get_terminal_profile_icon(&json!({"command":"cursor-agent","icon":"claude"})).as_deref(),
        Some("claude")
    );
    assert_eq!(
        get_terminal_profile_icon(&json!({"command":"cursor-agent"})).as_deref(),
        Some("cursor")
    );
    assert_eq!(
        get_terminal_profile_icon(&json!({"command":"/usr/bin/foo"})),
        None
    );

    // resolveTerminalProfiles defaults
    let defaults = terminal_default_profiles();
    let arr = defaults.as_array().unwrap();
    assert_eq!(arr.len(), 4);
    let ids: Vec<&str> = arr
        .iter()
        .map(|v| v.get("id").unwrap().as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["claude", "codex", "opencode", "pi"]);
    for p in arr {
        assert!(profile_takes_prompt(p));
        let sub = substitute_prompt(p, "");
        assert_eq!(sub.get("command").unwrap(), p.get("command").unwrap());
        assert_eq!(sub.get("args").unwrap(), &json!([]));
    }

    assert_eq!(resolve_terminal_profiles(None), defaults);
    assert_eq!(resolve_terminal_profiles(Some(&json!([]))), json!([]));

    // adoption
    let adopted = resolve_terminal_profiles(Some(&json!([
        {"id":"claude","name":"Claude Code","command":"claude"},
        {"id":"codex","name":"Codex","command":"codex"},
        {"id":"opencode","name":"OpenCode","command":"opencode"},
        {"id":"pi","name":"Pi","command":"pi","args":["--thinking","high"]},
    ])));
    let adopted = adopted.as_array().unwrap();
    assert_eq!(adopted[0].get("args").unwrap(), &json!(["{{{prompt}}}"]));
    assert_eq!(adopted[1].get("args").unwrap(), &json!(["{{{prompt}}}"]));
    assert_eq!(
        adopted[2].get("args").unwrap(),
        &json!(["--prompt={{{prompt}}}"])
    );
    assert_eq!(
        adopted[3].get("args").unwrap(),
        &json!(["--thinking", "high", "{{{prompt}}}"])
    );

    // keyed on base name, not id
    let by_name = resolve_terminal_profiles(Some(&json!([
        {"id":"profile_123_abc","name":"Codex","command":"codex"},
        {"id":"custom","name":"Codex","command":"/usr/local/bin/codex"},
        {"id":"custom2","name":"Claude","command":"C:\\Program Files\\nodejs\\claude.cmd"}
    ])));
    let by_name = by_name.as_array().unwrap();
    assert_eq!(by_name[0].get("args").unwrap(), &json!(["{{{prompt}}}"]));
    assert_eq!(by_name[1].get("args").unwrap(), &json!(["{{{prompt}}}"]));
    assert_eq!(by_name[2].get("args").unwrap(), &json!(["{{{prompt}}}"]));

    // non-adoption: already has sentinel (same value), unknown command, subcommand, mixed
    let sentinel_profile =
        json!({"id":"claude","name":"Claude Code","command":"claude","args":["{{{prompt}}}"]});
    let resolved = resolve_terminal_profiles(Some(&json!([sentinel_profile.clone()])));
    assert_eq!(resolved.as_array().unwrap()[0], sentinel_profile);

    let unknown = json!({"id":"zsh","name":"zsh","command":"zsh"});
    let resolved = resolve_terminal_profiles(Some(&json!([unknown.clone()])));
    assert_eq!(resolved.as_array().unwrap()[0], unknown);

    let gemini = json!({"id":"claude","name":"Gemini","command":"gemini"});
    let resolved = resolve_terminal_profiles(Some(&json!([gemini.clone()])));
    assert_eq!(resolved.as_array().unwrap()[0], gemini);

    let sub =
        json!({"id":"codex","name":"Codex","command":"codex","args":["--profile","work","login"]});
    let resolved = resolve_terminal_profiles(Some(&json!([sub.clone()])));
    assert_eq!(resolved.as_array().unwrap()[0], sub);

    let opencode_run = json!({"id":"opencode","name":"OpenCode","command":"opencode","args":["--model","anthropic/claude","run"]});
    let resolved = resolve_terminal_profiles(Some(&json!([opencode_run.clone()])));
    assert_eq!(resolved.as_array().unwrap()[0], opencode_run);

    let mixed = json!([
        {"id":"claude","name":"Claude Code","command":"claude"},
        {"id":"zsh","name":"zsh","command":"zsh"},
        {"id":"codex","name":"Codex","command":"codex","args":["--profile","work"]}
    ]);
    let resolved = resolve_terminal_profiles(Some(&mixed))
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(resolved[0].get("args").unwrap(), &json!(["{{{prompt}}}"]));
    assert_eq!(resolved[1].get("args"), None);
    assert_eq!(
        resolved[2].get("args").unwrap(),
        &json!(["--profile", "work", "{{{prompt}}}"])
    );

    // global-options-only adopts
    let codex_profile =
        json!({"id":"codex","name":"Codex","command":"codex","args":["--profile","work"]});
    let r = resolve_terminal_profiles(Some(&json!([codex_profile])));
    assert_eq!(
        r.as_array().unwrap()[0].get("args").unwrap(),
        &json!(["--profile", "work", "{{{prompt}}}"])
    );

    let opencode_model = json!({"id":"opencode","name":"OpenCode","command":"opencode","args":["--model","anthropic/claude"]});
    let r = resolve_terminal_profiles(Some(&json!([opencode_model])));
    assert_eq!(
        r.as_array().unwrap()[0].get("args").unwrap(),
        &json!(["--model", "anthropic/claude", "--prompt={{{prompt}}}"])
    );

    let pi_thinking = json!({"id":"pi","name":"Pi","command":"pi","args":["--thinking","high"]});
    let r = resolve_terminal_profiles(Some(&json!([pi_thinking])));
    assert_eq!(
        r.as_array().unwrap()[0].get("args").unwrap(),
        &json!(["--thinking", "high", "{{{prompt}}}"])
    );
}

use paseo_core_protocol::prompt_attachments::{
    build_agent_branch_name_seed, build_agent_prompt, render_prompt_attachment_as_text,
};

#[test]
fn prompt_attachments_vectors() {
    // build_agent_prompt: trimmed string when no images/attachments.
    assert_eq!(build_agent_prompt("  hello  ", None, None), json!("hello"));
    assert_eq!(build_agent_prompt("", None, None), json!(""));
    assert_eq!(build_agent_prompt("  ", Some(&[]), Some(&[])), json!(""));

    // build_agent_prompt ordering: chat_history before prompt, then images, then others.
    let chat_history = json!({
        "type": "text",
        "mimeType": "text/plain",
        "contextKind": "chat_history",
        "title": "Chat history",
        "text": "<chat-history-summary>\nPrevious work\n</chat-history-summary>"
    });
    let issue = json!({
        "type": "github_issue",
        "mimeType": "application/github-issue",
        "number": 55,
        "title": "Issue",
        "url": "https://github.com/getpaseo/paseo/issues/55"
    });
    assert_eq!(
        build_agent_prompt(
            "  Take a different approach  ",
            Some(&[json!({"data": "image-data", "mimeType": "image/png"})]),
            Some(&[issue.clone(), chat_history.clone()])
        ),
        json!([
            chat_history,
            {"type": "text", "text": "Take a different approach"},
            {"type": "image", "data": "image-data", "mimeType": "image/png"},
            issue
        ])
    );

    // build_agent_prompt drops empty prompt block when images present.
    assert_eq!(
        build_agent_prompt(
            "   ",
            Some(&[json!({"data": "d", "mimeType": "image/png"})]),
            None
        ),
        json!([{"type": "image", "data": "d", "mimeType": "image/png"}])
    );

    // render: legacy github_pr.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "github_pr",
            "mimeType": "application/github-pr",
            "number": 123,
            "title": "Fix race in worktree setup",
            "url": "https://github.com/getpaseo/paseo/pull/123",
            "body": "PR body",
            "baseRefName": "main",
            "headRefName": "fix/worktree-race"
        })).unwrap(),
        "GitHub PR #123: Fix race in worktree setup\nhttps://github.com/getpaseo/paseo/pull/123\nBase: main\nHead: fix/worktree-race\n\nPR body"
    );

    // render: forge_change_request (GitLab) with project/base/head/body.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "forge_change_request",
            "mimeType": "application/paseo-forge-change-request",
            "forge": "gitlab",
            "number": 123,
            "title": "Fix race in worktree setup",
            "url": "https://gitlab.com/getpaseo/paseo/-/merge_requests/123",
            "body": "MR body",
            "projectPath": "getpaseo/paseo",
            "baseRefName": "main",
            "headRefName": "fix/worktree-race"
        })).unwrap(),
        "GitLab MR !123: Fix race in worktree setup\nhttps://gitlab.com/getpaseo/paseo/-/merge_requests/123\nProject: getpaseo/paseo\nBase: main\nHead: fix/worktree-race\n\nMR body"
    );

    // forge_issue with unknown forge neutral fallback.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "forge_issue",
            "forge": "unknownforge",
            "number": 7,
            "title": "Something broken",
            "url": "https://example.com/issues/7",
            "projectPath": "acme/widgets",
            "body": "Details"
        })).unwrap(),
        "unknownforge Issue #7: Something broken\nhttps://example.com/issues/7\nProject: acme/widgets\n\nDetails"
    );

    // forge_change_request with unknown forge neutral + no optional fields.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "forge_change_request",
            "forge": "myforge",
            "number": 9,
            "title": "T",
            "url": "https://myforge.example.com/pr/9"
        }))
        .unwrap(),
        "myforge PR #9: T\nhttps://myforge.example.com/pr/9"
    );

    // forge_issue with gitea -> # prefix, PR abbrev not used for issues.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "forge_issue",
            "forge": "gitea",
            "number": 3,
            "title": "Bug",
            "url": "https://gitea.com/a/b/issues/3"
        }))
        .unwrap(),
        "Gitea Issue #3: Bug\nhttps://gitea.com/a/b/issues/3"
    );

    // legacy github_issue.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "github_issue",
            "number": 55,
            "title": "Issue",
            "url": "https://github.com/getpaseo/paseo/issues/55"
        }))
        .unwrap(),
        "GitHub Issue #55: Issue\nhttps://github.com/getpaseo/paseo/issues/55"
    );

    // review with Base.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "review",
            "cwd": "/tmp/repo",
            "mode": "base",
            "baseRef": "main",
            "comments": [{
                "filePath": "src/index.ts",
                "side": "new",
                "lineNumber": 42,
                "body": "Please guard this nullable value.",
                "context": {
                    "hunkHeader": "@@ -40,3 +40,4 @@",
                    "targetLine": {"oldLineNumber": null, "newLineNumber": 42, "type": "add", "content": "const value = maybeNull.name;"},
                    "lines": [
                        {"oldLineNumber": 41, "newLineNumber": 41, "type": "context", "content": "const before = true;"},
                        {"oldLineNumber": null, "newLineNumber": 42, "type": "add", "content": "const value = maybeNull.name;"}
                    ]
                }
            }]
        })).unwrap(),
        "Paseo review attachment (base)\nCWD: /tmp/repo\nBase: main\n\nComment 1: src/index.ts:new:42\nPlease guard this nullable value.\n@@ -40,3 +40,4 @@\n  41 41  const before = true;\n>  - 42 +const value = maybeNull.name;"
    );

    // review without baseRef; remove marker; padded numbers; null -> "-".
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "review",
            "cwd": "/repo",
            "mode": "all",
            "comments": [{
                "filePath": "a.ts",
                "side": "old",
                "lineNumber": 1,
                "body": "B",
                "context": {
                    "hunkHeader": "@@ @@",
                    "targetLine": {"oldLineNumber": 1, "newLineNumber": null, "type": "remove", "content": "gone"},
                    "lines": [
                        {"oldLineNumber": 1, "newLineNumber": null, "type": "remove", "content": "gone"}
                    ]
                }
            }]
        })).unwrap(),
        "Paseo review attachment (all)\nCWD: /repo\n\nComment 1: a.ts:old:1\nB\n@@ @@\n>  1  - -gone"
    );

    // text passthrough.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "text",
            "mimeType": "text/plain",
            "title": "Browser element",
            "text": "<browser-element>button.primary</browser-element>"
        }))
        .unwrap(),
        "<browser-element>button.primary</browser-element>"
    );

    // uploaded_file summary.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({
            "type": "uploaded_file",
            "id": "upload_req-upload",
            "fileName": "notes.txt",
            "mimeType": "text/plain",
            "size": 11,
            "path": "/tmp/paseo/uploads/upload_req-upload/notes.txt"
        })).unwrap(),
        "Uploaded file: notes.txt\nPath: /tmp/paseo/uploads/upload_req-upload/notes.txt\nMIME: text/plain\nSize: 11 bytes"
    );

    // unreachable type errors like TS throw.
    assert_eq!(
        render_prompt_attachment_as_text(&json!({"type": "bogus"})).unwrap_err(),
        "unreachable"
    );

    // build_agent_branch_name_seed: empty/whitespace -> None.
    assert_eq!(build_agent_branch_name_seed(None), Ok(None));
    assert_eq!(build_agent_branch_name_seed(Some(&json!({}))), Ok(None));
    assert_eq!(
        build_agent_branch_name_seed(Some(&json!({"prompt": "   "}))),
        Ok(None)
    );
    assert_eq!(
        build_agent_branch_name_seed(Some(&json!({"attachments": []}))),
        Ok(None)
    );
    assert_eq!(
        build_agent_branch_name_seed(Some(&json!({"imageCount": 0}))),
        Ok(None)
    );

    // branch-name seed wraps prompt + rendered attachments.
    assert_eq!(
        build_agent_branch_name_seed(Some(&json!({
            "prompt": "Investigate flaky test",
            "attachments": [{
                "type": "github_pr",
                "mimeType": "application/github-pr",
                "number": 123,
                "title": "Fix worktree naming",
                "url": "https://github.com/getpaseo/paseo/pull/123",
                "baseRefName": "main",
                "headRefName": "fix/worktree-naming"
            }]
        }))),
        Ok(Some("<user-prompt>\nInvestigate flaky test\n</user-prompt>\n\n<attachments>\nGitHub PR #123: Fix worktree naming\nhttps://github.com/getpaseo/paseo/pull/123\nBase: main\nHead: fix/worktree-naming\n</attachments>".to_string()))
    );

    // imageCount summary: singular and plural, combined with prompt.
    assert_eq!(
        build_agent_branch_name_seed(Some(&json!({"prompt": "Hi", "imageCount": 1}))),
        Ok(Some("<user-prompt>\nHi\n</user-prompt>\n\n<attachments>\n1 image attachment\n</attachments>".to_string()))
    );
    assert_eq!(
        build_agent_branch_name_seed(Some(&json!({"prompt": "Hi", "imageCount": 3}))),
        Ok(Some("<user-prompt>\nHi\n</user-prompt>\n\n<attachments>\n3 image attachments\n</attachments>".to_string()))
    );

    // prompt is trimmed; blank-prompt + attachment drops prompt block; rendered text trimmed.
    assert_eq!(
        build_agent_branch_name_seed(Some(&json!({
            "prompt": "  ",
            "attachments": [{"type": "text", "text": "  hello  "}]
        }))),
        Ok(Some("<attachments>\nhello\n</attachments>".to_string()))
    );

    // attachments-only (no prompt, no imageCount) and multiple attachments joined by blank line.
    assert_eq!(
        build_agent_branch_name_seed(Some(&json!({
            "attachments": [
                {"type": "text", "text": "one"},
                {"type": "text", "text": "two"}
            ]
        }))),
        Ok(Some(
            "<attachments>\none\n\ntwo\n</attachments>".to_string()
        ))
    );
}

#[test]
fn host_target_contract() {
    use paseo_core_protocol::host_target::{local_listen_of_host_target, parse_host_target};

    let desc = |s: &str| {
        parse_host_target(s)
            .expect("parse")
            .get("description")
            .cloned()
            .unwrap_or_else(|| Value::Null)
    };
    assert_eq!(desc("127.0.0.1:6767"), json!("tcp://127.0.0.1:6767"));
    assert_eq!(desc("4321"), json!("tcp://127.0.0.1:4321"));
    assert_eq!(desc("[::1]:4321"), json!("tcp://[::1]:4321"));
    assert_eq!(
        desc("unix:///tmp/paseo.sock"),
        json!("unix:///tmp/paseo.sock")
    );
    assert_eq!(
        desc("pipe://\\\\.\\pipe\\paseo"),
        json!("pipe://\\\\.\\pipe\\paseo")
    );
    assert_eq!(
        desc("wss://example.com/custom?token=secret"),
        json!("wss://example.com")
    );
    assert_eq!(
        desc("tcp://example.com:6767?password=secret"),
        json!("tcp://example.com:6767")
    );

    let ssh = parse_host_target("ssh://deploy@build-box:2222?daemonPort=7777&password=secret")
        .expect("ssh");
    assert_eq!(ssh.get("kind").cloned(), Some(json!("ssh")));
    assert_eq!(
        ssh.get("ssh").cloned(),
        Some(json!({"host":"deploy@build-box","sshPort":2222,"daemonPort":7777}))
    );
    assert_eq!(ssh.get("password").cloned(), Some(json!("secret")));
    assert_eq!(
        desc("ssh://deploy@build-box:2222?daemonPort=7777&password=secret"),
        json!("ssh://build-box:2222 (daemon port 7777)")
    );

    for bad in [
        "",
        "ssh://-bad",
        "ssh://user:secret@host",
        "ssh://host?unknown=secret",
        "unix://",
        "tcp://host:0",
        "C:\\Users\\socket",
        "alice:example-secret@localhost:6767",
        "not-a-scheme://localhost:6767",
        "localhost/path:6767",
        "localhost?password=example-secret:6767",
        "localhost#example-secret:6767",
        "tcp://localhost/path:6767",
        "relay://alice:example-secret@localhost:6767/server?key=private",
    ] {
        let err = parse_host_target(bad).unwrap_err();
        assert_eq!(err, "Invalid host connection. Use host:port, ws(s)://, tcp://, unix://, pipe://, ssh:// or a pairing URL.", "bad={bad}");
    }

    assert_eq!(
        desc("build-box.example.:6767"),
        json!("tcp://build-box.example.:6767")
    );
    let alias = parse_host_target("ssh://deploy@my_ssh-alias").expect("alias");
    assert_eq!(
        alias.get("ssh").and_then(|s| s.get("host")).cloned(),
        Some(json!("deploy@my_ssh-alias"))
    );
    assert_eq!(
        desc("ssh://alice%3Aexample-secret@my-alias"),
        json!("ssh://my-alias (daemon port 6767)")
    );

    // offer with malformed endpoints
    for endpoint in [
        "alice:example-secret@localhost:6767",
        "localhost/path:6767",
        "localhost?token=example-secret:6767",
    ] {
        // base64url encode via connection_offer roundtrip not available in test env; use bps of json without padding
        let offer_json = format!(
            r#"{{"v":2,"serverId":"srv_test","daemonPublicKeyB64":"private-key","relay":{{"endpoint":"{}","useTls":false}}}}"#,
            endpoint
        );
        // reuse manual base64url
        let enc = {
            const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
            let bytes = offer_json.as_bytes();
            let mut out = String::new();
            let mut i = 0usize;
            while i < bytes.len() {
                let rem = bytes.len() - i;
                let b0 = bytes[i] as u32;
                if rem >= 3 {
                    let n = (b0 << 16) | ((bytes[i + 1] as u32) << 8) | (bytes[i + 2] as u32);
                    out.push(T[(n >> 18) as usize & 63] as char);
                    out.push(T[(n >> 12) as usize & 63] as char);
                    out.push(T[(n >> 6) as usize & 63] as char);
                    out.push(T[n as usize & 63] as char);
                    i += 3;
                } else if rem == 2 {
                    let n = (b0 << 16) | ((bytes[i + 1] as u32) << 8);
                    out.push(T[(n >> 18) as usize & 63] as char);
                    out.push(T[(n >> 12) as usize & 63] as char);
                    out.push(T[(n >> 6) as usize & 63] as char);
                    i += 2;
                } else {
                    let n = b0 << 16;
                    out.push(T[(n >> 18) as usize & 63] as char);
                    out.push(T[(n >> 12) as usize & 63] as char);
                    i += 1;
                }
            }
            out
        };
        let url = format!("https://app.paseo.sh/#offer={enc}");
        assert!(parse_host_target(&url).is_err(), "endpoint {endpoint}");
    }

    let listen = |s: &str| local_listen_of_host_target(&parse_host_target(s).expect("parse"));
    assert_eq!(listen("127.0.0.1:6767").as_deref(), Some("127.0.0.1:6767"));
    assert_eq!(listen("4321").as_deref(), Some("127.0.0.1:4321"));
    assert_eq!(
        listen("tcp://[::1]:4321?password=secret").as_deref(),
        Some("[::1]:4321")
    );
    assert_eq!(
        listen("tcp://example.com:6767?ssl=true").as_deref(),
        Some("example.com:6767")
    );
    assert_eq!(
        listen("ws://localhost:6767/ws").as_deref(),
        Some("localhost:6767")
    );
    assert_eq!(
        listen("wss://example.com/ws").as_deref(),
        Some("example.com:443")
    );
    assert_eq!(
        listen("unix:///tmp/paseo.sock").as_deref(),
        Some("unix:///tmp/paseo.sock")
    );
    assert_eq!(
        listen("/tmp/paseo.sock").as_deref(),
        Some("unix:///tmp/paseo.sock")
    );
    assert_eq!(
        listen("~/paseo.sock").as_deref(),
        Some("unix://~/paseo.sock")
    );
    assert_eq!(
        listen("pipe://\\\\.\\pipe\\paseo").as_deref(),
        Some("pipe://\\\\.\\pipe\\paseo")
    );
    assert_eq!(
        listen("\\\\.\\pipe\\paseo").as_deref(),
        Some("pipe://\\\\.\\pipe\\paseo")
    );

    assert_eq!(listen("ssh://box?daemonPort=7000"), None);
    assert_eq!(
        listen("relay://relay.example.test:443/srv_test?key=public-key"),
        None
    );

    // additional spot checks aligning with harness: ws pathname default, tcp password carry, relay description
    let ws = parse_host_target("ws://localhost:6767").expect("ws");
    assert_eq!(
        ws.get("url").cloned(),
        Some(json!("ws://localhost:6767/ws"))
    );
    let tcp = parse_host_target("tcp://example.com:6767?password=secret&ssl=true").expect("tcp");
    assert_eq!(tcp.get("password").cloned(), Some(json!("secret")));
    assert_eq!(
        tcp.get("url").cloned(),
        Some(json!("wss://example.com:6767/ws"))
    );
    let relay =
        parse_host_target("relay://relay.example.test:443/srv_test?key=public-key").expect("relay");
    assert_eq!(
        relay.get("description").cloned(),
        Some(json!("relay://relay.example.test:443/srv_test"))
    );
}

use paseo_core_protocol::acp_tool_call_detail::standard_tool_call_detail;

#[test]
fn acp_tool_call_detail_read_search_execute_fetch_think() {
    // read: locations[0] wins, content from text, offset/limit from input
    assert_eq!(
        standard_tool_call_detail(&json!({
            "id":"1","title":"Read /a.ts","kind":"read","status":"completed",
            "input":{"offset":3,"limit":10},"output":{"content":"out"},
            "content":[{"type":"content","content":{"type":"text","text":"hello"}}],
            "locations":["/a.ts"]
        })),
        json!({"type":"read","filePath":"/a.ts","content":"hello","offset":3,"limit":10})
    );
    // read: falls back to input.path then content from output.text
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Read","kind":"read","status":"completed",
            "input":{"path":"/b.ts","line":5},"output":{"text":"file-body"},
            "locations":[]
        })),
        json!({"type":"read","filePath":"/b.ts","content":"file-body","offset":5})
    );
    // read: falls back to title
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"/c.ts","kind":"read","status":"completed",
            "input":null,"output":null,"locations":[]
        })),
        json!({"type":"read","filePath":"/c.ts"})
    );
    // search: query from pattern, filePaths only when locations non-empty
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Search","kind":"search","status":"completed",
            "input":{"pattern":"foo"},"output":{"content":"matches"},
            "locations":["/x.ts","/y.ts"]
        })),
        json!({"type":"search","query":"foo","toolName":"search","content":"matches","filePaths":["/x.ts","/y.ts"]})
    );
    // search: no locations => filePaths omitted (undefined in JS)
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"q-title","kind":"search","status":"completed",
            "input":null,"output":null,"locations":[]
        })),
        json!({"type":"search","query":"q-title","toolName":"search"})
    );
    // execute: shell joins command+string args, cwd/output/exitCode
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Run make","kind":"execute","status":"completed",
            "input":{"command":"make","args":["test","--fast"],"cwd":"/repo"},
            "output":{"text":"ok","exitCode":0},
            "locations":[]
        })),
        json!({"type":"shell","command":"make test --fast","cwd":"/repo","output":"ok","exitCode":0})
    );
    // execute: non-string args filtered; no args => bare command
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Run git","kind":"execute","status":"completed",
            "input":{"command":"git","args":[1,true,"status"]},
            "output":null,"locations":[]
        })),
        json!({"type":"shell","command":"git status"})
    );
    // fetch: url/prompt/result/code
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Fetch","kind":"fetch","status":"completed",
            "input":{"url":"https://example.com","prompt":"summarize"},
            "output":{"result":"page","status":200},
            "locations":[]
        })),
        json!({"type":"fetch","url":"https://example.com","prompt":"summarize","result":"page","code":200})
    );
    // fetch: url falls back to title
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"https://fallback.test","kind":"fetch","status":"completed",
            "input":null,"output":{"text":"body","code":404},
            "locations":[]
        })),
        json!({"type":"fetch","url":"https://fallback.test","result":"body","code":404})
    );
    // think / switch_mode: plain_text with fixed icons
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Thinking","kind":"think","status":"completed",
            "input":null,"output":null,
            "content":[{"type":"content","content":{"type":"text","text":"deep thought"}}],
            "locations":[]
        })),
        json!({"type":"plain_text","label":"Thinking","icon":"brain","text":"deep thought"})
    );
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Switching","kind":"switch_mode","status":"completed",
            "input":null,"output":null,
            "content":[{"type":"content","content":{"type":"text","text":"plan mode"}}],
            "locations":[]
        })),
        json!({"type":"plain_text","label":"Switching","icon":"sparkles","text":"plan mode"})
    );
}

#[test]
fn acp_tool_call_detail_edit_delete_and_fallbacks() {
    // edit via kind: filePath from locations, old/new from input
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Edit /a.ts","kind":"edit","status":"completed",
            "input":{"oldString":"old","newString":"new"},
            "output":null,"locations":["/a.ts"]
        })),
        json!({"type":"edit","filePath":"/a.ts","oldString":"old","newString":"new"})
    );
    // edit with diff content block: path/oldText/newText win over input
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Edit","kind":"edit","status":"completed",
            "input":{"filePath":"/input.ts","oldString":"in-old","newString":"in-new"},
            "output":null,
            "content":[{"type":"diff","path":"/diff.ts","oldText":"diff-old","newText":"diff-new"}],
            "locations":["/loc.ts"]
        })),
        json!({"type":"edit","filePath":"/diff.ts","oldString":"diff-old","newString":"diff-new"})
    );
    // edit: unifiedDiff from input wins over text; empty old/new preserved by fileText ("" is kept)
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Edit","kind":"edit","status":"completed",
            "input":{"path":"/e.ts","oldString":"","newString":"","unifiedDiff":"@@ -1 +1 @@"},
            "output":null,"locations":[]
        })),
        json!({"type":"edit","filePath":"/e.ts","oldString":"","newString":"","unifiedDiff":"@@ -1 +1 @@"})
    );
    // delete: forces newString="", oldString from oldText, unifiedDiff = text
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Delete","kind":"delete","status":"completed",
            "input":{"oldText":"to-delete","newString":"should-not-appear"},
            "output":null,
            "content":[{"type":"content","content":{"type":"text","text":"deleted text"}}],
            "locations":["/d.ts"]
        })),
        json!({"type":"edit","filePath":"/d.ts","oldString":"to-delete","newString":"","unifiedDiff":"deleted text"})
    );
    // delete with diff block: oldText from diff, unifiedDiff is still text()
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Delete","kind":"delete","status":"completed",
            "input":{"oldText":"input-old"},
            "output":null,
            "content":[
                {"type":"diff","path":"/dd.ts","oldText":"diff-old","newText":"diff-new"},
                {"type":"content","content":{"type":"text","text":"summary"}}
            ],
            "locations":["/ignored.ts"]
        })),
        json!({"type":"edit","filePath":"/dd.ts","oldString":"diff-old","newString":"","unifiedDiff":"summary"})
    );
    // unknown kind, name containing "edit" (case-insensitive) -> editDetail
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Edit it","name":"MyEDITTool","status":"completed",
            "input":{"filePath":"/z.ts","oldString":"a","newString":"b"},
            "output":null,"locations":[]
        })),
        json!({"type":"edit","filePath":"/z.ts","oldString":"a","newString":"b"})
    );
    // unknown kind with text content but null input/output -> plain_text wrench
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Mystery","kind":"weird","status":"completed",
            "input":null,"output":null,
            "content":[{"type":"content","content":{"type":"text","text":"hello world"}}],
            "locations":[]
        })),
        json!({"type":"plain_text","label":"Mystery","icon":"wrench","text":"hello world"})
    );
    // fallback: unknown preserves raw input/output
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Mystery","kind":"weird","status":"completed",
            "input":{"a":1},"output":{"b":2},"locations":[]
        })),
        json!({"type":"unknown","input":{"a":1},"output":{"b":2}})
    );
    // fallback: text present but input non-null -> unknown (not plain_text)
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Mystery","kind":"weird","status":"completed",
            "input":{"a":1},"output":null,
            "content":[{"type":"content","content":{"type":"text","text":"hi"}}],
            "locations":[]
        })),
        json!({"type":"unknown","input":{"a":1},"output":null})
    );
}

#[test]
fn acp_tool_call_detail_guards_and_content_text() {
    // contentText: joins only type=content + nested text blocks with non-empty text; skips others
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Thinking","kind":"think","status":"completed",
            "input":null,"output":null,
            "content":[
                {"type":"content","content":{"type":"text","text":"first"}},
                {"type":"content","content":{"type":"text","text":""}},
                {"type":"content","content":{"type":"image","data":"x"}},
                {"type":"diff","path":"/p"},
                {"type":"content"},
                {"type":"content","content":{"type":"text","text":"second"}},
                "not-an-object",
                null
            ],
            "locations":[]
        })),
        json!({"type":"plain_text","label":"Thinking","icon":"brain","text":"first\nsecond"})
    );
    // contentText undefined when no qualifying blocks -> text key omitted
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Thinking","kind":"think","status":"completed",
            "input":null,"output":null,
            "content":[{"type":"content","content":{"type":"text","text":""}}],
            "locations":[]
        })),
        json!({"type":"plain_text","label":"Thinking","icon":"brain"})
    );
    // string(): whitespace-only rejected, falls back to title
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"/title.ts","kind":"read","status":"completed",
            "input":{"path":"   "},"output":null,"locations":[]
        })),
        json!({"type":"read","filePath":"/title.ts"})
    );
    // string(): returns original untrimmed value
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"x","kind":"read","status":"completed",
            "input":{"path":"  /pad.ts  "},"output":null,"locations":[]
        })),
        json!({"type":"read","filePath":"  /pad.ts  "})
    );
    // record(): array input treated as {}, string output treated as {}
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"/fallback.ts","kind":"read","status":"completed",
            "input":[1,2],"output":"nope","locations":[]
        })),
        json!({"type":"read","filePath":"/fallback.ts"})
    );
    // number(): non-number entries skipped, finite only
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"x","kind":"execute","status":"completed",
            "input":{"command":"pwd"},"output":{"exitCode":"0"},
            "locations":[]
        })),
        json!({"type":"shell","command":"pwd"})
    );
    // locations missing (not an array) treated as empty
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"Search me","kind":"search","status":"completed",
            "input":null,"output":null
        })),
        json!({"type":"search","query":"Search me","toolName":"search"})
    );
    // missing kind + name with edit (lowercase check) still routes to editDetail
    assert_eq!(
        standard_tool_call_detail(&json!({
            "title":"T","name":"file_edit","status":"completed",
            "input":{"filePath":"/m.ts","oldString":"x"},
            "output":null,"locations":[]
        })),
        json!({"type":"edit","filePath":"/m.ts","oldString":"x"})
    );
    // non-object call -> unknown with null input/output (JSON boundary)
    assert_eq!(
        standard_tool_call_detail(&json!(42)),
        json!({"type":"unknown","input":null,"output":null})
    );
}

// --- js scanner ---

#[test]
fn js_scanner_contract() {
    use paseo_core_protocol::js_scanner::find_closing_brace;

    // TS: findClosingBrace scans forward; '{' at depth-0 increments depth (so start at the
    // opening brace returns the matching close of that brace's *inner* scope, i.e. -1 for
    // a single-level brace unless start is after the opening). Matches TS ground truth.
    assert_eq!(find_closing_brace("{a}b}", 1), 2);
    assert_eq!(find_closing_brace("{a}b}", 0), 4); // sees final } after closing inner
    assert_eq!(find_closing_brace("no brace", 0), -1);
    assert_eq!(find_closing_brace("x}y", 0), 1);
    // nested
    assert_eq!(find_closing_brace("{{}}", 0), -1);
    assert_eq!(find_closing_brace("{{}}", 1), 3);
    assert_eq!(find_closing_brace("{ { x } }", 1), 8);
    // string with brace inside
    assert_eq!(find_closing_brace("{a: 'x}y'} rest", 1), 9);
    // line comment hides close
    assert_eq!(find_closing_brace("{a} // } comment\nz}", 0), 18);
    // block comment
    assert_eq!(find_closing_brace("{a /* } */}", 1), 10);
    // regex literal
    assert_eq!(find_closing_brace("{x: /}/}", 1), 7);
    // division is not regex
    assert_eq!(find_closing_brace("{a / 2}", 1), 6);
    // template literal with substitution
    assert_eq!(find_closing_brace("{`v${a}w`}", 1), 9);
    // start offset mid-text
    assert_eq!(find_closing_brace("prefix{ok}", 7), 9);
    // regex after keyword
    assert_eq!(find_closing_brace("{return /}/}", 1), 11);
}

// --- highlight colors ---

#[test]
fn highlight_colors_contract() {
    use paseo_core_protocol::highlight_colors::{dark_highlight_colors, light_highlight_colors};
    let dark = dark_highlight_colors();
    let light = light_highlight_colors();
    assert_eq!(dark["keyword"], "#ff7b72");
    assert_eq!(dark["diffAddition"], "#3fb950");
    assert_eq!(light["keyword"], "#cf222e");
    assert_eq!(light["diffDeletion"], "#cf222e");
    assert_eq!(dark.as_object().unwrap().len(), 22);
    assert_eq!(light.as_object().unwrap().len(), 22);
}

// --- highlight themes ---

#[test]
fn highlight_themes_contract() {
    use paseo_core_protocol::highlight_themes::{
        is_syntax_theme_id, resolve_syntax_colors, syntax_theme_ids,
    };
    assert_eq!(syntax_theme_ids().len(), 8);
    assert!(is_syntax_theme_id("github"));
    assert!(!is_syntax_theme_id("nope"));
    let d = resolve_syntax_colors("dracula", "light").unwrap();
    assert_eq!(d["diffDeletion"], "#ff5555");
    let g_dark = resolve_syntax_colors("github", "dark").unwrap();
    assert_eq!(g_dark["keyword"], "#ff7b72");
    let cat = resolve_syntax_colors("catppuccin", "dark").unwrap();
    assert_eq!(cat["variable"], "#cdd6f4");
    assert_eq!(resolve_syntax_colors("nope", "dark"), None);
}

// --- server schedule cron (UTC subset) ---

#[test]
fn schedule_cron_utc_contract() {
    use paseo_core_protocol::schedule_cron::{
        compute_next_run_at_every, compute_next_run_at_utc, validate_cron_expression_only,
    };
    // every
    assert_eq!(
        compute_next_run_at_every(1767225600000, 5 * 60_000).as_deref(),
        Some("2026-01-01T00:05:00.000Z")
    );
    // cron minute in UTC (2026-01-05 Mon 09:14:30 -> 09:15)
    assert_eq!(
        compute_next_run_at_utc("15 9 * * 1-5", 1767604470000).unwrap(),
        "2026-01-05T09:15:00.000Z"
    );
    // day semantics: either restricted
    assert_eq!(
        compute_next_run_at_utc("0 9 1 * 1", 1792195200000).unwrap(),
        "2026-10-19T09:00:00.000Z"
    );
    // leap / wildcard cases from cron.test.ts
    assert_eq!(
        compute_next_run_at_utc("0 9 1 * *", 1792719600000).unwrap(),
        "2026-11-01T09:00:00.000Z"
    );
    // invalid expression passes through error message
    assert!(compute_next_run_at_utc("not-a-valid-cron", 0).is_err());
    assert_eq!(
        validate_cron_expression_only("not-a-valid-cron"),
        Some("Cron expressions must have 5 fields".to_string())
    );
}

// --- highlight parsers (selection seam) ---

#[test]
fn highlight_parsers_contract() {
    use paseo_core_protocol::highlight_parsers::{
        get_language_key_for_file, get_supported_extensions, is_language_supported,
    };
    assert_eq!(get_language_key_for_file("src/main.ts"), Some("typescript"));
    assert_eq!(get_language_key_for_file("Dockerfile"), Some("dockerfile"));
    assert_eq!(
        get_language_key_for_file("a/DOCKERFILE"),
        Some("dockerfile")
    );
    assert_eq!(get_language_key_for_file("Gemfile"), Some("ruby"));
    assert_eq!(get_language_key_for_file("CMakeLists.txt"), Some("cmake"));
    // bare key: TS uses whole filename as ext when no dot and basename===filename
    assert_eq!(get_language_key_for_file("ts"), Some("typescript"));
    assert_eq!(get_language_key_for_file("dir/noext"), None);
    assert_eq!(get_language_key_for_file("noext"), None);
    assert!(is_language_supported("x.py"));
    assert!(!is_language_supported("x.unknownzz"));
    assert!(get_supported_extensions().contains(&"tsx"));
    assert!(get_supported_extensions().contains(&"dockerfile"));
}

// --- background work store (seam: token) ---

#[test]
fn background_work_contract() {
    use paseo_core_protocol::background_work::*;
    let state = json!({"provider":{},"daemon":{}});
    let r1 = apply(
        &state,
        "agent-a",
        &json!([{"id":"bash-1","kind":"shell","description":"sleep 20"}]),
        "2026-10-06T10:00:00.000Z",
        "tok1",
    );
    assert_eq!(
        r1["result"],
        json!([{"id":"bash-1","kind":"shell","description":"sleep 20","startedAt":"2026-10-06T10:00:00.000Z"}])
    );
    let state1 = r1["state"].clone();
    // no-change -> null
    let r2 = apply(
        &state1,
        "agent-a",
        &json!([{"id":"bash-1","kind":"shell","description":"sleep 20"}]),
        "2026-10-06T10:05:00.000Z",
        "tok2",
    );
    assert_eq!(r2["result"], Value::Null);
    // first-wins duplicate
    let r3 = apply(
        &state,
        "agent-a",
        &json!([{"id":"bash-1","kind":"shell","description":"first"},{"id":"bash-1","kind":"shell","description":"second"}]),
        "2026-10-06T10:00:00.000Z",
        "tok1",
    );
    assert_eq!(r3["result"][0]["description"], "first");
    // summary unknown vs empty: fresh state has no agent -> null; after apply([]) -> {count:0}
    assert_eq!(summary(&state, "agent-a"), Value::Null);
    let empty_apply = apply(
        &state,
        "agent-a",
        &json!([]),
        "2026-10-06T10:00:00.000Z",
        "tok1",
    );
    assert_eq!(
        summary(&empty_apply["state"], "agent-a"),
        json!({"count":0})
    );
    let cleared = clear(&state1, "agent-a");
    assert_eq!(summary(&cleared["state"], "agent-a"), Value::Null);
    // stop token: canStop true gets token; re-apply keeps it
    let r4 = apply(
        &state,
        "agent",
        &json!([{"id":"1","kind":"shell","description":null,"canStop":true}]),
        "2026-10-06T10:00:00.000Z",
        "tok-A",
    );
    assert_eq!(r4["result"][0]["stopToken"], "tok-A");
    let auth = authorize_provider_stop(&r4["state"], "agent", "1", "tok-A");
    assert_eq!(auth["ok"], true);
    // daemon item
    let d1 = set_daemon(
        &state,
        "agent",
        "heartbeat",
        "hb1",
        "heartbeat",
        None,
        "2026-10-06T10:00:00.000Z",
        true,
        "tok-D",
    );
    assert_eq!(d1["result"][0]["id"], "heartbeat:hb1");
    assert!(daemon_authorized(
        &d1["state"],
        "agent",
        "heartbeat:hb1",
        "tok-D"
    ));
}

// --- workspace script runtime store ---

#[test]
fn workspace_script_runtime_store_contract() {
    use paseo_core_protocol::workspace_script_runtime_store as s;
    let mut st = s::empty_state();
    let entry = json!({"workspaceId":"w1","scriptName":"web","type":"service","lifecycle":"running","terminalId":"t1","exitCode":null});
    st = s::set(&st, &entry);
    assert_eq!(s::get(&st, "w1", "web"), entry);
    assert_eq!(s::list_for_workspace(&st, "w1"), vec![entry.clone()]);
    assert!(s::is_running(&st, "w1", "web"));
    let st2 = s::remove(&st, "w1", "web");
    assert_eq!(s::get(&st2, "w1", "web"), json!(null));
    assert_eq!(
        s::list_for_workspace(&st2, "w1"),
        Vec::<serde_json::Value>::new()
    );
}

// --- host channel flow control ---

#[test]
fn host_channel_flow_control_contract() {
    use paseo_core_protocol::host_channel_flow_control as fc;
    let st = fc::empty_state();
    let b = fc::begin_send(&st, 10);
    assert_eq!(b["ok"], true);
    assert_eq!(b["sequence"], 1);
    let st2 = b["state"].clone();
    let ack = fc::acknowledge(&st2, 1);
    assert_eq!(ack["found"], true);
    let fin = fc::finish_send(&st2, 1, 10);
    assert_eq!(fin["state"]["bytes"], 0);
    let closed = fc::close(&st2);
    assert_eq!(closed["state"]["closed"], true);
    let b2 = fc::begin_send(&closed["state"], 1);
    assert_eq!(b2["ok"], false);
}

// --- tiny test-utils ports ---

#[test]
fn temp_github_repo_and_platform_contract() {
    use paseo_core_protocol::temp_github_repo::{
        create_temp_github_repo_name, TEMP_GITHUB_REPO_PREFIX,
    };
    use paseo_core_protocol::test_utils_platform::is_platform;
    assert_eq!(TEMP_GITHUB_REPO_PREFIX, "paseotmp-");
    assert_eq!(
        create_temp_github_repo_name("e2e", 123, "abcd12"),
        "paseotmp-e2e-123-abcd12"
    );
    assert!(is_platform(
        "darwin",
        &["linux".to_string(), "darwin".to_string()]
    ));
    assert!(!is_platform("win32", &["linux".to_string()]));
}
