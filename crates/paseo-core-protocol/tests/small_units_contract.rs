//! Native contract tests for the small pure batch:
//! record-patch, plugin-session-identity, lifecycle-reasons,
//! client-message-id, relationship-retry, provider-history-timestamps,
//! listen, audio-utils, launch-wrap, system-prompt, paseo-tool-policy,
//! agent-archive, duration, git-quoted-path, git-rev-parse-path,
//! display-model, stale-provider-session-error, base64, host-route.

use paseo_core_protocol::agent_archive::build_archived_agent_record;
use paseo_core_protocol::audio_utils::{infer_audio_extension, sanitize_for_filename};
use paseo_core_protocol::base64_codec::{array_buffer_to_base64, base64_to_array_buffer};
use paseo_core_protocol::client_message_id::{
    normalize_client_message_id, resolve_client_message_id,
};
use paseo_core_protocol::display_model::resolve_display_model;
use paseo_core_protocol::duration::parse_duration_ms;
use paseo_core_protocol::git_quoted_path::unquote_git_path;
use paseo_core_protocol::git_rev_parse_path::{
    parse_git_rev_parse_path, resolve_git_rev_parse_path,
};
use paseo_core_protocol::host_route::{decode_host_route_frame, encode_host_route_frame};
use paseo_core_protocol::js_date::{js_date_parse, js_date_to_iso};
use paseo_core_protocol::launch_wrap::apply_launch_wrap;
use paseo_core_protocol::lifecycle_reasons::normalize_client_restart_rpc_reason;
use paseo_core_protocol::listen::get_main_listen_address;
use paseo_core_protocol::paseo_tool_policy::{
    is_paseo_tool_enabled, is_paseo_tool_policy_enabled, resolve_paseo_tool_policy,
};
use paseo_core_protocol::plugin_session_identity::{
    create_plugin_client_id, is_plugin_client_id, parse_plugin_client_id,
};
use paseo_core_protocol::provider_history_timestamps::normalize_provider_replay_timestamp;
use paseo_core_protocol::record_patch::apply_record_patch;
use paseo_core_protocol::relationship_retry::hub_retry_delay;
use paseo_core_protocol::stale_provider_session_error::stale_provider_session_message;
use paseo_core_protocol::system_prompt::{
    compose_agent_system_prompt, compose_system_prompt_parts,
};
use serde_json::{json, Value};

#[test]
fn record_patch_and_plugin_identity() {
    assert_eq!(
        apply_record_patch(&json!({"a": 1, "b": 2}), &json!({"b": null, "c": 3})),
        json!({"a": 1, "c": 3})
    );
    assert_eq!(create_plugin_client_id("p1"), "plugin:p1");
    assert!(is_plugin_client_id("plugin:p1"));
    assert!(!is_plugin_client_id("p1"));
    assert_eq!(parse_plugin_client_id("plugin:p1").as_deref(), Some("p1"));
    assert_eq!(parse_plugin_client_id("p1"), None);
}

#[test]
fn lifecycle_and_message_ids() {
    assert_eq!(
        normalize_client_restart_rpc_reason(None),
        "client_restart_rpc"
    );
    assert_eq!(
        normalize_client_restart_rpc_reason(Some("  custom  ")),
        "custom"
    );
    assert_eq!(
        normalize_client_restart_rpc_reason(Some("   ")),
        "client_restart_rpc"
    );
    assert_eq!(
        normalize_client_message_id(Some("  id-1  ")).as_deref(),
        Some("id-1")
    );
    assert_eq!(normalize_client_message_id(Some("   ")), None);
    assert_eq!(normalize_client_message_id(None), None);
    assert_eq!(resolve_client_message_id(Some("id-1"), "gen"), "id-1");
    assert_eq!(resolve_client_message_id(None, "gen"), "gen");
}

#[test]
fn retry_delays() {
    assert_eq!(hub_retry_delay(0.0, 0.0), 375);
    assert_eq!(hub_retry_delay(0.0, 0.5), 500);
    assert_eq!(hub_retry_delay(0.0, 1.0), 625);
    assert_eq!(hub_retry_delay(1.0, 0.5), 1000);
    assert_eq!(hub_retry_delay(6.0, 0.5), 30000);
    assert_eq!(hub_retry_delay(20.0, 0.5), 30000);
}

#[test]
fn provider_timestamps() {
    assert_eq!(
        normalize_provider_replay_timestamp(&json!(" 2026-05-01T10:00:00.000Z ")).as_deref(),
        Some("2026-05-01T10:00:00.000Z")
    );
    assert_eq!(
        normalize_provider_replay_timestamp(&json!(1_778_762_475)).as_deref(),
        Some("2026-05-14T12:41:15.000Z")
    );
    assert_eq!(
        normalize_provider_replay_timestamp(&json!(1_778_762_475_873i64)).as_deref(),
        Some("2026-05-14T12:41:15.873Z")
    );
    assert_eq!(
        normalize_provider_replay_timestamp(&json!("not a timestamp")),
        None
    );
    assert_eq!(normalize_provider_replay_timestamp(&Value::Null), None);
}

#[test]
fn listen_audio_launch_prompt() {
    assert_eq!(
        get_main_listen_address(" 127.0.0.1:6767,10.0.0.1:6767 "),
        "127.0.0.1:6767"
    );
    assert_eq!(
        get_main_listen_address("/tmp/paseo.sock,other"),
        "/tmp/paseo.sock,other"
    );
    assert_eq!(get_main_listen_address("~/.paseo.sock"), "~/.paseo.sock");
    assert_eq!(
        get_main_listen_address(r"\\.\pipe\paseo"),
        r"\\.\pipe\paseo"
    );
    assert_eq!(
        get_main_listen_address("unix:///tmp/a.sock"),
        "unix:///tmp/a.sock"
    );

    assert_eq!(infer_audio_extension(None), "webm");
    assert_eq!(infer_audio_extension(Some("audio/WEBM")), "webm");
    assert_eq!(infer_audio_extension(Some("audio/ogg")), "ogg");
    assert_eq!(infer_audio_extension(Some("audio/x-aac")), "m4a");
    assert_eq!(infer_audio_extension(Some("audio/mp4")), "mp4");
    assert_eq!(infer_audio_extension(Some("video/flac")), "flac");
    assert_eq!(
        sanitize_for_filename(Some("a b/c.txt"), "fallback"),
        "a_b_c_txt"
    );
    assert_eq!(sanitize_for_filename(None, "fallback"), "fallback");
    assert_eq!(sanitize_for_filename(Some(""), "fallback"), "fallback");

    let (command, args) = apply_launch_wrap("node", &["a.js".to_string()], None);
    assert_eq!(
        (command, args),
        ("node".to_string(), vec!["a.js".to_string()])
    );
    let (command, args) = apply_launch_wrap(
        "node",
        &["a.js".to_string()],
        Some(&["env".to_string(), "X=1".to_string()]),
    );
    assert_eq!(
        (command, args),
        (
            "env".to_string(),
            vec!["X=1".to_string(), "node".to_string(), "a.js".to_string()]
        )
    );

    assert_eq!(
        compose_system_prompt_parts(&[Some(" a "), None, Some(""), Some("b")]).as_deref(),
        Some("a\n\nb")
    );
    assert_eq!(compose_system_prompt_parts(&[None, Some("  ")]), None);
    assert_eq!(
        compose_agent_system_prompt(&json!({
            "systemPrompt": " base ",
            "daemonAppendSystemPrompt": " append ",
            "pluginAppendSystemPrompt": [" one ", null, "two"]
        }))
        .as_deref(),
        Some("base\n\nappend\n\none\n\ntwo")
    );
}

#[test]
fn tool_policy_and_archive() {
    let policy = json!({"enabled": true, "disabledTools": ["list_agents"]});
    assert!(is_paseo_tool_policy_enabled(Some(&policy)));
    assert!(!is_paseo_tool_enabled(Some(&policy), "list_agents"));
    assert!(is_paseo_tool_enabled(Some(&policy), "create_agent"));
    assert!(!is_paseo_tool_enabled(
        Some(&json!({"enabled": false})),
        "speak"
    ));
    assert!(is_paseo_tool_enabled(None, "list_agents"));
    let settings = json!({
        "claude": {"paseoTools": {"enabled": false}},
        "custom-claude": {"paseoTools": policy}
    });
    assert_eq!(
        resolve_paseo_tool_policy("custom-claude", Some(&settings)),
        Some(&policy)
    );
    assert_eq!(resolve_paseo_tool_policy("other", Some(&settings)), None);

    let record = json!({
        "id": "agent-1",
        "updatedAt": "2025-01-02T00:00:00.000Z",
        "lastStatus": "running",
        "requiresAttention": true,
        "attentionReason": "finished",
        "attentionTimestamp": "2025-01-02T12:00:00.000Z"
    });
    let archived = build_archived_agent_record(
        &record,
        "2025-01-03T00:00:00.000Z",
        "2025-01-03T00:00:00.000Z",
    );
    assert_eq!(archived["lastStatus"], json!("idle"));
    assert_eq!(archived["updatedAt"], json!("2025-01-03T00:00:00.000Z"));
    assert_eq!(archived["requiresAttention"], json!(false));
    assert_eq!(archived["attentionReason"], Value::Null);
    let later = json!({
        "id": "agent-1",
        "updatedAt": "2025-01-04T00:00:00.000Z",
        "lastStatus": "closed"
    });
    let kept = build_archived_agent_record(
        &later,
        "2025-01-03T00:00:00.000Z",
        "2025-01-03T00:00:00.000Z",
    );
    assert_eq!(kept["updatedAt"], json!("2025-01-04T00:00:00.000Z"));
    assert_eq!(kept["lastStatus"], json!("closed"));
}

#[test]
fn duration_vectors() {
    assert_eq!(parse_duration_ms(&json!(60_000), "duration"), Ok(60_000));
    assert_eq!(parse_duration_ms(&json!(1500.9), "duration"), Ok(1500));
    assert_eq!(parse_duration_ms(&json!("30s"), "duration"), Ok(30_000));
    assert_eq!(
        parse_duration_ms(&json!("14d"), "duration"),
        Ok(14 * 86_400_000)
    );
    assert_eq!(parse_duration_ms(&json!(" 15m "), "duration"), Ok(900_000));
    assert!(parse_duration_ms(&json!(0), "duration").is_err());
    assert!(parse_duration_ms(&json!(-5), "duration").is_err());
    assert!(parse_duration_ms(&json!(""), "duration").is_err());
    assert!(parse_duration_ms(&json!("0s"), "duration").is_err());
    assert!(parse_duration_ms(&json!("1.5h"), "duration").is_err());
    assert!(parse_duration_ms(&json!("999999999999999999d"), "duration").is_err());
    assert_eq!(
        parse_duration_ms(&json!("soon"), "interval").unwrap_err(),
        "interval must be a positive duration like \"30s\", \"15m\", \"2h\", or \"14d\" (got \"soon\")"
    );
}

#[test]
fn git_paths_and_display_model() {
    assert_eq!(
        parse_git_rev_parse_path("/repo \n").as_deref(),
        Some("/repo ")
    );
    assert_eq!(
        parse_git_rev_parse_path(" relative path \r\n").as_deref(),
        Some(" relative path ")
    );
    assert_eq!(parse_git_rev_parse_path(""), None);
    assert_eq!(parse_git_rev_parse_path("\n"), None);
    assert_eq!(parse_git_rev_parse_path("--path-format=absolute\n"), None);
    assert_eq!(parse_git_rev_parse_path("/repo\n/another\n"), None);
    assert_eq!(
        resolve_git_rev_parse_path("/base", "repo \n").as_deref(),
        Some("/base/repo ")
    );
    assert_eq!(
        resolve_git_rev_parse_path("/base", "../repo\n").as_deref(),
        Some("/repo")
    );
    assert_eq!(
        resolve_git_rev_parse_path("/base/sub", "/abs\n").as_deref(),
        Some("/abs")
    );

    assert_eq!(unquote_git_path("plain"), "plain");
    assert_eq!(unquote_git_path(r#""a\tb""#), "a\tb");
    assert_eq!(unquote_git_path(r#""\303\251""#), "é");
    assert_eq!(unquote_git_path(r#""\377""#), "\u{FFFD}");
    assert_eq!(unquote_git_path(r#""a\"b\\c""#), "a\"b\\c");

    assert_eq!(
        resolve_display_model(Some(" claude-opus "), Some("gpt-5")),
        Some("claude-opus".to_string())
    );
    assert_eq!(
        resolve_display_model(Some("  "), Some("gpt-5")),
        Some("gpt-5".to_string())
    );
    assert_eq!(resolve_display_model(None, Some(" Default ")), None);
    assert_eq!(resolve_display_model(None, None), None);

    assert_eq!(
        stale_provider_session_message("s1", None),
        "Provider session s1 is stale after its plugin reloaded"
    );
}

#[test]
fn base64_and_host_route() {
    assert_eq!(array_buffer_to_base64(b"hello"), "aGVsbG8=");
    assert_eq!(array_buffer_to_base64(b""), "");
    assert_eq!(
        base64_to_array_buffer("aGVsbG8=").unwrap(),
        b"hello".to_vec()
    );
    assert_eq!(
        base64_to_array_buffer("aGVsbG8").unwrap(),
        b"hello".to_vec()
    );
    assert_eq!(base64_to_array_buffer("####").unwrap(), vec![0, 0, 0]);
    assert_eq!(base64_to_array_buffer("a===").unwrap(), Vec::<u8>::new());
    assert_eq!(
        base64_to_array_buffer("====").unwrap_err(),
        "Invalid typed array length: -1"
    );
    assert_eq!(base64_to_array_buffer("-_-_").unwrap(), vec![251, 255, 191]);

    let frame = encode_host_route_frame("route-1", b"payload").unwrap();
    assert_eq!(frame[0], 0x30);
    assert_eq!(u16::from_be_bytes([frame[1], frame[2]]), 7);
    let (route_id, payload) = decode_host_route_frame(&frame).unwrap();
    assert_eq!(route_id, "route-1");
    assert_eq!(payload, b"payload".to_vec());
    assert_eq!(decode_host_route_frame(b""), None);
    assert_eq!(decode_host_route_frame(&[0x31, 0, 1, b'x']), None);
    assert_eq!(
        encode_host_route_frame("", b"x").unwrap_err(),
        "Invalid host route ID"
    );
}

#[test]
fn js_date_edges() {
    assert_eq!(
        js_date_to_iso(1_778_762_475_000.0).as_deref(),
        Some("2026-05-14T12:41:15.000Z")
    );
    assert_eq!(
        js_date_to_iso(0.5).as_deref(),
        Some("1970-01-01T00:00:00.000Z")
    );
    assert_eq!(
        js_date_to_iso(-1.9).as_deref(),
        Some("1969-12-31T23:59:59.999Z")
    );
    assert_eq!(js_date_to_iso(8_640_000_000_000_001.0), None);
    assert_eq!(
        js_date_parse("2026-02-30").map(|ms| js_date_to_iso(ms as f64).unwrap()),
        Some("2026-03-02T00:00:00.000Z".to_string())
    );
    assert_eq!(
        js_date_parse("2026-01-01T24:00:00.000Z").map(|ms| js_date_to_iso(ms as f64).unwrap()),
        Some("2026-01-02T00:00:00.000Z".to_string())
    );
    assert_eq!(
        js_date_parse("2026-01-01T10:00:00+07:00").map(|ms| js_date_to_iso(ms as f64).unwrap()),
        Some("2026-01-01T03:00:00.000Z".to_string())
    );
    assert_eq!(js_date_parse("2026-13-01"), None);
    assert_eq!(js_date_parse("2026-1-1T1:0:0Z"), None);
    assert_eq!(js_date_parse("not a timestamp"), None);
}
