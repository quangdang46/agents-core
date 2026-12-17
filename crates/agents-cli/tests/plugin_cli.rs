//! Plugin CLI parity subset: settings persist across processes
//! (echo-python fixture), usage reports empty without sources.

use std::process::Command;

fn run(home: &std::path::Path, args: &[&str]) -> (bool, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home)
        .args(args)
        .output()
        .unwrap();
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
    )
}

#[test]
fn plugin_cli_settings_round_trip_and_usage_reports() {
    let base = std::env::temp_dir().join(format!("agents-cli-plugin-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let home = base.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let plugin_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugin-examples/echo-python")
        .canonicalize()
        .unwrap();
    std::fs::write(
        home.join("config.json"),
        serde_json::json!({
            "version": 1,
            "pluginsEnabled": true,
            "plugins": {
                "echo-python": {
                    "source": "directory",
                    "path": plugin_dir,
                    "enabled": true,
                    "permissions": ["workspace.read"]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let (ok, out) = run(
        &home,
        &[
            "plugin",
            "settings",
            "set",
            "echo-python",
            "{\"theme\":\"dark\"}",
        ],
    );
    assert!(ok, "{out}");
    let (ok, out) = run(&home, &["plugin", "settings", "get", "echo-python"]);
    assert!(ok, "{out}");
    let value: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["theme"], "dark");

    let (ok, out) = run(&home, &["plugin", "usage", "reports"]);
    assert!(ok, "{out}");
    let value: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["reports"], serde_json::json!([]));

    // Unknown contribution is an explicit error, not empty success.
    let (ok, _) = run(
        &home,
        &["plugin", "provider", "status", "echo-python", "nope"],
    );
    assert!(!ok);

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn plugin_init_then_validate_round_trip() {
    let base = std::env::temp_dir().join(format!("agents-cli-plugin-init-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let home = base.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let dir = base.join("my-plugin");
    // No config.json / pluginsEnabled needed for init+validate.
    let (ok, out) = run(&home, &["plugin", "init", dir.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(dir.join("agents-plugin.json").is_file());
    assert!(dir.join("plugin.py").is_file());
    // plugin.ping is reserved/not sent: the scaffold has no handler.
    let scaffold = std::fs::read_to_string(dir.join("plugin.py")).unwrap();
    assert!(!scaffold.contains("plugin.ping"), "{scaffold}");
    // Second init refuses to overwrite.
    let (ok, _) = run(&home, &["plugin", "init", dir.to_str().unwrap()]);
    assert!(!ok);
    let (ok, out) = run(
        &home,
        &["--json", "plugin", "validate", dir.to_str().unwrap()],
    );
    assert!(ok, "{out}");
    let value: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["id"], "my-plugin");
    assert_eq!(
        value["configSnippet"]["plugins"]["my-plugin"]["source"],
        "directory"
    );
    // Grant-all warning: omitting config permissions grants the manifest.
    assert!(
        value["warnings"]
            .to_string()
            .contains("omitting 'permissions'"),
        "{}",
        value["warnings"]
    );
    // Broken manifest fails validate.
    std::fs::write(dir.join("agents-plugin.json"), "{\"id\":\"Bad Id\"}").unwrap();
    let (ok, _) = run(&home, &["plugin", "validate", dir.to_str().unwrap()]);
    assert!(!ok);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn plugin_validate_catches_missing_script_and_warns_unknown_keys() {
    let base = std::env::temp_dir().join(format!("agents-cli-plugin-val-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let home = base.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let dir = base.join("p");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("agents-plugin.json"), r#"{"id":"p","command":["python3","missing.py"],"permisions":[],"media":["https://example.com/x.png"]}"#).unwrap();
    let (ok, _) = run(&home, &["plugin", "validate", dir.to_str().unwrap()]);
    assert!(!ok, "missing script must fail validate");
    std::fs::write(dir.join("missing.py"), "# ok\n").unwrap();
    let (ok, out) = run(
        &home,
        &["--json", "plugin", "validate", dir.to_str().unwrap()],
    );
    assert!(ok, "{out}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    let w = v["warnings"].to_string();
    assert!(w.contains("unknown manifest key"), "{w}");
    assert!(!w.contains("https://"), "https media must not warn: {w}");
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn plugin_tunnel_open_label_slug_and_port_range_parse() {
    let base =
        std::env::temp_dir().join(format!("agents-cli-plugin-tunnel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let home = base.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let run_full = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(&home)
            .args(args)
            .output()
            .unwrap();
        (
            output.status.success(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    };

    // --label/--slug exist on tunnel open.
    let (ok, out, err) = run_full(&["plugin", "tunnel", "open", "--help"]);
    assert!(ok, "{out} {err}");
    assert!(out.contains("--label"), "{out}");
    assert!(out.contains("--slug"), "{out}");

    // --port outside 1..=65535 is refused at parse time (clap
    // range), before any daemon call.
    for port in ["0", "65536"] {
        let (ok, out, err) = run_full(&[
            "plugin",
            "tunnel",
            "open",
            "tunnel-ssh",
            "ssh",
            "--id",
            "web",
            "--port",
            port,
        ]);
        assert!(!ok, "port {port} accepted: {out}");
        assert!(
            err.contains("65535") || out.contains("65535"),
            "port {port} error must name the range: {out} {err}"
        );
    }

    // A valid open with --label/--slug parses (it then fails on
    // the missing daemon in this scratch home, which is a
    // runtime error, not a clap usage error).
    let (_ok, out, err) = run_full(&[
        "plugin",
        "tunnel",
        "open",
        "tunnel-ssh",
        "ssh",
        "--id",
        "web",
        "--port",
        "3000",
        "--label",
        "Web dev",
        "--slug",
        "web",
    ]);
    assert!(
        !err.contains("unexpected argument") && !out.contains("unexpected argument"),
        "{out} {err}"
    );

    let _ = std::fs::remove_dir_all(&base);
}

/// The generated scaffold handles malformed frames like
/// echo-python: non-JSON, non-object, and wrong-typed params
/// are skipped/errored, notifications (no `id`) and reply
/// frames (no `method`) are never answered, unknown
/// tool/method errors carry the request id, and a later
/// well-formed request still gets its reply.
#[test]
fn plugin_init_scaffold_survives_malformed_frames() {
    use std::io::Write;
    let base = std::env::temp_dir().join(format!(
        "agents-cli-plugin-init-malformed-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base);
    let home = base.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let dir = base.join("my-plugin");
    let (ok, out) = run(&home, &["plugin", "init", dir.to_str().unwrap()]);
    assert!(ok, "{out}");

    let mut child = Command::new("python3")
        .arg(dir.join("plugin.py"))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let input = concat!(
        "not json\n",
        "[1, 2]\n",
        "\"a string\"\n",
        "42\n",
        "\n",
        // Reply frame (no method): ignored, never answered.
        "{\"jsonrpc\": \"2.0\", \"id\": 99, \"result\": {\"status\": \"sent\"}}\n",
        // Notifications: handled, never answered -- including
        // an unknown tool and an unknown method.
        "{\"jsonrpc\": \"2.0\", \"method\": \"initialize\", \"params\": {}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"plugin.tool.call\", ",
        "\"params\": {\"name\": \"echo\", \"arguments\": {\"a\": 1}}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"plugin.tool.call\", ",
        "\"params\": {\"name\": \"nope\", \"arguments\": {}}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"plugin.hook.invoke\", ",
        "\"params\": {\"name\": \"agent.state\", \"payload\": {}}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"bogus\"}\n",
        // Id-carrying requests are answered, in order.
        "{\"jsonrpc\": \"2.0\", \"id\": 1, \"method\": \"initialize\", \"params\": {}}\n",
        "{\"jsonrpc\": \"2.0\", \"id\": 2, \"method\": \"plugin.tool.call\", ",
        "\"params\": \"oops\"}\n",
        "{\"jsonrpc\": \"2.0\", \"id\": 3, \"method\": \"plugin.tool.call\", ",
        "\"params\": {\"name\": \"nope\", \"arguments\": {}}}\n",
        "{\"jsonrpc\": \"2.0\", \"id\": 4, \"method\": \"bogus\", \"params\": {}}\n",
        "{\"jsonrpc\": \"2.0\", \"id\": 5, \"method\": \"plugin.tool.call\", ",
        "\"params\": {\"name\": \"echo\", \"arguments\": {\"hi\": true}}}\n",
        "{\"jsonrpc\": \"2.0\", \"method\": \"shutdown\"}\n",
    );
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "scaffold exited {:?}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let replies: Vec<serde_json::Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let ids: Vec<serde_json::Value> = replies.iter().map(|r| r["id"].clone()).collect();
    assert_eq!(
        ids,
        vec![
            serde_json::json!(1),
            serde_json::json!(2),
            serde_json::json!(3),
            serde_json::json!(4),
            serde_json::json!(5)
        ],
        "{replies:?}"
    );
    assert_eq!(replies[0]["result"]["tools"][0]["name"], "echo");
    assert_eq!(
        replies[0]["result"]["tools"][0]["inputSchema"],
        serde_json::json!({"type": "object"})
    );
    assert_eq!(replies[1]["error"]["code"], -32602, "wrong-typed params");
    assert_eq!(replies[2]["error"]["code"], -32601, "unknown tool");
    assert_eq!(replies[3]["error"]["code"], -32601, "unknown method");
    assert_eq!(replies[4]["result"], serde_json::json!({"hi": true}));

    let _ = std::fs::remove_dir_all(&base);
}

/// A local plugin failure carries the routed code under
/// `--json`: `plugin_error` at exit 1, not the generic
/// `error` the local path used to flatten to.
#[test]
fn plugin_cli_local_failure_json_code_is_plugin_error() {
    let base = std::env::temp_dir().join(format!(
        "agents-cli-plugin-json-code-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base);
    let home = base.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let plugin_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugin-examples/echo-python")
        .canonicalize()
        .unwrap();
    std::fs::write(
        home.join("config.json"),
        serde_json::json!({
            "version": 1,
            "pluginsEnabled": true,
            "plugins": {
                "echo-python": {
                    "source": "directory",
                    "path": plugin_dir,
                    "enabled": true,
                    "permissions": ["workspace.read"]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .args([
            "--json",
            "plugin",
            "provider",
            "status",
            "echo-python",
            "nope",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(doc["code"], "plugin_error", "{doc}");
    assert!(
        doc["error"].as_str().unwrap().starts_with("plugin_error: "),
        "{doc}"
    );

    let _ = std::fs::remove_dir_all(&base);
}
