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
