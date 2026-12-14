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
