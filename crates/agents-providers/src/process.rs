//! Process plumbing shared by CLI-based providers.
//!
//! Port of the spawn helpers in `packages/process` and the provider
//! launch-config logic in
//! `packages/server/src/server/agent/provider-launch-config.ts`:
//! resolve the provider binary, build the launch command/environment,
//! and stream a child process's stdout as lines.

use agents_core::AgentsError;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::process::Command;

/// Find a binary on `PATH` (no shell involved).
pub fn find_binary(name: &str) -> Option<PathBuf> {
    if Path::new(name).exists() {
        return Some(PathBuf::from(name));
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() && is_executable(&candidate) {
            return Some(candidate);
        }
        // Windows PATHEXT handling is out of scope for v1; the binary is
        // usually found via the extensionless name on Unix.
        #[cfg(windows)]
        for ext in ["exe", "cmd", "bat"] {
            let candidate = dir.join(format!("{name}.{ext}"));
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .map(|m| m.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.is_file()
}

/// Build the launch environment for a provider process: the host env plus
/// the provider's configured overrides. Provider auth stays the provider's
/// own business — the core never injects API keys.
pub fn launch_env(extra: &HashMap<String, String>) -> HashMap<String, String> {
    let mut env: HashMap<String, String> = std::env::vars().collect();
    // Daemon/operator secrets are not inherited; an explicitly
    // configured provider env entry below still wins.
    agents_core::strip_secret_env(&mut env);
    env.extend(extra.iter().map(|(k, v)| (k.clone(), v.clone())));
    env
}

/// Strip inherited secret keys from a provider child command.
pub fn strip_child_secret_env(cmd: &mut Command) {
    for key in agents_core::SECRET_ENV_KEYS {
        cmd.env_remove(key);
    }
}

/// Spawn, retrying briefly on ETXTBSY ("Text file busy", os error 26).
/// A just-written executable (provider update, test mock) can be held
/// open for writing by an inherited fd in a sibling process; the file
/// becomes exec-able once that fd closes. Bounded: 50 x 10ms.
pub async fn spawn_retrying_etxtbsy(
    mut build: impl FnMut() -> Command,
) -> std::io::Result<tokio::process::Child> {
    let mut attempt = 0;
    loop {
        match build().spawn() {
            Ok(child) => return Ok(child),
            Err(e) if e.raw_os_error() == Some(26) && attempt < 50 => {
                attempt += 1;
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Spawn a provider CLI in one-shot mode, piping the prompt on stdin and
/// streaming stdout lines to `on_line`. Returns the process exit status.
pub async fn run_one_shot(
    binary: &Path,
    args: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    prompt: &str,
    mut on_line: impl FnMut(String),
) -> Result<std::process::ExitStatus, AgentsError> {
    let mut child = spawn_retrying_etxtbsy(|| {
        let mut cmd = Command::new(binary);
        cmd.args(args)
            .current_dir(cwd)
            .envs(env)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        cmd
    })
    .await
    .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    if let Some(mut stdin) = child.stdin.take() {
        use tokio::io::AsyncWriteExt as _;
        let _ = stdin.write_all(prompt.as_bytes()).await;
        let _ = stdin.shutdown().await;
    }
    let stdout = child.stdout.take();
    if let Some(stdout) = stdout {
        use tokio::io::BufReader;
        let mut reader = BufReader::new(stdout);
        loop {
            match agents_core::line_reader::read_line_bounded(
                &mut reader,
                agents_core::line_reader::MAX_STDIO_LINE_BYTES,
            )
            .await
            {
                Ok(agents_core::line_reader::BoundedLine::Line(line)) => on_line(line),
                Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                    let _ = child.kill().await;
                    return Err(AgentsError::provider(
                        binary.to_string_lossy(),
                        "provider stdout line exceeded 100 MiB cap; killed",
                    ));
                }
                _ => break,
            }
        }
    }
    let status = child
        .wait()
        .await
        .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    Ok(status)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_binaries_on_path() {
        assert!(find_binary("sh").is_some() || find_binary("true").is_some());
        assert!(find_binary("definitely-not-a-real-binary-xyz").is_none());
    }

    #[tokio::test]
    async fn one_shot_captures_stdout() {
        let sh = find_binary("sh").expect("sh on PATH");
        let mut lines = Vec::new();
        let status = run_one_shot(
            &sh,
            &["-c".to_string(), "cat".to_string()],
            Path::new("/tmp"),
            &HashMap::new(),
            "hello\n",
            |line| lines.push(line),
        )
        .await
        .unwrap();
        assert!(status.success());
        assert_eq!(lines, vec!["hello"]);
    }
}
