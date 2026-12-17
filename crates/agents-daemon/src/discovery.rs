//! Daemon listen-address discovery: `<home>/daemon-listen.json`.
//!
//! The daemon may bind a port that appears nowhere in config
//! (`--port 0`, `--host/--port` overrides), so routed CLI
//! commands cannot guess the URL from `daemon.listen`. On bind
//! the daemon records the actually-bound address here (atomic,
//! 0600); on shutdown it removes the file if it still describes
//! this run. Readers must still verify the home flock is held
//! and the pid matches the pid-file record before trusting it —
//! a crashed daemon leaves a stale file behind.

use std::net::SocketAddr;
use std::path::Path;

pub const DISCOVERY_FILENAME: &str = "daemon-listen.json";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonDiscovery {
    pub pid: u32,
    pub listen: SocketAddr,
    pub server_id: String,
}

pub fn write_discovery(home: &Path, listen: SocketAddr, server_id: &str) -> std::io::Result<()> {
    let record = serde_json::json!({
        "version": 1,
        "pid": std::process::id(),
        "startedAt": chrono::Utc::now().to_rfc3339(),
        "listen": listen.to_string(),
        "serverId": server_id,
    });
    agents_fs::atomic_file::write_file_atomic_private(
        &home.join(DISCOVERY_FILENAME),
        format!("{record}\n").as_bytes(),
    )
}

pub fn read_discovery(home: &Path) -> Option<DaemonDiscovery> {
    let text = agents_core::read_to_string_capped(&home.join(DISCOVERY_FILENAME), 4096).ok()?;
    let record: serde_json::Value = serde_json::from_str(&text).ok()?;
    if record.get("version").and_then(|v| v.as_u64()) != Some(1) {
        return None;
    }
    let pid = u32::try_from(record.get("pid")?.as_u64()?).ok()?;
    let listen: SocketAddr = record.get("listen")?.as_str()?.parse().ok()?;
    if listen.port() == 0 {
        return None;
    }
    let server_id = record
        .get("serverId")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    Some(DaemonDiscovery {
        pid,
        listen,
        server_id,
    })
}

/// Remove the discovery file only when it still describes this
/// process, so a successor daemon's record is never deleted.
pub fn remove_discovery_if_own(home: &Path) {
    if let Some(found) = read_discovery(home) {
        if found.pid == std::process::id() {
            let _ = agents_fs::atomic_file::remove_file_durable(&home.join(DISCOVERY_FILENAME));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_roundtrip_and_own_removal() {
        let home = tempfile::tempdir().unwrap();
        let addr: SocketAddr = "127.0.0.1:54321".parse().unwrap();
        write_discovery(home.path(), addr, "srv-1").unwrap();
        let found = read_discovery(home.path()).unwrap();
        assert_eq!(found.pid, std::process::id());
        assert_eq!(found.listen, addr);
        assert_eq!(found.server_id, "srv-1");
        remove_discovery_if_own(home.path());
        assert!(read_discovery(home.path()).is_none());
        // Foreign pid record is left alone.
        std::fs::write(
            home.path().join(DISCOVERY_FILENAME),
            r#"{"version":1,"pid":999999,"listen":"127.0.0.1:1","serverId":"x"}"#,
        )
        .unwrap();
        remove_discovery_if_own(home.path());
        assert!(read_discovery(home.path()).is_some());
        // Bad version / port 0 rejected.
        std::fs::write(
            home.path().join(DISCOVERY_FILENAME),
            r#"{"version":2,"pid":1,"listen":"127.0.0.1:1"}"#,
        )
        .unwrap();
        assert!(read_discovery(home.path()).is_none());
    }
}
