//! Shared newline-delimited JSON-RPC 2.0 transport over a child process's
//! stdio.
//!
//! One framing, three protocols: ACP (`acp.rs`, numeric ids), the Codex
//! AppServer (`codex.rs`, numeric ids) and the Muse Session Protocol
//! (`msp.rs`, string ids). A request carries an `id` and awaits its
//! `result`/`error`; a server request or notification (a `method` with or
//! without `id`) is forwarded to the session's incoming channel. When the
//! child exits, every pending request fails so no caller hangs.

use agents_core::{AgentsError, Result};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot};

/// One incoming server-side message that is not a response to our request.
#[derive(Debug, Clone)]
pub enum JsonRpcIncoming {
    Notification {
        method: String,
        params: Value,
    },
    Request {
        id: Value,
        method: String,
        params: Value,
    },
}

/// Newline-delimited JSON-RPC transport over a child process's stdio.
pub struct JsonRpcTransport {
    label: String,
    stdin: tokio::sync::Mutex<ChildStdin>,
    next_id: AtomicU64,
    pending: Mutex<HashMap<Value, oneshot::Sender<std::result::Result<Value, Value>>>>,
    incoming_tx: mpsc::UnboundedSender<JsonRpcIncoming>,
    _child: Mutex<Option<Child>>,
}

impl JsonRpcTransport {
    /// Spawn the child process and start the reader task.
    pub async fn spawn(
        binary: &PathBuf,
        args: &[String],
        cwd: &str,
        label: &str,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<JsonRpcIncoming>)> {
        Self::spawn_with_env(binary, args, cwd, label, &std::collections::HashMap::new()).await
    }

    pub async fn spawn_with_env(
        binary: &PathBuf,
        args: &[String],
        cwd: &str,
        label: &str,
        extra_env: &std::collections::HashMap<String, String>,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<JsonRpcIncoming>)> {
        let mut child = crate::process::spawn_retrying_etxtbsy(|| {
            let mut cmd = Command::new(binary);
            cmd.args(args)
                .current_dir(cwd)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
            crate::process::strip_child_secret_env(&mut cmd);
            for (key, value) in extra_env {
                cmd.env(key, value);
            }
            crate::process::configure_provider_child(&mut cmd);
            cmd
        })
        .await
        .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
        crate::process::drain_child_stderr(&mut child);
        let stdin = child.stdin.take().ok_or_else(|| {
            AgentsError::provider(binary.to_string_lossy(), "no stdin on child process")
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            AgentsError::provider(binary.to_string_lossy(), "no stdout on child process")
        })?;
        let (incoming_tx, incoming_rx) = mpsc::unbounded_channel();
        let transport = Arc::new(JsonRpcTransport {
            label: label.to_string(),
            stdin: tokio::sync::Mutex::new(stdin),
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            incoming_tx: incoming_tx.clone(),
            _child: Mutex::new(Some(child)),
        });
        let reader = transport.clone();
        tokio::spawn(async move {
            let mut reader_io = BufReader::new(stdout);
            loop {
                match agents_core::line_reader::read_line_bounded(
                    &mut reader_io,
                    agents_core::line_reader::MAX_STDIO_LINE_BYTES,
                )
                .await
                {
                    Ok(agents_core::line_reader::BoundedLine::Line(line)) => {
                        if line.trim().is_empty() {
                            continue;
                        }
                        reader.handle_line(&line);
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        // Oversized line: kill the child rather
                        // than buffering without bound; pending
                        // requests fail below as on EOF.
                        if let Some(child) = reader._child.lock().unwrap().as_mut() {
                            crate::process::kill_child_group(child);
                        }
                        break;
                    }
                    _ => break, // EOF or error: process ended
                }
            }
            // Wake up every pending request with an error.
            let mut pending = reader.pending.lock().unwrap();
            for (_, tx) in pending.drain() {
                let _ = tx.send(Err(Value::String(format!(
                    "{} process ended",
                    reader.label
                ))));
            }
        });
        Ok((transport, incoming_rx))
    }

    /// Kill the child process group (session close). Pending
    /// requests fail via the reader task's EOF path.
    pub fn kill_child(&self) {
        if let Some(child) = self._child.lock().unwrap().as_mut() {
            crate::process::kill_child_group(child);
        }
    }

    fn handle_line(&self, line: &str) {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return;
        };
        // Response to one of our requests: has `id` and (`result`|`error`).
        if let Some(id) = value.get("id") {
            if value.get("result").is_some() || value.get("error").is_some() {
                let tx = self.pending.lock().unwrap().remove(id);
                if let Some(tx) = tx {
                    let out = match value.get("result") {
                        Some(result) => Ok(result.clone()),
                        // Keep the whole error object: callers like MSP
                        // classify retries from `error.data.kind`.
                        None => Err(value.get("error").cloned().unwrap_or(Value::Null)),
                    };
                    let _ = tx.send(out);
                    return;
                }
            }
        }
        // Server request (has id + method) or notification (method only).
        if let Some(method) = value.get("method").and_then(|m| m.as_str()) {
            let params = value.get("params").cloned().unwrap_or(Value::Null);
            let incoming = match value.get("id") {
                Some(id) => JsonRpcIncoming::Request {
                    id: id.clone(),
                    method: method.to_string(),
                    params,
                },
                None => JsonRpcIncoming::Notification {
                    method: method.to_string(),
                    params,
                },
            };
            let _ = self.incoming_tx.send(incoming);
        }
    }

    /// Send a request with a fresh numeric id and await its result.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let id = Value::from(self.next_id.fetch_add(1, Ordering::SeqCst));
        self.request_with_id(id, method, params).await
    }

    /// Send a request and await its result, returning the raw JSON-RPC
    /// error object (not just its message) on failure.
    pub async fn request_raw(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, Value> {
        let id = Value::from(self.next_id.fetch_add(1, Ordering::SeqCst));
        self.request_with_id_raw(id, method, params).await
    }

    /// Send a request with a caller-chosen id (MSP uses string ids) and
    /// await its result.
    pub async fn request_with_id(&self, id: Value, method: &str, params: Value) -> Result<Value> {
        self.request_with_id_raw(id, method, params)
            .await
            .map_err(|e| AgentsError::provider(&self.label, json_rpc_error_message(&e)))
    }

    /// `request_with_id` with the raw error object preserved.
    pub async fn request_with_id_raw(
        &self,
        id: Value,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, Value> {
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id.clone(), tx);
        let message = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        self.send_line(&message)
            .await
            .map_err(|e| Value::String(format!("send failed: {e}")))?;
        rx.await
            .map_err(|_| Value::String("JSON-RPC request canceled".to_string()))?
    }

    /// Answer a server request.
    pub async fn respond(&self, id: &Value, result: Value) -> Result<()> {
        let message = json!({ "jsonrpc": "2.0", "id": id, "result": result });
        self.send_line(&message).await
    }

    /// Answer a server request with an error.
    pub async fn respond_error(&self, id: &Value, code: i64, message: &str) -> Result<()> {
        let message = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message },
        });
        self.send_line(&message).await
    }

    /// Fire-and-forget notification.
    pub async fn notify(&self, method: &str, params: Value) -> Result<()> {
        let message = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        self.send_line(&message).await
    }

    async fn send_line(&self, message: &Value) -> Result<()> {
        let mut line = serde_json::to_string(message).map_err(AgentsError::Serde)?;
        line.push('\n');
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| AgentsError::provider(&self.label, e.to_string()))?;
        stdin
            .flush()
            .await
            .map_err(|e| AgentsError::provider(&self.label, e.to_string()))?;
        Ok(())
    }
}

/// Human-readable message for a raw JSON-RPC error object.
pub fn json_rpc_error_message(error: &Value) -> String {
    error
        .get("message")
        .and_then(|m| m.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| {
            if let Some(text) = error.as_str() {
                text.to_string()
            } else {
                "JSON-RPC error".to_string()
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A mock JSON-RPC server in shell: answers `initialize` and `echo`,
    /// then emits one notification. Ids are extracted with grep so the
    /// client can match responses.
    const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"ok\":true}}"
      ;;
    *'"method":"echo"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"echoed\":true}}"
      printf '%s\n' '{"jsonrpc":"2.0","method":"ping","params":{"n":1}}'
      ;;
  esac
done
"#;

    #[tokio::test]
    async fn request_response_and_notification_round_trip() {
        let dir = std::env::temp_dir().join(format!("agents-jsonrpc-mock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock.sh", MOCK_SCRIPT);

        let (transport, mut incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "mock")
            .await
            .unwrap();
        let result = transport.request("initialize", json!({})).await.unwrap();
        assert_eq!(result, json!({"ok": true}));
        let result = transport.request("echo", json!({"x": 1})).await.unwrap();
        assert_eq!(result, json!({"echoed": true}));
        match incoming.recv().await.unwrap() {
            JsonRpcIncoming::Notification { method, params } => {
                assert_eq!(method, "ping");
                assert_eq!(params, json!({"n": 1}));
            }
            other => panic!("unexpected incoming: {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
