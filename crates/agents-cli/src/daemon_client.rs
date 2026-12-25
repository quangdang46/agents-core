//! One-shot daemon WebSocket client for commands that must act on
//! the *running* daemon's state (plugin logs/restart/tunnel: this
//! process's own plugin manager would be fake parity).
//!
//! Auth is the daemon's per-run local credential
//! (`<home>/local-credential`, owner-equivalent), so the URL is
//! restricted to loopback `ws://` — the credential must never be
//! sent to a remote host.

use agents_core::parse_budget::{ParseBudget, ParseGuard};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;

/// The daemon's settled WebSocket limits (100MiB message and
/// frame). The CLI client must accept everything the daemon may
/// legally send; tungstenite's defaults are smaller.
fn daemon_ws_config() -> tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
    agents_daemon::server::websocket_config()
}

/// Finite-stream update accumulation caps: count and retained
/// bytes. Retained, not serialized: a dense update
/// (`[0,0,…]`, two serialized bytes per element) pins a full
/// `Value` slot per element, so serialized charging let
/// updates far under the 64 MiB budget retain many times it
/// over a long response timeout.
/// Bound a daemon-supplied string before echoing it into a
/// CLI error: a hostile (or broken) daemon frame can carry
/// a near-100 MiB `reason`/`code`/`message`, and copying it
/// whole into the error would pin and print all of it.
/// Truncates on a char boundary with a marker; short
/// strings pass through borrowed.
fn bound_daemon_echo(value: &str, cap: usize) -> std::borrow::Cow<'_, str> {
    if value.len() <= cap {
        return std::borrow::Cow::Borrowed(value);
    }
    let mut end = cap;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    std::borrow::Cow::Owned(format!("{}… (truncated)", &value[..end]))
}

const MAX_UPDATE_FRAMES: usize = 10_000;
const MAX_UPDATE_RETAINED_BYTES: usize = 64 * 1024 * 1024;

/// Cumulative ignored-frame caps for one daemon call, across
/// the hello and response waits: frames this one-shot client
/// does not consume (wrong `requestId`, unknown type, pre-
/// `server_info` noise, Binary/Ping/Pong) were skipped
/// uncounted, so a flooding daemon could burn unbounded CPU
/// and bandwidth until the response deadline — each text
/// frame up to the 100 MiB message cap, parsed in full
/// before being dropped. Text frames charge their parse
/// bytes (the guard's expansion estimate, dense frames
/// included); Binary/Ping/Pong charge payload length. The
/// caps mirror the update accumulation caps: generous for
/// legitimate interleaved noise, finite against a flood.
/// Exceeding either is an error, never a silent skip — the
/// response, if it ever comes, is behind a flood this client
/// will not wade through.
const MAX_IGNORED_FRAMES: usize = 10_000;
const MAX_IGNORED_BYTES: usize = 64 * 1024 * 1024;

/// Running ignored-frame account for one daemon call (see
/// [`MAX_IGNORED_FRAMES`]). Limits are fields so tests can
/// drive the flood paths with small caps against a fake
/// daemon instead of sending 10k frames / 64 MiB.
struct IgnoredFrameBudget {
    frames: usize,
    bytes: usize,
    max_frames: usize,
    max_bytes: usize,
}

impl IgnoredFrameBudget {
    fn new() -> Self {
        Self::with_limits(MAX_IGNORED_FRAMES, MAX_IGNORED_BYTES)
    }

    fn with_limits(max_frames: usize, max_bytes: usize) -> Self {
        Self {
            frames: 0,
            bytes: 0,
            max_frames,
            max_bytes,
        }
    }

    /// Charge one ignored frame of `bytes` charged size.
    /// Exactly at either cap is admitted; past it errors.
    fn charge(&mut self, bytes: usize) -> Result<(), agents_core::AgentsError> {
        self.frames = self.frames.saturating_add(1);
        self.bytes = self.bytes.saturating_add(bytes);
        if self.frames > self.max_frames || self.bytes > self.max_bytes {
            return Err(err(format!(
                "daemon sent too many ignored frames ({} frames / {} bytes; \
                 budget {} frames / {} bytes)",
                self.frames, self.bytes, self.max_frames, self.max_bytes
            )));
        }
        Ok(())
    }
}

/// Charge one `.update` payload against the retained
/// accumulation budget. The walk caps at the remaining
/// budget, so refusing costs a bounded prefix walk. `None`
/// = over budget.
fn charge_update_retained(retained_bytes: usize, update: &Value) -> Option<usize> {
    let remaining = MAX_UPDATE_RETAINED_BYTES.checked_sub(retained_bytes)?;
    let charge = agents_core::retained_len_capped(update, remaining);
    (charge <= remaining).then_some(retained_bytes + charge)
}

/// Parse one daemon text frame under the parse-expansion
/// budget: the 100 MiB message cap alone let a number-dense
/// frame expand into a `Value` tree many times its raw size
/// before any accumulation charge ran. The guard returns
/// with the frame and the caller holds it while the frame
/// (or the payload taken out of it) is processed, so the
/// charge releases when that tree drops — for a terminal
/// payload, at handoff to the one-shot caller, whose single
/// result was already bounded by this admission. Refusal is
/// an error, never a parse-then-check.
fn parse_daemon_frame(
    text: &str,
    budget: &Arc<ParseBudget>,
) -> Result<(Value, ParseGuard), agents_core::AgentsError> {
    let guard = budget
        .try_acquire_json(text.as_bytes())
        .ok_or_else(|| err("daemon frame exceeds the parse budget; refusing to parse it"))?;
    let frame =
        serde_json::from_str(text).map_err(|e| err(format!("daemon sent invalid JSON: {e}")))?;
    Ok((frame, guard))
}

fn err(message: impl Into<String>) -> agents_core::AgentsError {
    agents_core::AgentsError::Other(message.into())
}

/// A daemon wait that exceeded its deadline is the typed
/// `Timeout` (CLI `--json` code `timeout`, exit 124 — the same
/// taxonomy as `wait --timeout-secs`, docs/cli.md), never the
/// generic `Other` bucket (exit 1 / code `error`).
fn timeout_err(operation: impl Into<String>, waited_ms: u64) -> agents_core::AgentsError {
    agents_core::AgentsError::Timeout {
        operation: operation.into(),
        waited_ms,
    }
}

/// Strip the transport `requestId` the daemon echoes inside
/// every RPC payload (`rpc_response`): it is correlation
/// plumbing for this one-shot client, never part of a CLI
/// result shape, so routed `--json` must not leak it where
/// the local path prints no such key. Top level only — a
/// nested `requestId` (e.g. inside a plugin result) is data.
fn strip_request_id(payload: &mut Value) {
    if let Some(obj) = payload.as_object_mut() {
        obj.remove("requestId");
    }
}

/// The loopback-`ws://` check itself, as a bare reason: the
/// two callers wrap it in different taxonomies (explicit
/// flag/env is a usage error, a discovered/config-derived
/// URL refused at connect time is a runtime refusal).
fn check_loopback_ws_url(url: &str) -> Result<(), String> {
    // Backslash/tab/CR/LF are delimiter/stripped characters to
    // WHATWG parsers and can flip which host is authoritative;
    // a daemon URL never needs them (or any whitespace/control).
    if url.chars().any(|c| c.is_control() || c == ' ' || c == '\\') {
        return Err(
            "daemon URL must not contain backslash, whitespace, or control characters".into(),
        );
    }
    let rest = url
        .strip_prefix("ws://")
        .ok_or_else(|| "daemon URL must be ws:// (loopback only)".to_string())?;
    // A fragment is never valid in a WebSocket URL; the
    // handshake would fail generically instead of naming it.
    if rest.contains('#') {
        return Err("daemon URL must not contain a fragment".into());
    }
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    // Userinfo (`ws://127.0.0.1:6767@evil.example`) makes the
    // apparent loopback prefix the credentials and the real host
    // whatever follows the `@` — the local credential would be
    // sent there. The daemon URL never needs userinfo; reject it.
    if authority.contains('@') {
        return Err("daemon URL must not contain userinfo".into());
    }
    // Authority is exactly `host`, `host:port`, `[v6]`, or
    // `[v6]:port`: a malformed port (`:abc`, `:99999`, `:0`,
    // trailing junk) is an invalid URL, not a connect failure.
    let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
        let (host, rest) = v6
            .split_once(']')
            .ok_or_else(|| "daemon URL host is malformed".to_string())?;
        let port = match rest {
            "" => None,
            _ => Some(
                rest.strip_prefix(':')
                    .ok_or_else(|| "daemon URL authority is malformed".to_string())?,
            ),
        };
        (host, port)
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    if let Some(port) = port {
        let valid = !port.is_empty()
            && port.bytes().all(|b| b.is_ascii_digit())
            && port
                .parse::<u32>()
                .is_ok_and(|port| (1..=65535).contains(&port));
        if !valid {
            return Err(format!("daemon URL port must be 1..=65535, got '{port}'"));
        }
    }
    // One loopback predicate (agents-host): `LOCALHOST` and
    // IPv4-mapped `::ffff:127.0.0.1` classify the same here as
    // at the daemon bind/host-link gates.
    if !agents_host::loopback::url_host_is_loopback(url) {
        return Err(format!(
            "refusing to send the local credential to non-loopback daemon host '{host}'"
        ));
    }
    Ok(())
}

/// Validate a discovered/config-derived daemon URL before any
/// credential is read: `ws://` with a loopback host only. A
/// refusal here is a runtime error (exit 1): the operator did
/// not type this URL at the CLI — a non-loopback
/// `daemon.listen` is a legitimate bind the local credential
/// simply must not be sent to.
pub fn validate_loopback_ws_url(url: &str) -> Result<(), agents_core::AgentsError> {
    check_loopback_ws_url(url).map_err(err)
}

/// Validate an explicit `--daemon-url` / `$AGENTS_DAEMON_URL`
/// value at resolution time, for every command: a value the
/// operator typed (or exported) that can never be used is a
/// usage error (`invalid_config`, exit 2), never silently
/// ignored by a local command and never a generic exit 1
/// only once a daemon call happens to need it. The value is
/// not echoed — it may carry userinfo credentials.
pub fn validate_explicit_daemon_url(url: &str) -> Result<(), agents_core::AgentsError> {
    check_loopback_ws_url(url).map_err(|reason| {
        agents_core::AgentsError::InvalidConfig(format!(
            "--daemon-url is invalid (check AGENTS_DAEMON_URL): {reason}; \
             omit it to discover the running daemon"
        ))
    })
}

/// Read the per-run local credential with a hard size cap
/// enforced before the file is slurped into memory: the file is
/// a short token, so anything larger is corrupt or hostile.
fn read_local_credential(home: &Path) -> Result<String, agents_core::AgentsError> {
    const MAX_CREDENTIAL_BYTES: u64 = 4096;
    let credential_path = home.join("local-credential");
    match agents_core::read_to_string_capped(&credential_path, MAX_CREDENTIAL_BYTES) {
        Ok(text) => Ok(text.trim().to_string()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(err(format!(
            "no running daemon for home {} (missing local-credential); start `agents daemon start`",
            home.display()
        ))),
        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
            Err(err("local-credential file is oversized or invalid"))
        }
        Err(e) => Err(err(format!("cannot read local-credential: {e}"))),
    }
}

/// [`call_daemon`] with the `server_info.features` flag the RPC
/// needs and a response deadline in seconds (a queue promote that
/// dispatches synchronously waits for its turn, so 40s is not
/// enough there).
pub async fn call_daemon_gated(
    home: &Path,
    url: &str,
    rpc: &str,
    params: Value,
    feature: &str,
    response_timeout_secs: u64,
) -> Result<Value, agents_core::AgentsError> {
    call_daemon_gated_with_updates(home, url, rpc, params, feature, response_timeout_secs)
        .await
        .map(|(payload, _updates)| payload)
}

/// [`call_daemon_gated`] plus the finite-stream `.update`
/// payloads that arrived before the terminal response
/// (`usage.list_reports`: one update per settled report, then
/// a terminal response carrying only `error: null` — collecting
/// the updates is the whole result).
pub async fn call_daemon_gated_with_updates(
    home: &Path,
    url: &str,
    rpc: &str,
    params: Value,
    feature: &str,
    response_timeout_secs: u64,
) -> Result<(Value, Vec<Value>), agents_core::AgentsError> {
    call_daemon_gated_with_updates_budgeted(
        home,
        url,
        rpc,
        params,
        feature,
        response_timeout_secs,
        IgnoredFrameBudget::new(),
    )
    .await
}

/// [`call_daemon_gated_with_updates`] with an explicit
/// ignored-frame budget (tests drive small caps).
async fn call_daemon_gated_with_updates_budgeted(
    home: &Path,
    url: &str,
    rpc: &str,
    params: Value,
    feature: &str,
    response_timeout_secs: u64,
    mut ignored: IgnoredFrameBudget,
) -> Result<(Value, Vec<Value>), agents_core::AgentsError> {
    validate_loopback_ws_url(url)?;
    let token = read_local_credential(home)?;
    let (mut ws, _) = tokio::time::timeout(
        Duration::from_secs(10),
        // Same 100MiB message/frame contract as the daemon and
        // host-link: tungstenite's defaults (64MiB/16MiB) kill
        // valid large responses (queue list, plugin logs)
        // mid-frame even though the daemon sent them legally.
        tokio_tungstenite::connect_async_with_config(url, Some(daemon_ws_config()), false),
    )
    .await
    .map_err(|_| timeout_err(format!("connecting to daemon at {url}"), 10_000))?
    .map_err(|e| err(format!("cannot connect to daemon at {url}: {e}")))?;
    ws.send(Message::Text(
        json!({
            "type": "hello",
            "clientId": "agents-cli",
            "clientType": "cli",
            "protocolVersion": 1,
            "capabilities": ["evolvable_hello_rejection", "agent_active_turn_behaviors", "background_agents", "projected_subagent_timeline"],
            "auth": { "kind": "localCredential", "token": token },
        })
        .to_string()
        .into(),
    ))
    .await
    .map_err(|e| err(format!("daemon hello send failed: {e}")))?;
    // Read until server_info (session-wrapped) or rejection.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut hello_frames = 0usize;
    loop {
        hello_frames += 1;
        if hello_frames > 100 {
            return Err(err("daemon sent too many frames before server_info"));
        }
        // Guard held while the frame is inspected; it
        // releases when the frame drops at the loop turn.
        let (frame, parse_guard) = next_frame(
            &mut ws,
            deadline,
            "daemon hello (server_info)",
            10_000,
            &mut ignored,
        )
        .await?;
        if frame["type"] == "hello.rejected" {
            return Err(err(format!(
                "daemon rejected the local credential (stale credential file?): {}",
                bound_daemon_echo(frame["reason"].as_str().unwrap_or("unknown"), 256)
            )));
        }
        if frame["message"]["payload"]["status"] == "server_info" {
            if frame["message"]["payload"]["features"][feature] != json!(true) {
                return Err(err(format!("daemon does not advertise {feature}")));
            }
            break;
        }
        // Neither rejection nor server_info: ignored noise.
        // The 100-frame hello cap above bounds count; this
        // charges its parse bytes cumulatively with the
        // response wait, so 100 near-cap frames cannot burn
        // unbounded parse work before server_info.
        ignored.charge(parse_guard.charged_bytes())?;
    }
    let request_id = format!("cli-{}-{}", std::process::id(), rpc);
    let mut body = params;
    body["type"] = json!(format!("{rpc}.request"));
    body["requestId"] = json!(request_id);
    ws.send(Message::Text(body.to_string().into()))
        .await
        .map_err(|e| err(format!("daemon request send failed: {e}")))?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(response_timeout_secs);
    let mut updates = Vec::new();
    let mut update_bytes = 0usize;
    loop {
        // The request is already sent: a response timeout does
        // not mean the daemon abandoned it. Say so — the outcome
        // is unknown and a blind retry of a mutation could apply
        // it twice.
        // Guard held while the frame is processed below
        // (update charged + retained, or terminal payload
        // taken out); it releases when the frame drops.
        let (mut frame, parse_guard) = next_frame(
            &mut ws,
            deadline,
            &format!(
                "daemon {rpc} response (the daemon may still complete it; \
                 outcome unknown — check state before retrying)"
            ),
            response_timeout_secs.saturating_mul(1000),
            &mut ignored,
        )
        .await?;
        // Take, never clone: cloning the inner message and
        // then its payload pinned the same tree two and
        // three times over before any retained charge ran.
        let mut inner = if frame["type"] == "session" {
            frame
                .get_mut("message")
                .map(Value::take)
                .unwrap_or(Value::Null)
        } else {
            frame
        };
        if inner["requestId"] != json!(request_id) {
            // Not this call's frame: ignored, charged at its
            // parse bytes against the cumulative budget.
            ignored.charge(parse_guard.charged_bytes())?;
            continue;
        }
        if inner["type"] == "rpc_error" {
            return Err(err(format!(
                "{}: {}",
                bound_daemon_echo(inner["error"]["code"].as_str().unwrap_or("rpc_error"), 256),
                bound_daemon_echo(inner["error"]["message"].as_str().unwrap_or(""), 4096)
            )));
        }
        if inner["type"] == format!("{rpc}.update") {
            let mut update = inner
                .get_mut("payload")
                .map(Value::take)
                .unwrap_or(Value::Null);
            strip_request_id(&mut update);
            // Bound accumulation by retained size: a flooding
            // daemon must not OOM the CLI over a long response
            // timeout, dense updates included.
            let charged = charge_update_retained(update_bytes, &update);
            if updates.len() >= MAX_UPDATE_FRAMES || charged.is_none() {
                return Err(err("daemon sent too many update frames"));
            }
            update_bytes = charged.unwrap();
            updates.push(update);
            continue;
        }
        if inner["type"] == format!("{rpc}.response") {
            let mut payload = inner
                .get_mut("payload")
                .map(Value::take)
                .unwrap_or(Value::Null);
            strip_request_id(&mut payload);
            return Ok((payload, updates));
        }
        // This call's requestId but a type it does not
        // consume: ignored, charged like a wrong-id frame.
        ignored.charge(parse_guard.charged_bytes())?;
    }
}

/// Next text frame, parsed under the shared parse budget
/// (see [`parse_daemon_frame`]); the guard travels with the
/// frame to the caller. Non-text frames are ignored here,
/// so they charge the caller's cumulative ignored-frame
/// budget at payload length before being skipped (Ping is
/// still answered with Pong).
async fn next_frame(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    deadline: tokio::time::Instant,
    operation: &str,
    waited_ms: u64,
    ignored: &mut IgnoredFrameBudget,
) -> Result<(Value, ParseGuard), agents_core::AgentsError> {
    loop {
        let message = tokio::time::timeout_at(deadline, ws.next())
            .await
            .map_err(|_| timeout_err(operation.to_string(), waited_ms))?
            .ok_or_else(|| err("daemon closed the connection"))?
            .map_err(|e| err(format!("daemon connection error: {e}")))?;
        match message {
            Message::Text(text) => {
                return parse_daemon_frame(
                    &text,
                    &agents_core::parse_budget::shared_parse_budget(),
                );
            }
            Message::Ping(payload) => {
                ignored.charge(payload.len())?;
                let _ = ws.send(Message::Pong(payload)).await;
            }
            Message::Close(_) => return Err(err("daemon closed the connection")),
            Message::Binary(payload) | Message::Pong(payload) => {
                ignored.charge(payload.len())?;
            }
            Message::Frame(frame) => {
                ignored.charge(frame.payload().len())?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daemon_echo_bound_truncates_hostile_strings() {
        assert_eq!(bound_daemon_echo("short", 256), "short");
        let hostile = "x".repeat(100_000);
        let bounded = bound_daemon_echo(&hostile, 256);
        assert!(bounded.len() < 300, "{}", bounded.len());
        assert!(bounded.ends_with("… (truncated)"));
        // Char boundary: multi-byte chars never split.
        let hostile = "é".repeat(100_000);
        let bounded = bound_daemon_echo(&hostile, 255);
        assert!(bounded.starts_with('é'));
        assert!(bounded.len() < 300);
    }

    #[test]
    fn loopback_url_validation() {
        assert!(validate_loopback_ws_url("ws://127.0.0.1:6767").is_ok());
        assert!(validate_loopback_ws_url("ws://localhost:6767").is_ok());
        assert!(validate_loopback_ws_url("ws://[::1]:6767").is_ok());
        assert!(validate_loopback_ws_url("ws://LOCALHOST:6767").is_ok());
        assert!(validate_loopback_ws_url("ws://[::ffff:127.0.0.1]:6767").is_ok());
        assert!(validate_loopback_ws_url("ws://[::ffff:192.168.1.5]:6767").is_err());
        assert!(validate_loopback_ws_url("ws://evil.example:6767").is_err());
        assert!(validate_loopback_ws_url("ws://127.0.0.1.evil.example:6767").is_err());
        assert!(validate_loopback_ws_url("wss://127.0.0.1:6767").is_err());
        assert!(validate_loopback_ws_url("http://127.0.0.1:6767").is_err());
    }

    #[test]
    fn loopback_url_rejects_userinfo() {
        // The loopback-looking prefix is userinfo; the real host
        // follows the `@` and would receive the local credential.
        assert!(validate_loopback_ws_url("ws://127.0.0.1:6767@evil.example").is_err());
        assert!(validate_loopback_ws_url("ws://127.0.0.1:6767@evil.example:6767").is_err());
        assert!(validate_loopback_ws_url("ws://user:pass@127.0.0.1:6767").is_err());
        assert!(validate_loopback_ws_url("ws://localhost@evil.example").is_err());
        assert!(validate_loopback_ws_url("ws://[::1]@evil.example").is_err());
        // An `@` in the path is not userinfo.
        assert!(validate_loopback_ws_url("ws://127.0.0.1:6767/@x").is_ok());
        // Backslash/tab/CR/LF delimiter confusion.
        assert!(validate_loopback_ws_url("ws://evil.example\\@127.0.0.1").is_err());
        assert!(validate_loopback_ws_url("ws://127.0.0.1\\@evil.example").is_err());
        assert!(validate_loopback_ws_url("ws://evil.example\t@127.0.0.1").is_err());
        assert!(validate_loopback_ws_url("ws://127.0.0.1\r\n@evil.example").is_err());
    }

    #[test]
    fn explicit_daemon_url_is_usage_error_config_derived_is_runtime() {
        // Every invalid explicit spelling is `invalid_config`
        // / exit 2 at resolution time; the same URL arriving
        // from discovery/config and refused at the connect
        // gate stays the generic runtime refusal (exit 1).
        for url in [
            "http://127.0.0.1:6767",
            "wss://127.0.0.1:6767",
            "ws://192.168.1.5:6767",
            "ws://evil.example:6767",
            "ws://user:pass@127.0.0.1:6767",
            "ws://127.0.0.1:6767@evil.example",
            "ws://127.0.0.1:abc",
            "ws://127.0.0.1:99999",
            "ws://127.0.0.1:0",
            "ws://127.0.0.1:",
            "ws://[::1]junk",
            "ws://[::1]:6767#frag",
            "not-a-url",
            "ws://",
        ] {
            let explicit = validate_explicit_daemon_url(url).unwrap_err();
            assert_eq!(
                crate::error_code_exit(&explicit),
                ("invalid_config".to_string(), 2),
                "{url}: {explicit}"
            );
            assert!(
                explicit.to_string().contains("--daemon-url"),
                "{url}: {explicit}"
            );
            // The typed value is never echoed back (userinfo).
            assert!(!explicit.to_string().contains("pass"), "{explicit}");
            let gate = validate_loopback_ws_url(url).unwrap_err();
            assert_eq!(
                crate::error_code_exit(&gate),
                ("error".to_string(), 1),
                "{url}: {gate}"
            );
        }
        for url in [
            "ws://127.0.0.1:6767",
            "ws://localhost:6767",
            "ws://[::1]:6767",
            "ws://127.0.0.1:6767/path?x=1",
            "ws://127.0.0.1",
        ] {
            assert!(validate_explicit_daemon_url(url).is_ok(), "{url}");
            assert!(validate_loopback_ws_url(url).is_ok(), "{url}");
        }
    }

    #[test]
    fn strip_request_id_top_level_only() {
        let mut payload = json!({
            "requestId": "cli-1-agent.delete",
            "agentId": "a1",
            "result": { "requestId": "plugin-data" },
        });
        strip_request_id(&mut payload);
        assert_eq!(
            payload,
            json!({ "agentId": "a1", "result": { "requestId": "plugin-data" } })
        );
        // Non-object payloads pass through unchanged.
        let mut scalar = json!("requestId");
        strip_request_id(&mut scalar);
        assert_eq!(scalar, json!("requestId"));
        let mut array = json!([{ "requestId": "row" }]);
        strip_request_id(&mut array);
        assert_eq!(array, json!([{ "requestId": "row" }]));
    }

    #[test]
    fn update_accumulation_charges_dense_by_retained_not_serialized() {
        // 10k zeros: ~20 KiB serialized, ~640 KiB retained.
        // With 100 KiB of budget left the update must refuse —
        // serialized charging admitted it.
        let dense = Value::Array(vec![Value::from(0); 10_000]);
        assert!(
            agents_core::serialized_len_capped(&dense, usize::MAX) < 100 * 1024,
            "serialized fits the remaining budget"
        );
        let retained = MAX_UPDATE_RETAINED_BYTES - 100 * 1024;
        assert_eq!(charge_update_retained(retained, &dense), None);
        // String-heavy updates charge near content size and
        // still fit the same remaining budget.
        let text = json!({ "text": "x".repeat(50 * 1024) });
        let charged = charge_update_retained(retained, &text).expect("text update fits");
        assert!(charged > retained + 50 * 1024, "{charged}");
        assert!(charged <= MAX_UPDATE_RETAINED_BYTES, "{charged}");
        // Already over budget refuses without walking.
        assert_eq!(
            charge_update_retained(MAX_UPDATE_RETAINED_BYTES + 1, &json!(0)),
            None
        );
    }

    #[test]
    fn daemon_frame_parse_is_budget_guarded() {
        // Number-dense frame: ~20 KiB raw, ~640 KiB estimated
        // tree. A 256 KiB budget refuses it before parsing —
        // the raw length alone would have admitted it.
        let budget = ParseBudget::new(256 * 1024);
        let dense = format!("[0{}]", ",0".repeat(9_999));
        let err = parse_daemon_frame(&dense, &budget).unwrap_err();
        assert!(err.to_string().contains("parse budget"), "{err}");
        assert_eq!(budget.used_bytes(), 0, "refusal holds no charge");
        // String-heavy frame of similar raw size charges near
        // raw + content and parses; the guard holds the
        // charge until the caller drops it with the frame.
        let text = format!("{{\"text\":\"{}\"}}", "x".repeat(20 * 1024));
        let (frame, guard) = parse_daemon_frame(&text, &budget).unwrap();
        assert_eq!(frame["text"].as_str().unwrap().len(), 20 * 1024);
        assert!(budget.used_bytes() > text.len(), "guard holds charge");
        assert!(guard.charged_bytes() < 256 * 1024);
        drop(guard);
        drop(frame);
        assert_eq!(budget.used_bytes(), 0, "guard releases on drop");
        // Invalid JSON still errors as invalid, charge released.
        let err = parse_daemon_frame("not json", &budget).unwrap_err();
        assert!(err.to_string().contains("invalid JSON"), "{err}");
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn ws_config_matches_daemon_contract() {
        let config = daemon_ws_config();
        assert_eq!(config.max_message_size, Some(100 * 1024 * 1024));
        assert_eq!(config.max_frame_size, Some(100 * 1024 * 1024));
    }

    #[test]
    fn local_credential_read_is_capped() {
        let home =
            std::env::temp_dir().join(format!("agents-cli-credential-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        let missing = read_local_credential(&home).unwrap_err();
        assert!(
            missing.to_string().contains("missing local-credential"),
            "{missing}"
        );
        std::fs::write(home.join("local-credential"), "  token-123\n").unwrap();
        assert_eq!(read_local_credential(&home).unwrap(), "token-123");
        std::fs::write(home.join("local-credential"), "x".repeat(4097)).unwrap();
        let oversized = read_local_credential(&home).unwrap_err();
        assert!(oversized.to_string().contains("oversized"), "{oversized}");
        std::fs::write(home.join("local-credential"), "x".repeat(4096)).unwrap();
        assert_eq!(read_local_credential(&home).unwrap().len(), 4096);
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn ignored_frame_budget_boundaries() {
        assert_eq!(MAX_IGNORED_FRAMES, 10_000);
        assert_eq!(MAX_IGNORED_BYTES, 64 * 1024 * 1024);
        // Exactly at either cap is admitted; one past errors.
        let mut budget = IgnoredFrameBudget::with_limits(2, 100);
        budget.charge(60).unwrap();
        budget.charge(40).unwrap();
        let err = budget.charge(0).unwrap_err();
        assert!(err.to_string().contains("ignored frames"), "{err}");
        let mut budget = IgnoredFrameBudget::with_limits(10, 100);
        budget.charge(100).unwrap();
        assert!(budget.charge(1).is_err());
    }

    #[derive(Clone, Copy)]
    enum FakeScript {
        /// Ignored noise in both waits, exactly at the frame
        /// cap, then update + response.
        UnderCap,
        /// Wrong-requestId flood past the frame cap.
        OverCount,
        /// One Binary frame past the byte cap.
        OverBytes,
        /// Wrong-requestId dense text: raw under the byte
        /// cap, parse charge over it.
        OverTextBytes,
        /// Ignored text before server_info past the byte cap.
        HelloOverBytes,
    }

    /// Assembled fake daemon: real WebSocket, scripted frames,
    /// the real client path with small ignored-frame caps.
    async fn fake_daemon_call(
        script: FakeScript,
        max_frames: usize,
        max_bytes: usize,
    ) -> Result<(Value, Vec<Value>), agents_core::AgentsError> {
        let home = std::env::temp_dir().join(format!(
            "agents-cli-ignored-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("local-credential"), "token-123").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _hello = ws.next().await; // client hello
            let server_info = json!({
                "type": "session",
                "message": { "type": "status", "payload": {
                    "status": "server_info",
                    "features": { "thing_feature": true },
                }},
            })
            .to_string();
            match script {
                FakeScript::HelloOverBytes => {
                    let noise = json!({ "type": "noise", "pad": "x".repeat(2048) });
                    let _ = ws.send(Message::Text(noise.to_string().into())).await;
                    let _ = ws.send(Message::Text(server_info.into())).await;
                    return;
                }
                FakeScript::UnderCap => {
                    // Hello-wait noise: Binary + unknown text.
                    let _ = ws.send(Message::Binary(vec![1, 2, 3].into())).await;
                    let _ = ws
                        .send(Message::Text(json!({ "type": "noise" }).to_string().into()))
                        .await;
                }
                _ => {}
            }
            let _ = ws.send(Message::Text(server_info.into())).await;
            // Client request (skip any Pong).
            let request_id = loop {
                match ws.next().await {
                    Some(Ok(Message::Text(text))) => {
                        let frame: Value = serde_json::from_str(&text).unwrap();
                        break frame["requestId"].as_str().unwrap().to_string();
                    }
                    Some(Ok(_)) => continue,
                    _ => return,
                }
            };
            let wrong_id = json!({
                "type": "thing.list.response",
                "requestId": "someone-else",
                "payload": {},
            })
            .to_string();
            match script {
                FakeScript::UnderCap => {
                    // Wrong id, unknown type for this id, Ping,
                    // Binary: with the two hello-wait frames
                    // that is exactly the test's frame cap.
                    let _ = ws.send(Message::Text(wrong_id.into())).await;
                    let unknown = json!({
                        "type": "thing.list.mystery",
                        "requestId": request_id,
                    });
                    let _ = ws.send(Message::Text(unknown.to_string().into())).await;
                    let _ = ws.send(Message::Ping(vec![9].into())).await;
                    let _ = ws.send(Message::Binary(vec![4, 5].into())).await;
                    let update = json!({
                        "type": "thing.list.update",
                        "requestId": request_id,
                        "payload": { "row": 1, "requestId": request_id },
                    });
                    let _ = ws.send(Message::Text(update.to_string().into())).await;
                }
                FakeScript::OverCount => {
                    for _ in 0..3 {
                        let _ = ws.send(Message::Text(wrong_id.clone().into())).await;
                    }
                }
                FakeScript::OverBytes => {
                    let _ = ws.send(Message::Binary(vec![0u8; 2048].into())).await;
                }
                FakeScript::OverTextBytes => {
                    // ~2 KiB raw, ~64 KiB parse charge.
                    let dense = format!(
                        "{{\"type\":\"thing.list.response\",\"requestId\":\"other\",\"pad\":[0{}]}}",
                        ",0".repeat(999)
                    );
                    let _ = ws.send(Message::Text(dense.into())).await;
                }
                FakeScript::HelloOverBytes => unreachable!(),
            }
            let response = json!({
                "type": "thing.list.response",
                "requestId": request_id,
                "payload": { "ok": true, "requestId": request_id },
            });
            let _ = ws.send(Message::Text(response.to_string().into())).await;
        });
        let result = call_daemon_gated_with_updates_budgeted(
            &home,
            &url,
            "thing.list",
            json!({}),
            "thing_feature",
            10,
            IgnoredFrameBudget::with_limits(max_frames, max_bytes),
        )
        .await;
        let _ = server.await;
        let _ = std::fs::remove_dir_all(&home);
        result
    }

    #[tokio::test]
    async fn ignored_frames_under_cap_still_deliver_response() {
        // Six ignored frames (2 hello-wait + wrong-id +
        // unknown-type + Ping + Binary) at a cap of six.
        let (payload, updates) = fake_daemon_call(FakeScript::UnderCap, 6, 64 * 1024)
            .await
            .unwrap();
        assert_eq!(payload, json!({ "ok": true }));
        assert_eq!(updates, vec![json!({ "row": 1 })]);
    }

    #[tokio::test]
    async fn ignored_frame_floods_over_cap_error() {
        // Count cap: third wrong-id frame at a cap of two.
        let err = fake_daemon_call(FakeScript::OverCount, 2, 64 * 1024)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("ignored frames"), "{err}");
        // Byte cap via Binary payload.
        let err = fake_daemon_call(FakeScript::OverBytes, 100, 1024)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("ignored frames"), "{err}");
        // Byte cap via text parse charge, raw under the cap.
        let err = fake_daemon_call(FakeScript::OverTextBytes, 100, 8192)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("ignored frames"), "{err}");
        // Hello wait charges cumulatively too: noise before
        // server_info past the byte cap errors, never reaches
        // the request.
        let err = fake_daemon_call(FakeScript::HelloOverBytes, 100, 1024)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("ignored frames"), "{err}");
    }
}
