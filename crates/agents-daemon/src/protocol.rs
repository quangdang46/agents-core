//! Wire protocol for the Rust WebSocket daemon.
//!
//! Shapes mirror the TypeScript daemon (`packages/server/src/server/
//! websocket-server.ts`, `packages/protocol/src/messages.ts`) so an old
//! client still parses messages from this daemon and this daemon still
//! parses messages from an old client (see `docs/protocol-compatibility.md`):
//!
//! * Wire objects ignore unknown keys (serde's default) and every field a
//!   newer peer might add is optional on read.
//! * New fields are only ever added as optional; nothing is narrowed,
//!   removed, or made required.
//! * The hello handshake is the TS shape: the client sends a top-level
//!   `hello`, the daemon answers with the `session`-wrapped
//!   `status` / `server_info` message, exactly as the TS daemon does.
//! * New RPCs use dotted namespaces with a `.request` / `.response`
//!   direction suffix (`docs/rpc-namespacing.md`). Requests keep
//!   parameters at the top level; responses carry result data under
//!   `payload` and repeat `requestId` both at the top level and inside
//!   `payload` (the doc shows it inside `payload`; the top-level copy
//!   keeps old correlation code working).

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Protocol version this daemon speaks. Clients advertise their own
/// `protocolVersion` in `hello`; the daemon accepts any client version
/// from its minimum (1) upward and reports the negotiated version in
/// `server_info.protocolVersion` (here: the daemon's own version, since
/// v1 is the floor and the ceiling for now).
pub const PROTOCOL_VERSION: u32 = 1;

/// Daemon version string reported in `server_info`.
pub const DAEMON_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Top-level inbound envelope. Unknown fields are ignored; unknown
/// `type` values are answered with `rpc_error`, never a dropped socket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboundMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[allow(non_snake_case)]
    pub requestId: Option<String>,
    #[serde(flatten)]
    pub rest: Value,
}

/// Cap on the echoed correlation id / message type. Both are
/// reflected into replies (the id twice: top level and
/// payload), and the admitted frame cap is sized for
/// attachments, so an uncapped id/type turned one request
/// into a multi-megabyte echo. Real ids/types are far below
/// this; dispatch refuses anything past it without echoing
/// the oversize value.
pub const MAX_REQUEST_ID_BYTES: usize = 256;
pub const MAX_MSG_TYPE_BYTES: usize = 256;
/// Cap on an `rpc_error` message: error text routinely
/// interpolates caller-supplied ids/names, so the echo is
/// truncated here as the last line of defense whatever the
/// call site formatted.
pub const MAX_RPC_ERROR_MESSAGE_BYTES: usize = 8192;

pub fn valid_request_id(id: &str) -> bool {
    id.len() <= MAX_REQUEST_ID_BYTES && !id.chars().any(|c| c.is_control())
}

pub fn valid_msg_type(msg_type: &str) -> bool {
    !msg_type.is_empty()
        && msg_type.len() <= MAX_MSG_TYPE_BYTES
        && !msg_type.chars().any(|c| c.is_control())
}

impl InboundMessage {
    /// `requestId` arrives as `requestId` in the TS protocol; accept the
    /// snake_case spelling too so hand-written clients keep working.
    pub fn request_id(&self) -> Option<String> {
        self.requestId.clone().or(self.request_id.clone())
    }
}

/// The `hello` message a client sends after connecting.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HelloMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Value>,
    /// `{kind:"password",password}` | `{kind:"localCredential",token}` |
    /// `{kind:"credential",token}`. Pairing is deliberately not a hello
    /// kind: an unknown union variant would break old-daemon hello
    /// parsing. Redeem via `daemon.auth.pairing.redeem.request` first,
    /// then hello with the issued credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<Value>,
    /// Optional attenuation: the session's effective grants are the
    /// intersection with the principal's. Never widens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_permissions: Option<Vec<String>>,
}

impl HelloMessage {
    /// Did the client advertise a hello-rejection capability?
    /// Capabilities arrive either as a string array or an object map.
    /// Capability names the client advertised, normalized from
    /// either wire shape (string array or object map; a `false`
    /// map value does not advertise). Stored on the session at
    /// hello so feature gates read one set
    /// (docs/protocol-compatibility.md).
    pub fn capability_names(&self) -> std::collections::HashSet<String> {
        match &self.capabilities {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect(),
            Some(Value::Object(map)) => map
                .iter()
                .filter(|(_, v)| *v != &Value::Bool(false))
                .map(|(k, _)| k.clone())
                .collect(),
            _ => Default::default(),
        }
    }

    pub fn has_capability(&self, name: &str) -> bool {
        match &self.capabilities {
            Some(Value::Array(items)) => items.iter().any(|v| v.as_str() == Some(name)),
            Some(Value::Object(map)) => map
                .get(name)
                .map(|v| v != &Value::Bool(false))
                .unwrap_or(false),
            _ => false,
        }
    }
}

/// Capability flags advertised in `server_info.features`. Every flag is
/// optional on read (`serde(default)`: a missing flag reads `false`,
/// so an old daemon's smaller `features` object still parses); a flag
/// an old client does not know is ignored.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerFeatures {
    /// Clients may subscribe per agent and receive `agent.stream.update`
    /// messages (source-owned subscriptions, `docs/protocol-compatibility.md`).
    #[serde(default)]
    pub owned_subscriptions: bool,
    /// Dotted-namespace RPCs (`agent.list.request`, …) are available.
    #[serde(default)]
    pub dotted_rpc: bool,
    /// Live agent stream events are forwarded to subscribers.
    #[serde(default)]
    pub agent_stream: bool,
    /// This daemon is the Rust port (not the TS daemon).
    #[serde(default)]
    pub rust_daemon: bool,
    /// `daemon.auth.password.set.request` is available (TS feature flag).
    #[serde(default)]
    pub daemon_password_management: bool,
    /// Pairing invitations (`daemon.auth.pairing.*`) are available.
    #[serde(default)]
    pub daemon_pairing: bool,
    /// Principal/credential management (`daemon.auth.principal.*`,
    /// `daemon.auth.credential.revoke`) is available.
    #[serde(default)]
    pub daemon_credentials: bool,
    /// Daemon config read/patch (`daemon.config.get` needs
    /// `daemon.read`, `daemon.config.update` needs
    /// `daemon.manage`; docs/data-model.md §2).
    #[serde(default)]
    pub daemon_config: bool,
    /// Any-language process plugins (`plugin.*` RPCs) are available.
    #[serde(default)]
    pub plugin_runtime: bool,
    /// Skills controller RPCs (`agent.skills.*`) are available.
    #[serde(default)]
    pub skills: bool,
    /// Host registry RPCs (`host.*`) are available. Routing itself is
    /// claimed by `connected_hosts` / `host_multiplexing` below.
    #[serde(default)]
    pub host_registry: bool,
    /// GitHub forge RPCs (`forge.github.*`) are available.
    #[serde(default)]
    pub forge_github: bool,
    /// GitLab forge RPCs (`forge.gitlab.*`) are available.
    #[serde(default)]
    pub forge_gitlab: bool,
    /// Gitea forge RPCs (`forge.gitea.*`) are available.
    #[serde(default)]
    pub forge_gitea: bool,
    /// Connected-host registrations + routed scopes are available.
    #[serde(default)]
    pub connected_hosts: bool,
    /// Destination-side virtual-session channel admission over one
    /// physical link (`{type:"session",channelId,message}` envelopes
    /// with per-channel attenuated grants) is available.
    #[serde(default)]
    pub host_multiplexing: bool,
    /// `workspace.git.status.request` read-only git snapshot RPC.
    #[serde(default)]
    pub workspace_git_status: bool,
    #[serde(default)]
    pub workspace_file_observation: bool,
    /// `workspace.script.run.request` (`workspace.write` only;
    /// arbitrary `package.json` script execution, no
    /// `hub.execute` alternative).
    #[serde(default)]
    pub workspace_script_run: bool,
    /// `workspace.title.set.request` (`workspace.manage|hub.execute`).
    #[serde(default)]
    pub workspace_title_set: bool,
    /// `workspace.pin.set.request` (`workspace.manage`).
    #[serde(default)]
    pub workspace_pin_set: bool,
    /// Shared label catalog + assignment:
    /// `workspace.labels.list/create/update/delete/set.request`
    /// (list `workspace.read|hub.execute`, mutations
    /// `workspace.manage`; docs/data-model.md).
    #[serde(default)]
    pub workspace_labels: bool,
    /// Typed principals: pairing accepts `principalKind`
    /// (`device`|`service`) + opaque `externalSubject`; service
    /// sessions cannot manage their own access (docs/hub.md).
    #[serde(default)]
    pub daemon_service_principals: bool,
    /// `agent.create` accepts `autoArchive` (archive after the
    /// first terminal turn event).
    #[serde(default)]
    pub auto_archive: bool,
    /// `agent.metadata.update.request` +
    /// `workspace.metadata.update.request` (replace-whole-object).
    #[serde(default)]
    pub metadata_update: bool,
    /// `agent.permission.respond.request` is available.
    #[serde(default)]
    pub agent_permission_respond: bool,
    /// `agent.timeline.set_subscription.request` freshness check
    /// (`docs/timeline-sync.md`): attach + `current`/`behind` per cursor.
    #[serde(default)]
    pub timeline_freshness_check: bool,
    /// `agent.provider.switch.request` provider switch
    /// (`docs/agent-lifecycle.md`).
    #[serde(default)]
    pub provider_switch: bool,
    /// `agent.timeline.rewind.request` conversation rewind
    /// (`docs/timeline-sync.md`): provider-backed (Pi/Codex fork, mock),
    /// other providers answer `rewind_unsupported`.
    #[serde(default)]
    pub timeline_rewind: bool,
    /// Prompt + agent-creation idempotency receipts
    /// (`agent.prompt.request` `messageId`,
    /// `agent.create.request` `idempotencyKey`; docs/hub.md).
    #[serde(default)]
    pub agent_request_receipts: bool,
    /// Workspace-creation idempotency receipts
    /// (`workspace.create.request` `idempotencyKey`).
    #[serde(default)]
    pub workspace_request_receipts: bool,
    /// Retirement delivery: `agent.timeline.rewind` live event
    /// with the retired range + `retirements` on `agent.logs`
    /// pages (docs/timeline-sync.md).
    #[serde(default)]
    pub timeline_rewind_operations: bool,
    /// `agent.detach` / `agent.attention.acknowledge` /
    /// `agent.mode.set` / `agent.model.set` lifecycle controls
    /// (`docs/agent-lifecycle.md`).
    #[serde(default)]
    pub agent_lifecycle_controls: bool,
    /// Native git worktree creation: `workspace.create` with
    /// `kind:"worktree"` + `worktreeSlug` (no plugin manager)
    /// cuts a core-owned checkout under `worktrees.root`.
    #[serde(default)]
    pub native_worktree: bool,
    /// `workspace.archive` / `workspace.recovery.inspect` /
    /// `workspace.recovery.restore` / `workspace.unarchive`.
    #[serde(default)]
    pub workspace_recovery: bool,
    /// Workspace archive lane: archive/undo serialize in arrival
    /// order, undo during archive aborts it (`canceled`).
    #[serde(default)]
    pub workspace_archive_lane: bool,
    /// `agent.fork` current-context native fork.
    #[serde(default)]
    pub agent_fork: bool,
    /// Durable per-agent message queue (`agent.prompt` queue
    /// admission, receipts, restore; docs/agent-lifecycle.md).
    #[serde(default)]
    pub agent_message_queue: bool,
    /// Queue track surface: `agent.queue.list/withdraw/promote`
    /// RPCs plus `agent.queue.changed` snapshot fan-out
    /// (docs/agent-lifecycle.md).
    #[serde(default)]
    pub agent_queue_track: bool,
    /// Queue snapshots carry an opaque `cursor`; `agent.queue.list`
    /// accepts `sinceCursor` and answers `unchanged: true` with no
    /// rows when the cursor is current.
    #[serde(default)]
    pub agent_queue_cursor_sync: bool,
    /// Non-agent senders may queue (`activeTurnBehavior:"queue"`
    /// from app/CLI/Hub/MCP waits for the running turn).
    #[serde(default)]
    pub non_agent_message_queue: bool,
    /// `activeTurnBehavior` queue/steer/interrupt honored as sent
    /// (no legacy steer-as-queue rewrite for capable clients).
    #[serde(default)]
    pub agent_active_turn_behaviors: bool,
    /// Background agents: create `background`, hidden from default
    /// lists, `includeBackground` discovery.
    #[serde(default)]
    pub background_agents: bool,
    /// Background workspaces: `workspace.create background`,
    /// hidden from default `workspace.list`, `includeBackground`.
    #[serde(default)]
    pub background_workspaces: bool,
    /// Hub contract: `hub.execute` sessions use ordinary agent /
    /// workspace RPCs (docs/hub.md).
    #[serde(default)]
    pub hub_agent_rpc: bool,
    /// Selective timeline delivery: per-agent subscriptions
    /// (`agent.subscribe`, `agent.timeline.set_subscription`)
    /// scope live stream delivery (docs/timeline-sync.md).
    #[serde(default)]
    pub selective_agent_timeline: bool,
    /// `provider.list.request` catalog (models/modes/available).
    #[serde(default)]
    pub provider_catalog: bool,
    /// `agent.logs` accepts `direction`/`cursor`/`wholeTurns`
    /// and returns the fetch page (`rows`, `reset`, `gap`,
    /// `hasOlder`/`hasNewer`, …; docs/timeline-sync.md).
    #[serde(default)]
    pub whole_turn_timeline: bool,
    /// Target contract only (docs/timeline-sync.md): child history
    /// is not gated on a `projected_subagent_timeline` hello
    /// capability and no distinct projected child fetch exists, so
    /// this stays `false` until that guarantee holds.
    #[serde(default)]
    pub projected_subagent_timeline: bool,
    /// Target contract only (docs/timeline-sync.md): a steered or
    /// batch-joined prompt records no canonical `user_message`
    /// row under the client message id, so the guarantee does not
    /// hold and this stays `false`.
    #[serde(default)]
    pub canonical_submitted_prompts: bool,
    /// CLI live-agent mutations route through this daemon when
    /// it holds the home (docs/architecture.md).
    #[serde(default)]
    pub cli_agent_routing: bool,
}

impl Default for ServerFeatures {
    fn default() -> Self {
        ServerFeatures {
            owned_subscriptions: true,
            dotted_rpc: true,
            agent_stream: true,
            rust_daemon: true,
            daemon_password_management: true,
            daemon_pairing: true,
            daemon_credentials: true,
            daemon_config: true,
            plugin_runtime: true,
            skills: true,
            host_registry: true,
            forge_github: true,
            forge_gitlab: true,
            forge_gitea: true,
            connected_hosts: true,
            host_multiplexing: true,
            workspace_git_status: true,
            workspace_script_run: true,
            workspace_file_observation: true,
            workspace_title_set: true,
            workspace_pin_set: true,
            workspace_labels: true,
            daemon_service_principals: true,
            auto_archive: true,
            metadata_update: true,
            agent_permission_respond: true,
            timeline_freshness_check: true,
            provider_switch: true,
            timeline_rewind: true,
            agent_request_receipts: true,
            workspace_request_receipts: true,
            timeline_rewind_operations: true,
            agent_lifecycle_controls: true,
            native_worktree: true,
            workspace_recovery: true,
            workspace_archive_lane: true,
            agent_fork: true,
            agent_message_queue: true,
            agent_queue_track: true,
            agent_queue_cursor_sync: true,
            non_agent_message_queue: true,
            agent_active_turn_behaviors: true,
            background_agents: true,
            background_workspaces: true,
            hub_agent_rpc: true,
            selective_agent_timeline: true,
            provider_catalog: true,
            whole_turn_timeline: true,
            projected_subagent_timeline: false,
            canonical_submitted_prompts: false,
            cli_agent_routing: true,
        }
    }
}

/// Per-session auth facts reported in `server_info`. All optional on read
/// for old clients. There is no pre-auth discovery payload: clients learn
/// what admission accepts from `hello.rejected.accepts`.
#[derive(Debug, Clone, Default)]
pub struct ServerInfoAuth {
    pub password_configured: bool,
    pub password_managed_by_env: bool,
    /// This session authenticated with the local credential.
    pub local_credential_auth: bool,
    /// Effective (attenuated) grants for this session.
    pub permissions: Vec<String>,
    pub principal_id: Option<String>,
    /// Qualified routed producer identity
    /// (`route:<principal>:<serverId>:<producer>`,
    /// docs/connected-hosts.md) for virtual sessions; `None` on a
    /// direct session, where `sourceId` is omitted entirely.
    pub source_id: Option<String>,
}

/// The `server_info` payload, sent inside
/// `{type:"session", message:{type:"status", payload:{status:"server_info", …}}}`.
/// Only ever sent after admission — no session data before auth.
pub fn server_info_payload_with_auth(
    server_id: &str,
    hostname: &str,
    auth: &ServerInfoAuth,
) -> Value {
    let mut payload = json!({
        "status": "server_info",
        "protocolVersion": PROTOCOL_VERSION,
        "serverId": server_id,
        "hostname": hostname,
        "version": DAEMON_VERSION,
        "features": ServerFeatures::default(),
        "passwordConfigured": auth.password_configured,
        "passwordManagedByEnv": auth.password_managed_by_env,
        "localCredentialAuth": auth.local_credential_auth,
        "permissions": auth.permissions,
        "principalId": auth.principal_id,
    });
    if let Some(source_id) = &auth.source_id {
        payload["sourceId"] = json!(source_id);
    }
    payload
}

/// `server_info` without auth facts (kept for embedders/tests).
pub fn server_info_payload(server_id: &str, hostname: &str) -> Value {
    server_info_payload_with_auth(server_id, hostname, &ServerInfoAuth::default())
}

/// Wrap a session message the way the TS daemon does:
/// `{type:"session", message:{...}}`.
pub fn session_wrap(message: Value) -> Value {
    json!({ "type": "session", "message": message })
}

/// Build a `.response` message for a dotted RPC. `payload` gains the
/// `requestId` copy required by `docs/rpc-namespacing.md`.
pub fn rpc_response(rpc_name: &str, request_id: Option<&str>, payload: Value) -> Value {
    // Defense in depth: dispatch already refuses an oversize
    // id, but a reply builder must never echo one twice.
    let request_id = request_id.filter(|id| valid_request_id(id));
    let mut payload = payload;
    if let (Some(id), Some(obj)) = (request_id, payload.as_object_mut()) {
        obj.insert("requestId".to_string(), json!(id));
    }
    json!({
        "type": format!("{rpc_name}.response"),
        "requestId": request_id,
        "payload": payload,
    })
}

/// Build an `rpc_error` message. `request_id` may be `None` when the
/// offending message carried none. An oversize id is dropped
/// rather than echoed, and the message is truncated to
/// [`MAX_RPC_ERROR_MESSAGE_BYTES`] (it may interpolate
/// caller-supplied ids).
pub fn rpc_error(request_id: Option<&str>, code: &str, message: &str) -> Value {
    let request_id = request_id.filter(|id| valid_request_id(id));
    let message = if message.len() > MAX_RPC_ERROR_MESSAGE_BYTES {
        let mut end = MAX_RPC_ERROR_MESSAGE_BYTES;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}…", &message[..end])
    } else {
        message.to_string()
    };
    json!({
        "type": "rpc_error",
        "requestId": request_id,
        "error": { "code": code, "message": message },
    })
}

/// Lowercase wire spelling of an agent status (core-owned).
pub fn status_wire(status: agents_core::AgentStatus) -> &'static str {
    agents_core::agent_status_wire(status)
}

/// Public JSON view of an agent snapshot: the core projection
/// (`agents_core::agent_wire_json`), shared with CLI/MCP local
/// shapes so routed and local output cannot drift.
pub fn agent_json(snapshot: &agents_core::AgentSnapshot) -> Value {
    agents_core::agent_wire_json(snapshot)
}

/// Plugin hook payload for an agent event. Additive enrichment:
/// `agentId` is always present (the original minimal payload);
/// when a snapshot is available the current status/title/cwd/
/// workspace/provider ride along so hooks need not call back
/// through `host.agent.list` for the common fields. No labels or
/// metadata: hooks are `workspace.read`, keep the surface small.
pub fn plugin_hook_payload(
    agent_id: &str,
    snapshot: Option<&agents_core::AgentSnapshot>,
    reason: Option<&str>,
) -> Value {
    let mut payload = json!({ "agentId": agent_id });
    if let Some(reason) = reason {
        payload["reason"] = json!(reason);
    }
    if let Some(snapshot) = snapshot {
        let r = &snapshot.record;
        payload["status"] = json!(status_wire(r.last_status));
        payload["title"] = json!(r.title);
        payload["cwd"] = json!(r.cwd);
        payload["workspaceId"] = json!(r.workspace_id);
        payload["provider"] = json!(r.provider);
        payload["archived"] = json!(r.archived_at.is_some());
    }
    payload
}

/// One queue-track row on the wire (`agent.queue.list` payload,
/// `agent.queue.changed` fan-out). `hasReceipt` is core-internal
/// and never leaves the daemon.
pub fn queued_message_json(message: &agents_core::QueuedMessage) -> Value {
    let mut row = json!({
        "messageId": message.message_id,
        "text": &*message.text,
        "sender": message.sender.as_str(),
        "behavior": message.behavior.as_str(),
        "seq": message.seq,
        "dispatching": message.dispatching,
    });
    if let Some(switch) = &message.provider_switch {
        row["providerSwitch"] = serde_json::to_value(switch).unwrap_or(Value::Null);
    }
    row
}

/// Queue snapshot payload: held state plus rows in dispatch order,
/// dispatching rows included.
pub fn queue_snapshot_json(snapshot: &agents_core::QueueSnapshot) -> Value {
    json!({
        "agentId": snapshot.agent_id,
        "held": snapshot.held,
        "messages": snapshot.messages.iter().map(queued_message_json).collect::<Vec<_>>(),
        "cursor": snapshot.cursor,
        "unchanged": false,
    })
}

/// Largest queue snapshot payload sent whole. Admission caps a
/// queue at 32 MiB serialized (core `MAX_QUEUE_BYTES`), so a
/// normally-admitted snapshot always fits; 48 MiB leaves envelope
/// headroom inside the 64 MiB per-connection outbound budget. A
/// grandfathered restored queue can exceed it — that snapshot is
/// replaced by an invalidation (below) instead of a frame that
/// would overflow the outbound budget and close the connection.
pub const MAX_QUEUE_SNAPSHOT_BYTES: usize = 48 * 1024 * 1024;

/// Upper bound on a queue snapshot payload's serialized
/// length, from the core's cached row bytes plus the payload
/// envelope (keys, agent id, cursor, brackets) — the bound
/// check never serializes the snapshot to measure it. The
/// cached row bytes include the core-internal `hasReceipt`
/// field the wire row omits, so this overestimates by at
/// most that field per receipted row: a snapshot within a
/// few KiB of the cap may invalidate instead of sending,
/// which is the safe side for a grandfathered queue.
fn queue_payload_estimate(cached_bytes: usize, agent_id: &str, cursor: &str) -> usize {
    // `{"agentId":..,"held":false,"messages":[],"cursor":..,"unchanged":false}`
    // with the id/cursor JSON-escaped; `held: true` is one
    // byte shorter, so `false` bounds it.
    let envelope = "{\"agentId\":,\"held\":false,\"messages\":[],\"cursor\":,\"unchanged\":false}"
        .len()
        .saturating_add(
            serde_json::to_string(agent_id)
                .map(|s| s.len())
                .unwrap_or(usize::MAX / 2),
        )
        .saturating_add(
            serde_json::to_string(cursor)
                .map(|s| s.len())
                .unwrap_or(usize::MAX / 2),
        );
    cached_bytes.saturating_add(envelope)
}

/// Whether the queue a descriptor describes is past
/// [`MAX_QUEUE_SNAPSHOT_BYTES`]: answer
/// [`queue_invalidated_json`] from the descriptor alone,
/// without cloning or serializing the rows.
pub fn queue_snapshot_oversize(descriptor: &agents_core::QueueSnapshotDescriptor) -> bool {
    queue_payload_estimate(
        descriptor.cached_bytes,
        &descriptor.agent_id,
        &descriptor.cursor,
    ) > MAX_QUEUE_SNAPSHOT_BYTES
}

/// Additive invalidation payload for an oversize snapshot: no
/// rows, current cursor/held, `invalidated: true` (old clients
/// ignore the unknown field and see an empty queue; new clients
/// know the rows were withheld for size and refetch once the
/// queue drains). Never replace held rows with this as if it
/// were a real empty snapshot when `invalidated` is set.
/// Built from the light descriptor: the rows are never
/// cloned for a snapshot that will not be sent.
pub fn queue_invalidated_json(descriptor: &agents_core::QueueSnapshotDescriptor) -> Value {
    json!({
        "agentId": descriptor.agent_id,
        "held": descriptor.held,
        "messages": [],
        "cursor": descriptor.cursor,
        "unchanged": false,
        "invalidated": true,
    })
}

/// [`queue_snapshot_json`] with the oversize guard, bounded
/// from the snapshot's cached row bytes (see
/// [`queue_payload_estimate`]): a payload past
/// [`MAX_QUEUE_SNAPSHOT_BYTES`] becomes an invalidation
/// instead of a frame that would overflow the outbound
/// budget. The snapshot is serialized once, by the caller
/// sending the returned value — never here to measure it.
pub fn queue_snapshot_json_bounded(snapshot: &agents_core::QueueSnapshot) -> Value {
    if queue_payload_estimate(snapshot.cached_bytes, &snapshot.agent_id, &snapshot.cursor)
        > MAX_QUEUE_SNAPSHOT_BYTES
    {
        json!({
            "agentId": snapshot.agent_id,
            "held": snapshot.held,
            "messages": [],
            "cursor": snapshot.cursor,
            "unchanged": false,
            "invalidated": true,
        })
    } else {
        queue_snapshot_json(snapshot)
    }
}

/// `sinceCursor` answer when the client's cursor is current:
/// keep the rows it already has (`messages` empty by design).
/// Built from the light descriptor, so a current cursor
/// never clones the queue just to compare against it.
pub fn queue_unchanged_json(descriptor: &agents_core::QueueSnapshotDescriptor) -> Value {
    json!({
        "agentId": descriptor.agent_id,
        "held": descriptor.held,
        "messages": [],
        "cursor": descriptor.cursor,
        "unchanged": true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_info_shape() {
        let payload = server_info_payload("srv-1", "host");
        assert_eq!(payload["status"], "server_info");
        assert_eq!(payload["protocolVersion"], 1);
        assert_eq!(payload["features"]["dottedRpc"], true);
        // Target-contract flags are not advertised: their
        // guarantees do not hold yet (docs/timeline-sync.md).
        assert_eq!(payload["features"]["projectedSubagentTimeline"], false);
        assert_eq!(payload["features"]["canonicalSubmittedPrompts"], false);
        // Direct sessions omit sourceId (routed-only field).
        assert!(payload.get("sourceId").is_none());
        assert_eq!(payload["features"]["timelineFreshnessCheck"], true);
        assert_eq!(payload["features"]["providerSwitch"], true);
        assert_eq!(payload["features"]["timelineRewind"], true);
        assert_eq!(payload["features"]["workspaceScriptRun"], true);
        for flag in [
            "agentMessageQueue",
            "agentQueueTrack",
            "agentQueueCursorSync",
            "nonAgentMessageQueue",
            "agentActiveTurnBehaviors",
            "backgroundAgents",
            "backgroundWorkspaces",
            "hubAgentRpc",
            "selectiveAgentTimeline",
            "wholeTurnTimeline",
            "daemonConfig",
        ] {
            assert_eq!(payload["features"][flag], true, "{flag}");
        }
        // Unknown fields are ignored on read (compat rule).
        let hello: HelloMessage =
            serde_json::from_value(json!({"clientId": "c", "futureField": 1})).unwrap();
        assert_eq!(hello.client_id.as_deref(), Some("c"));
    }

    #[test]
    fn server_features_old_json_parses_with_missing_flags_false() {
        // An old daemon's features object: only the flags it knew,
        // plus a flag this build does not know (ignored on read).
        let features: ServerFeatures = serde_json::from_value(json!({
            "dottedRpc": true,
            "futureFlag": true,
        }))
        .unwrap();
        assert!(features.dotted_rpc);
        assert!(!features.owned_subscriptions);
        assert!(!features.agent_stream);
        assert!(!features.rust_daemon);
        assert!(!features.plugin_runtime);
        // The empty object (a daemon predating every flag) parses too.
        let empty: ServerFeatures = serde_json::from_value(json!({})).unwrap();
        assert!(!empty.dotted_rpc && !empty.rust_daemon);
    }

    #[test]
    fn agent_json_carries_background_model_mode_parent() {
        let mut record = agents_core::AgentRecord::new("a1".into(), "mock".into(), "/tmp".into());
        record.background = Some(true);
        record.last_mode_id = Some("plan".into());
        record
            .labels
            .insert("paseo.parent-agent-id".into(), "parent-1".into());
        record.config = Some(agents_core::agent::SerializableConfig {
            model: Some("m1".into()),
            ..Default::default()
        });
        let snapshot = agents_core::AgentSnapshot {
            record,
            runtime_info: None,
            pending_permissions: 0,
            children: 0,
        };
        let json = agent_json(&snapshot);
        assert_eq!(json["background"], true);
        assert_eq!(json["model"], "m1");
        assert_eq!(json["modeId"], "plan");
        assert_eq!(json["parentAgentId"], "parent-1");
    }

    #[test]
    fn agent_json_key_set_is_the_published_projection() {
        let record = agents_core::AgentRecord::new("a1".into(), "mock".into(), "/tmp".into());
        let snapshot = agents_core::AgentSnapshot {
            record: record.clone(),
            runtime_info: None,
            pending_permissions: 0,
            children: 0,
        };
        let json = agent_json(&snapshot);
        let mut keys: Vec<&str> = json
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "archivedAt",
                "attentionReason",
                "autoArchive",
                "background",
                "children",
                "createdAt",
                "cwd",
                "id",
                "labels",
                "lastActivityAt",
                "lastError",
                "lastErrorCode",
                "metadata",
                "modeId",
                "model",
                "parentAgentId",
                "pendingPermissions",
                "provider",
                "providerOptions",
                "requiresAttention",
                "status",
                "title",
                "updatedAt",
                "workspaceId",
            ]
        );
        // Record-only projection (CLI/MCP local) is identical.
        assert_eq!(agents_core::agent_record_wire_json(&record), json);
    }

    #[test]
    fn rpc_response_carries_request_id_in_payload() {
        let msg = rpc_response("agent.list", Some("req-1"), json!({"agents": []}));
        assert_eq!(msg["type"], "agent.list.response");
        assert_eq!(msg["payload"]["requestId"], "req-1");
        assert_eq!(msg["requestId"], "req-1");
    }

    #[test]
    fn rpc_replies_never_echo_oversize_id_or_message() {
        let huge_id = "x".repeat(MAX_REQUEST_ID_BYTES + 1);
        let msg = rpc_response("agent.list", Some(&huge_id), json!({"agents": []}));
        assert_eq!(msg["requestId"], Value::Null);
        assert!(msg["payload"].get("requestId").is_none(), "{msg}");
        let err = rpc_error(
            Some(&huge_id),
            "invalid_request",
            &format!("no agent '{}'", "y".repeat(64 * 1024)),
        );
        assert_eq!(err["requestId"], Value::Null);
        let message = err["error"]["message"].as_str().unwrap();
        assert!(
            message.len() <= MAX_RPC_ERROR_MESSAGE_BYTES + "…".len(),
            "{} bytes",
            message.len()
        );
        assert!(!valid_msg_type(&"t".repeat(MAX_MSG_TYPE_BYTES + 1)));
        assert!(!valid_msg_type(""));
        assert!(!valid_request_id("a\nb"));
        assert!(valid_request_id("req-1"));
        assert!(valid_msg_type("agent.list.request"));
    }

    #[test]
    fn oversize_queue_snapshot_becomes_invalidation() {
        let row = |text: String| agents_core::QueuedMessage {
            message_id: "m1".into(),
            text: text.into(),
            sender: agents_core::tasks::MessageSenderKind::Human,
            behavior: agents_core::tasks::ActiveTurnBehavior::Queue,
            seq: 1,
            provider_switch: None,
            dispatching: false,
            has_receipt: false,
        };
        let small_row = row("hi".into());
        let small = agents_core::QueueSnapshot {
            agent_id: "a1".into(),
            held: false,
            cached_bytes: serde_json::to_string(&small_row).unwrap().len(),
            messages: vec![small_row],
            cursor: "e:1".into(),
        };
        let payload = queue_snapshot_json_bounded(&small);
        assert_eq!(payload["messages"][0]["text"], "hi");
        assert!(payload.get("invalidated").is_none());
        // The estimate bounds the real payload from above.
        assert!(
            queue_payload_estimate(small.cached_bytes, &small.agent_id, &small.cursor)
                >= serde_json::to_string(&payload).unwrap().len()
        );
        // Grandfathered oversize queue: bounded from the
        // cached bytes alone (the row text here is tiny; the
        // core-maintained cached total is what counts), rows
        // withheld, additive invalidation flag, cursor/held
        // preserved.
        let big = agents_core::QueueSnapshot {
            cached_bytes: MAX_QUEUE_SNAPSHOT_BYTES + 1,
            ..small.clone()
        };
        let payload = queue_snapshot_json_bounded(&big);
        assert_eq!(payload["invalidated"], true);
        assert_eq!(payload["messages"], json!([]));
        assert_eq!(payload["cursor"], "e:1");
        assert_eq!(payload["unchanged"], false);
        // The descriptor answers oversize/unchanged without
        // any rows at all.
        let descriptor = agents_core::QueueSnapshotDescriptor {
            agent_id: "a1".into(),
            held: true,
            cursor: "e:1".into(),
            cached_bytes: MAX_QUEUE_SNAPSHOT_BYTES + 1,
        };
        assert!(queue_snapshot_oversize(&descriptor));
        let payload = queue_invalidated_json(&descriptor);
        assert_eq!(payload["invalidated"], true);
        assert_eq!(payload["held"], true);
        assert_eq!(payload["messages"], json!([]));
        let payload = queue_unchanged_json(&descriptor);
        assert_eq!(payload["unchanged"], true);
        assert_eq!(payload["held"], true);
        assert_eq!(payload["cursor"], "e:1");
        assert!(!queue_snapshot_oversize(
            &agents_core::QueueSnapshotDescriptor {
                cached_bytes: 128,
                ..descriptor
            }
        ));
    }
    #[test]
    fn plugin_hook_payload_enriches_additively() {
        // No snapshot (agent.removed): original minimal payload.
        let bare = plugin_hook_payload("a1", None, None);
        assert_eq!(bare, json!({ "agentId": "a1" }));
        let mut record = agents_core::AgentRecord::new("a1".into(), "mock".into(), "/work".into());
        record.title = Some("Fix bug".into());
        record.workspace_id = Some("w1".into());
        let snapshot = agents_core::AgentSnapshot {
            record,
            runtime_info: None,
            pending_permissions: 0,
            children: 0,
        };
        let payload = plugin_hook_payload("a1", Some(&snapshot), Some("Finished"));
        assert_eq!(payload["agentId"], "a1");
        assert_eq!(payload["reason"], "Finished");
        assert_eq!(payload["status"], "initializing");
        assert_eq!(payload["title"], "Fix bug");
        assert_eq!(payload["cwd"], "/work");
        assert_eq!(payload["workspaceId"], "w1");
        assert_eq!(payload["provider"], "mock");
        assert_eq!(payload["archived"], false);
    }
}
