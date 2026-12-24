# RPC index

Every `.request` method the daemon dispatch accepts, in one place:
the permission gate checked in `crates/agents-daemon/src/rpc.rs`
(any-of unless the row says otherwise), whether the method is
forwardable to a connected host through `host.call.request`
(the allowlist table in `crates/agents-host-link/src/lib.rs`
`FORWARDED_RPC_PERMISSIONS`; a `yes — needs <grant>` cell means
**both** the caller session **and** the link principal must hold
that canonical grant — the forwarded call runs under their
intersection, and a grant only one side holds fails locally with
`permission_denied` before any frame is sent, even when the
method's own permission column admits the caller through an
alternative such as `hub.execute` — see
[connected-hosts.md](connected-hosts.md)), and the doc that
covers the method in detail. Naming rules live in
[rpc-namespacing.md](rpc-namespacing.md); the permission model
(principals, presets, attenuation) lives in
[permissions.md](permissions.md).

This table is kept honest by a drift test
(`crates/agents-daemon/tests/rpc_index.rs`): it extracts the
dispatch literals from `rpc.rs` and the forwardable set from
host-link and fails if this table's method set, ordering, or
forwardable marks diverge, and it parses the `require_any` /
`require_all` gate from each dispatch arm (combined arms, the
auth helper arms, and the variable-`allowed` workspace arm are
allowlisted in the test with reasons) and fails if a permission
cell's grants or any-of/all-of shape diverge from the gate.
Prose after the grants (self-revoke exception, `+ tool
permissions`, …) is still hand-maintained.

## Envelope and admission

Requests are JSON text frames over one WebSocket connection.
Parameters sit at the top level next to `type` and `requestId`;
the reply is the matching `.response` type with the result under
`payload` and `requestId` repeated both at the top level and
inside `payload`:

```json
{ "type": "agent.list.request", "requestId": "req_123" }
{ "type": "agent.list.response", "requestId": "req_123",
  "payload": { "agents": [], "requestId": "req_123" } }
```

A request may also arrive wrapped in the session envelope
`{ "type": "session", "message": { ... } }` (at most two wraps
deep); with a `channelId` the envelope is a multiplexed
virtual-session channel admitted under the physical link (see
[connected-hosts.md](connected-hosts.md)). One method streams:
`usage.list_reports.request` emits one
`usage.list_reports.update` per settled report, then a terminal
`.response` whose payload carries `error: null`.

Before admission the only accepted messages are `hello` (auth
kind `password`, `localCredential`, or `credential`, plus
optional `sessionPermissions` attenuation — the session's
effective grants are the intersection with the principal's,
never wider) and `daemon.auth.pairing.redeem.request`, whose
pairing code is the secret. Anything else before admission
closes the socket (4002); a malformed hello (wrong-typed known
field) also closes 4002 with reason `invalid_hello` and never
falls back to the upgrade bearer token. Auth failure closes 4401
(preceded by `hello.rejected` when the client can parse it), a full verify
queue closes 1013, and a hello that never arrives closes 4001. The
verify wait itself (failure backoff plus queue) is bounded by the
remaining hello deadline for both the password hello and pairing
redeem — the reader timer cannot fire while a frame is being handled —
and expiry closes 1013 like a full queue; authenticated password
changes carry no such deadline.
After admission the daemon sends the session-wrapped `status` /
`server_info` message (features, permissions, principal), and
every method below checks the session's effective permissions.
`ping` (needs `daemon.read`) is answered with `pong`; it is not
a `.request` method and so is not in the table.

Idle connections: after admission the daemon sends a WebSocket
ping every 30s and closes the socket with code 1001
(`idle timeout`) when no inbound frame — pong included —
arrives for 90s. Clients must answer pings (standard WebSocket
libraries do) or send traffic at least that often; a client
that only reads events and never pongs is disconnected after
90s and must reconnect + re-hello.

## Concurrency and ordering

Slow RPCs run on a spawned task instead of the connection
reader, so one slow call does not head-of-line block `ping`,
reads, or sibling virtual channels on the same connection:
`forge.*`, `plugin.*`, `agent.skills.*`, `provider.list`,
`usage.list_reports`, `host.call`, `host.probe`,
`agent.list`, `workspace.list`, `workspace.labels.list`
(each refreshes external state — merging records a
secondary process created/changed/deleted — and
`workspace.list` additionally derives `forgeWeb` per
workspace; concurrent refreshes single-flight in the core,
sharing one fingerprint + merge instead of serially
re-fingerprinting per waiter),
`workspace.git.status`, `workspace.script.run` (answers when
the script settles under its 120s bound), `workspace.create`,
`workspace.archive`,
`workspace.unarchive`, `workspace.recovery.restore`,
`agent.create`, `agent.archive`, `agent.delete`,
`daemon.config.update`, the
settle-answered agent operations (`agent.run`,
`agent.queue.promote`, `agent.provider.switch`, `agent.fork`,
`agent.timeline.rewind`), and every flock-bound mutation —
`schedule.create/update/pause/resume/delete`,
`host.add/update/remove`, `workspace.labels.create/update/
delete/set`, `daemon.auth.credential.revoke`,
`daemon.auth.pairing.create`, `daemon.auth.password.set`,
`daemon.auth.principal.revoke`, `agent.metadata.update`,
`workspace.metadata.update`, `agent.mode.set`,
`agent.model.set`, `workspace.title.set`, `workspace.pin.set`,
`agent.detach`, `agent.attention.acknowledge` — each of which
waits up to 10s on a cross-process flock (password-set also
bcrypt-hashes, capped at 2 concurrent hashes daemon-wide,
past which it answers `resource_limit`). Prompt admission,
`agent.stop`, `agent.permission.respond`, and
`agent.queue.withdraw` stay awaited inline, preserving their
wire ordering against each other.
At most 16 spawned RPCs are in flight per session and 64
daemon-wide across all sessions and virtual channels; past
either cap the daemon answers `resource_limit` instead of
queueing. Inbound frames also charge a shared parse budget
before parsing: the charge is the estimated parse expansion
(raw text plus the parsed tree, pre-scanned by node/string
count), not raw length, so a number-dense frame cannot expand
past the budget in parallel across sockets. The same account
covers host-link replies, plugin stdout lines, provider
stdio lines (JSON-RPC, Pi, Claude interactive, and one-shot
CLIs; refusal there kills the child group like an oversize
line, and the guard travels with the queued message, line,
or response until the consumer drops it), OpenCode serve
HTTP response bodies and SSE event data (refusal in the turn
loop kills the serve group; the guard travels with the
event/response), and
MCP stdio request lines (refusal answers `-32603`
`resource_limit`, guard held for the whole handler).
Past the budget an admitted frame closes 1013 before parse
(a spawned-RPC body clone — long RPC or mutating inline —
that does not fit answers `resource_limit` and its handler
does not run); a
maximum-size string-heavy frame still fits alone. The
settle-answered operations run under that same cap: they used
to spawn unbounded detached tasks inside the handler, so one
connection could queue unlimited stale runs behind an agent's
operation lock and disconnect. An `agent.create` initial
`prompt` turn is admitted the same way before the agent is
created — a second slot plus an inbound charge for the
retained prompt, held by the detached turn until it settles —
so past either cap the create answers `resource_limit` and
creates no agent, and eviction or attenuation aborts the
initial turn like any other spawned RPC.

Responses may therefore arrive out of order; correlate by
`requestId`. A pipelined call is **not** ordered behind a
spawned one: await the first response before sending a
dependent call (a list read pipelined behind or before a
mutation — or another list — is not ordered against it, so
await `agent.list`/`workspace.list`/`workspace.labels.list`
when a following call must reflect exactly that snapshot,
and await a mutation before a list that must reflect it;
`agent.create` before `agent.run` on the new
agent, `workspace.create` before `agent.create` naming its
`workspaceId`, `agent.archive`/`agent.delete` and
`workspace.archive`/`workspace.unarchive`/
`workspace.recovery.restore` before a list
that must reflect them, `daemon.config.update` before
`daemon.config.get`/`provider.list`, an `agent.skills.*`
mutation before `agent.skills.get_status`, a flock-bound
mutation — `schedule.*`/`host.add|update|remove`/
`workspace.labels.*`/`daemon.auth.*` revoke/pairing/
password-set, metadata/mode/model/title/pin/detach/
attention — before a following list, read, or `agent.prompt`
that must reflect it, e.g. `agent.mode.set` before a prompt
that must run in the new mode). Two pipelined
calls of the same kind are serialized where the handler locks
(config update, the skills controller, the flock itself), but
in spawn order, not wire order — await when their relative
order matters.

Alias precedence is strict, never a silent drop:
`agent.prompt.request` and `agent.provider.switch.request`
take exactly one of `prompt`/`message` (both non-null is
`invalid_request` even when equal; a supplied blank alias
never falls back to the other; `null` is absent), matching
the MCP `switch_provider` validator. Switch
`activeTurnBehavior: null` is absent (`direct`), like
prompt/promote. No `forge.*` RPC consumes a `state` field
(there is no forge list operation on this surface), so a
non-null `state` is `invalid_request`, not validated-then-
dropped. Plugin-managed `workspace.create` refuses a
top-level `cwd`/`worktreeSlug`/`refName` that conflicts with
the nested `worktreeRequest` value (equal duplicates pass)
and a blank slug/ref in either place, before the manager
runs.

`agent.permission.respond.request` is the only surface whose
response payload carries `updatedInput` (allow) / `interrupt`
(deny); the CLI and MCP permission-respond surfaces do not
expose them, and the core refuses a non-empty `updatedInput`
or `interrupt: true` as `invalid_request` until a provider
driver consumes them (see
[agent-lifecycle.md](agent-lifecycle.md)).

## Methods (102)

<!-- rpc-index:begin -->
| Method | Permission (any-of) | Forwardable via `host.call` | Detail |
| --- | --- | --- | --- |
| `agent.archive.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.attention.acknowledge.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.create.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.delete.request` | `workspace.write` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.detach.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.fork.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.list.request` | `workspace.read` or `hub.execute` | yes — needs `workspace.read` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.logs.request` | `workspace.read` or `hub.execute` | yes — needs `workspace.read` | [timeline-sync.md](timeline-sync.md) |
| `agent.metadata.update.request` | `workspace.write` or `hub.execute` | no | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.mode.set.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.model.set.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.permission.respond.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.prompt.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.provider.switch.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.queue.list.request` | `workspace.read` or `hub.execute` | yes — needs `workspace.read` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.queue.promote.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.queue.withdraw.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.run.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.skills.get_status.request` | `daemon.read` | yes — needs `daemon.read` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.skills.import_legacy_selection.request` | `daemon.manage` | no | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.skills.reconcile.request` | `daemon.manage` | no | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.skills.save_selection.request` | `daemon.manage` | no | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.skills.uninstall.request` | `daemon.manage` | no | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.stop.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [agent-lifecycle.md](agent-lifecycle.md) |
| `agent.subscribe.request` | `workspace.read` or `hub.execute` | no | [timeline-sync.md](timeline-sync.md) |
| `agent.timeline.rewind.request` | `workspace.write` or `hub.execute` | yes — needs `workspace.write` | [timeline-sync.md](timeline-sync.md) |
| `agent.timeline.set_subscription.request` | `workspace.read` or `hub.execute` | no | [timeline-sync.md](timeline-sync.md) |
| `agent.unsubscribe.request` | none (admission only) | no | [agent-lifecycle.md](agent-lifecycle.md) |
| `daemon.auth.credential.revoke.request` | `access.manage` (self-revoke excepted; service principals cannot self-revoke) | no | [permissions.md](permissions.md) |
| `daemon.auth.pairing.create.request` | `access.manage` (grant defaults to viewer preset; `preset` xor `permissions`) | no | [permissions.md](permissions.md) |
| `daemon.auth.pairing.redeem.request` | none (pre-admission; the pairing code is the secret) | no | [permissions.md](permissions.md) |
| `daemon.auth.password.set.request` | `daemon.manage` **and** `access.manage` (all-of) | no | [permissions.md](permissions.md) |
| `daemon.auth.principal.list.request` | `access.manage` | no | [permissions.md](permissions.md) |
| `daemon.auth.principal.revoke.request` | `access.manage` | no | [permissions.md](permissions.md) |
| `daemon.config.get.request` | `daemon.read` | no | [data-model.md](data-model.md) |
| `daemon.config.update.request` | `daemon.manage` | no | [data-model.md](data-model.md) |
| `forge.gitea.issue.create.request` | `workspace.write` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitea.pull_request.checkout.request` | `daemon.manage` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitea.pull_request.facts.request` | `workspace.read` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitea.pull_request.merge.request` | `daemon.manage` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitea.pull_request.request` | `workspace.read` | no | [forge-providers.md](forge-providers.md) |
| `forge.github.issue.close.request` | `workspace.write` | no | [forge-providers.md](forge-providers.md) |
| `forge.github.issue.create.request` | `workspace.write` | no | [forge-providers.md](forge-providers.md) |
| `forge.github.pull_request.checkout.request` | `daemon.manage` | no | [forge-providers.md](forge-providers.md) |
| `forge.github.pull_request.facts.request` | `workspace.read` | no | [forge-providers.md](forge-providers.md) |
| `forge.github.pull_request.merge.request` | `daemon.manage` | no | [forge-providers.md](forge-providers.md) |
| `forge.github.pull_request.poll.request` | `workspace.read` | no | [forge-providers.md](forge-providers.md) |
| `forge.github.pull_request.request` | `workspace.read` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitlab.issue.create.request` | `workspace.write` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitlab.merge_request.checkout.request` | `daemon.manage` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitlab.merge_request.facts.request` | `workspace.read` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitlab.merge_request.merge.request` | `daemon.manage` | no | [forge-providers.md](forge-providers.md) |
| `forge.gitlab.merge_request.request` | `workspace.read` | no | [forge-providers.md](forge-providers.md) |
| `host.add.request` | `tunnel.manage` | no | [connected-hosts.md](connected-hosts.md) |
| `host.call.request` | `tunnel.manage` | no | [connected-hosts.md](connected-hosts.md) |
| `host.list.request` | `daemon.read` | no | [connected-hosts.md](connected-hosts.md) |
| `host.probe.request` | `tunnel.manage` | no | [connected-hosts.md](connected-hosts.md) |
| `host.remove.request` | `tunnel.manage` | no | [connected-hosts.md](connected-hosts.md) |
| `host.update.request` | `tunnel.manage` | no | [connected-hosts.md](connected-hosts.md) |
| `plugin.list.request` | `daemon.read` | yes — needs `daemon.read` | [plugins.md](plugins.md) |
| `plugin.logs.request` | `daemon.read` | yes — needs `daemon.read` | [plugins.md](plugins.md) |
| `plugin.provider.catalog.request` | `daemon.read` + provider permissions | no | [plugins.md](plugins.md) |
| `plugin.provider.session.run.request` | `daemon.manage` + provider permissions | no | [plugins.md](plugins.md) |
| `plugin.provider.status.request` | `daemon.read` + provider permissions | no | [plugins.md](plugins.md) |
| `plugin.reload.request` | `daemon.manage` | no | [plugins.md](plugins.md) |
| `plugin.restart.request` | `daemon.manage` | no | [plugins.md](plugins.md) |
| `plugin.settings.get.request` | `daemon.manage` | no | [plugins.md](plugins.md) |
| `plugin.settings.set.request` | `daemon.manage` | no | [plugins.md](plugins.md) |
| `plugin.stop.request` | `daemon.manage` | no | [plugins.md](plugins.md) |
| `plugin.tool.call.request` | `daemon.manage` + tool permissions | no | [plugins.md](plugins.md) |
| `plugin.tunnel.close.request` | `daemon.manage` + provider permissions | no | [plugins.md](plugins.md) |
| `plugin.tunnel.open.request` | `daemon.manage` + provider permissions | no | [plugins.md](plugins.md) |
| `plugin.tunnel.status.request` | `daemon.read` + provider permissions | no | [plugins.md](plugins.md) |
| `plugin.usage.check.request` | `daemon.read` + source permissions | no | [plugins.md](plugins.md) |
| `plugin.worktree.create.request` | `daemon.manage` + manager permissions | no | [plugins.md](plugins.md) |
| `plugin.worktree.remove.request` | `daemon.manage` + manager permissions | no | [plugins.md](plugins.md) |
| `plugin.worktree.restore.request` | `daemon.manage` + manager permissions | no | [plugins.md](plugins.md) |
| `provider.list.request` | `daemon.read` | yes — needs `daemon.read` | [providers.md](providers.md) |
| `schedule.create.request` | `automation.manage` or `hub.execute` | yes — needs `automation.manage` | [data-model.md](data-model.md) |
| `schedule.delete.request` | `automation.manage` or `hub.execute` | yes — needs `automation.manage` | [data-model.md](data-model.md) |
| `schedule.list.request` | `workspace.read` or `automation.manage` or `hub.execute` | yes — needs `automation.manage` | [data-model.md](data-model.md) |
| `schedule.pause.request` | `automation.manage` or `hub.execute` | yes — needs `automation.manage` | [data-model.md](data-model.md) |
| `schedule.resume.request` | `automation.manage` or `hub.execute` | yes — needs `automation.manage` | [data-model.md](data-model.md) |
| `schedule.update.request` | `automation.manage` or `hub.execute` | yes — needs `automation.manage` | [data-model.md](data-model.md) |
| `server.info.request` | `daemon.read` | yes — needs `daemon.read` | [protocol-compatibility.md](protocol-compatibility.md) |
| `usage.list_reports.request` | `daemon.read` + source permissions | no | [plugins.md](plugins.md) |
| `workspace.archive.request` | `workspace.manage` or `hub.execute` | yes — needs `workspace.manage` | [data-model.md](data-model.md) |
| `workspace.create.request` | `workspace.write` or `hub.execute` (plus `daemon.manage` when `worktreeManagerPluginId` is set) | yes — needs `workspace.write` | [data-model.md](data-model.md) |
| `workspace.git.status.request` | `workspace.read` or `hub.execute` | yes — needs `workspace.read` | [file-observation.md](file-observation.md) |
| `workspace.labels.create.request` | `workspace.manage` | no | [data-model.md](data-model.md) |
| `workspace.labels.delete.request` | `workspace.manage` | no | [data-model.md](data-model.md) |
| `workspace.labels.list.request` | `workspace.read` or `hub.execute` | no | [data-model.md](data-model.md) |
| `workspace.labels.set.request` | `workspace.manage` | no | [data-model.md](data-model.md) |
| `workspace.labels.update.request` | `workspace.manage` | no | [data-model.md](data-model.md) |
| `workspace.list.request` | `workspace.read` or `hub.execute` | yes — needs `workspace.read` | [data-model.md](data-model.md) |
| `workspace.metadata.update.request` | `workspace.manage` | no | [data-model.md](data-model.md) |
| `workspace.pin.set.request` | `workspace.manage` | no | [data-model.md](data-model.md) |
| `workspace.recovery.inspect.request` | `workspace.read` or `workspace.manage` or `hub.execute` | yes — needs `workspace.read` | [data-model.md](data-model.md) |
| `workspace.recovery.restore.request` | `workspace.manage` or `hub.execute` | yes — needs `workspace.manage` | [data-model.md](data-model.md) |
| `workspace.script.run.request` | `workspace.write` | yes — needs `workspace.write` | [mcp.md](mcp.md) |
| `workspace.title.set.request` | `workspace.manage` or `hub.execute` | no | [hub.md](hub.md) |
| `workspace.unarchive.request` | `workspace.manage` or `hub.execute` | yes — needs `workspace.manage` | [data-model.md](data-model.md) |
<!-- rpc-index:end -->

## Server events

Fan-out messages the daemon pushes to admitted, subscribed
sessions (permission-gated per session; see
[timeline-sync.md](timeline-sync.md) and
[permissions.md](permissions.md)). They are not requests and
carry no `requestId` correlation. If the daemon's event
fan-out receiver lags (events dropped before fan-out), every
admitted socket is closed with code 1013
(`event stream lagged; reconnect and resync`) instead of
silently skipping the dropped events: reconnect, re-hello,
and resync from authoritative reads. Unauthenticated sockets
are not closed by a lag; they receive no events. The drift test also covers this
list against the fan-out frame types in
`crates/agents-daemon/src/server.rs`:

<!-- server-events:begin -->

- `agent.stream.update` — live agent output.
- `agent.update` — agent snapshot changes.
- `agent.invalidated` — an `agent.update` snapshot raced a
  removal; refetch authoritative state instead of keeping a
  stale row.
- `agent.removed` — agent removed.
- `agent.queue.changed` — held-queue changes for a subscribed
  agent.
- `agent.timeline.rewind` — timeline rows retired by a rewind
  (ranged).
- `agent.timeline.retired` — range-less retirement notice for
  clients without the rewind feature; refetch on receipt.
- `agent.attention` — attention requests.
- `agent.provider_subagent` — provider-reported child activity.
- `agent.background_work` — provider-reported background
  activity.
- `workspace.git.status.update` — workspace git status changes
  (see [file-observation.md](file-observation.md)).
- `plugin.notification` — plugin-originated notifications for
  admitted sessions holding `daemon.read` (see
  [plugins.md](plugins.md)).
<!-- server-events:end -->

## Errors

Failures answer with an `rpc_error` frame, never a dropped
socket (admission failures above excepted):

```json
{ "type": "rpc_error", "requestId": "req_123",
  "error": { "code": "permission_denied", "message": "..." } }
```

`requestId` echoes the request's, or is `null` when the
offending message carried none. Codes a client should expect
include `unknown_rpc` (unrecognized `type`), `invalid_json`,
`invalid_request` (malformed parameters), `unauthorized`
(message before hello), `permission_denied`,
`attachments_unsupported`, `capability_required` (the request
needs a hello capability the session did not advertise, e.g.
`agent.logs` `subagentId` without
`projected_subagent_timeline`), `resource_limit` (concurrency/queue
caps, incl. forge and long-RPC slots), `channel_limit`
(virtual channels per link), and `invalid_channel`. Admission
and auth failures use `invalid_hello`, `invalid_credential`,
`incorrect_password`, `throttled` (verify backoff),
`invalid_password`, `invalid_permission`, `invalid_label`,
`invalid_external_subject`, `invitation_expired`,
`invitation_used`, `too_many_invitations`,
`too_many_principals`, `managed_by_env`, `current_password_required`, `password_required`,
`credential_required`,
`password_changed`, `not_found`, and `auth_store_error`. Domain failures use their own codes
(`agent_not_found`, `workspace_not_found`, `schedule_not_found`,
`host_not_found`, `plugin_not_found`, `plugins_disabled`
(named plugin while `pluginsEnabled: false`), `project_not_found`,
`workspace_label_not_found`, `message_not_found`,
`permission_request_not_found`, `queue_message_not_found`,
`unknown_branch` (native worktree creation naming a
base/existing branch the repository does not have) —
typed not-found codes are never flattened into a per-operation
failure code — `branch_already_checked_out` (native worktree
creation checking out a branch another worktree holds),
`provider_unavailable`, `provider_error`,
`forge_error`, `host_error`, `plugin_error`, `schedule_error`,
`skills_error`, `invalid_transition`, `invalid_config`
(CLI alias spelling; the wire code is `invalid_request`),
`message_id_conflict`, `agent_request_outcome_unknown`,
`rewind_unsupported`, `fork_unsupported`,
`start_turn_unsupported`, `rate_limited`,
and per-operation `*_failed` codes for unmapped failures).
A turn that settles in error is not an `rpc_error`: the
settled payload (`agent.run`, a dispatched switch/promote)
and the agent record's `lastErrorCode` carry `error` plus a
machine `code` — `turn_failed` (generic, including a
session that never opens), `permission_blocked`,
`turn_aborted` (the turn was dropped before it settled),
or `turn_event_budget_exceeded` (the queued event/byte
budget was exceeded and the event stream truncated).
The remaining typed wire codes are
`core_not_started`, `core_already_started`, `read_only`,
`agent_archived`, `agent_already_exists`,
`agent_record_corrupt`, `workspace_label_already_exists`,
`workspace_label_invalid`, `workspace_label_storage_uncertain`,
`stale_session_handle`, `queue_full`, `duplicate_message`,
`queue_message_dispatching`, `timeout`, `canceled`,
`rewind_not_applied`, `rewind_ambiguous`, `io_error`,
`serialization_error`, `storage_error`, and `error`. Typed
core failures use `AgentsError::wire_code`
(single source, shared with CLI/MCP); only generic
io/storage/other failures keep the per-operation fallback.
A plugin deadline (`initialize`, request, or stdin write) is
the typed `timeout` code on every plugin RPC, never the
`plugin_error`/`workspace_create_failed` fallback, so routed
CLI callers exit `124` like the local plugin commands.
Branch on `code`, not on the human-readable `message`. The
drift test asserts every error-code literal in the daemon
dispatch/auth code, every `wire_code` value, and every
settled turn-error code above is named here (and in
docs/cli.md).
