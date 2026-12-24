# Connected hosts

> **Status: registry slice landed (issue #3).** Persistent server
> identity (`<core-home>/server-id`), the `hosts.json` registration
> store (0600, safe read views, producer/source-key semantics,
> identity pinning), `host.list/add/update/remove/probe` RPCs behind
> `server_info.features.hostRegistry`, and the `agents host`
> commands in [cli.md](cli.md) run today (add takes
> `--auth-kind credential|password|localCredential` for the
> credential read from `--credential-env`). The physical link slice also landed: one WebSocket per
> registration, hello/auth, capability + pinned-identity + self
> checks, `host.probe` and allowlisted `host.call` forwarding with
> caller-permission intersection (no second hop). > The link manager lives below the daemon in
> `crates/agents-host-link`, shared by daemon RPCs and MCP routing:
> the 25 `serverId` tools in [mcp.md](mcp.md) accept `serverId` and
> forward the mapped allowlisted RPC to the host whose identity was
> pinned by `host.probe` (discover ids with `list_hosts`); an
> unknown id errors, never falls back to local. For
> `create_workspace`, omitting `projectId` opens the project rooted
> at `cwd` on the destination. Remote
> `send_agent_message` forwards `agent.prompt`, which acknowledges
> acceptance at once (unknown agent errors before acceptance);
> `switch_provider` forwards `agent.provider.switch` and answers
> with the destination's admission receipt; `rewind_agent` forwards
> `agent.timeline.rewind` and answers `{agentId, retired}`. The
> queue-track tools forward `agent.queue.*`, and the schedule tools
> (`schedule_list/create/update/pause/resume/delete`) forward
> `schedule.*` under `automation.manage` (caller and link alike;
> the destination's `workspace.read`/`hub.execute` alternatives for
> direct sessions do not widen forwarding). Transient connect failures retry with capped
> exponential backoff (auth, self, and changed-identity failures do
> not), and the physical link runs a keepalive ping; a link with no
> inbound frame inside the keepalive timeout is dropped and the next
> call reconnects. SSH targets landed next: a registration with
> target kind `ssh` and an `ssh://` transport URI (validated by the
> kernel parser at registration) spawns a fresh OpenSSH process per
> physical link (`ssh -W 127.0.0.1:<daemonPort>`, BatchMode so no
> password prompt can hang the link) and runs the same hello/auth
> and allowlisted forwarding over the pipe; the process is killed
> when the link dies. Forwarded calls intersect caller grants with the link
> principal's grants locally before any frame is sent.
> Destination-side virtual-session channel admission landed next:
> the destination advertises `connectedHosts` + `hostMultiplexing`,
> admits `{type:"session",channelId,sessionPermissions,message}`
> envelopes as isolated virtual sessions under the physical link
> principal (grants attenuated by the envelope, capped channels,
> grant change closes the channel — including a re-hello that
> attenuates the physical session below a channel's grants, which
> closes that channel with `grants_changed` — explicit
> `close:true` releases it), wraps channel replies and fan-out in
> the same envelope, and
> the host link rides one channel per effective grant set when the
> destination advertises the flag (plain frames for older
> destinations). Durable finish-notification observation landed
> next on the caller side: routed `create_agent` /
> `send_agent_message` accept `notifyAgentId`, intent persists in
> `finish-subscriptions.json` (0600, coalesced per
> caller/child/host, resumed on first tool use after restart),
> observation polls the destination `agent.list`, and a settled or
> confirmed-missing child dispatches one notice into the caller
> agent's queue before the intent is consumed; three failed
> attempts report status unknown, a removed registration reports
> unavailability at once, and a definitely-unsent prompt withdraws
> the intent. Relay below remains a later slice.

A saved host belongs to the daemon that stores it. The app's saved connections remain a separate list.
Connect A to B with `agents host add` on A (or the `host.add.request` RPC), then `agents host probe` to connect and pin B's identity. Consumers select B by its learned `serverId`; management uses the stable
`registrationId` created before B is reachable.

## CLI

The command list and routing classes live in [cli.md](cli.md);
the host-specific semantics are:

`agents host add <source-key> <url> [--kind direct|ssh]
[--label <label>] [--credential-env <VAR>]
[--auth-kind credential|password|localCredential] [--update]`
registers a host. `--kind direct` (the default) takes a `ws://` or
`wss://` URL; `--kind ssh` takes an
`ssh://user@host[:port][?daemonPort=N]` transport URI and reaches
the destination daemon through an OpenSSH `-W` pipe to its loopback
port (see Connections and recovery below), for hosts without a
public `wss` endpoint. The credential is read from the named
environment variable, never argv; `--auth-kind` says how that
credential authenticates at the destination and is inert without
one. `--update` replaces a changed registration for the same
source key. Add and remove route through the daemon when it
holds the home (the local-credential session registers under
the same `local` producer as the direct path), so a retarget
or removal invalidates the daemon's cached link; without a
daemon they update the registry directly. Removing an unknown
registration prints the `removed: false` report and exits `3`
on both paths.
`agents host update <registration-id>` changes label
(`--label`/`--clear-label`), enabled state
(`--enable`/`--disable`), or identity pinning
(`--replace-identity` clears the pin so the next probe learns
the destination's current identity); at least one change flag
is required. It routes through the daemon when it holds the
home, so the cached link invalidates, and updates the registry
directly otherwise. An unknown registration id is not found:
exit `3`, `--json` code `host_not_found`, on both paths.
`agents host probe <registration-id>` connects, pins the
destination server identity, and reports status, link permissions,
and multiplexing — through the running daemon when it holds the
home, otherwise directly.

## Ownership and authority

A direct `ws://` registration with a credential is refused at connect time when the host is not certainly loopback (`localhost` or a loopback IP literal): the hello carries the credential verbatim. `wss://` registrations connect over rustls with WebPKI roots; self-signed/private-CA endpoints are refused (no accept-any: the credential is sent in hello, before any identity pin check) — use an `ssh` target or a publicly trusted certificate for remote hosts. Credentials live in A's `hosts.json`, written atomically with mode `0600` on POSIX systems. Discovery returns a safe
target description. Replacement inputs never come back through a read API. Keep this file private
when collecting diagnostics or backing up daemon state.

The authenticated producer owns its source key for `host.add`:
repeating an unchanged add returns the saved entry, including a
user's disabled state, changed input requires an explicit update,
and one producer cannot replace another producer's source key
through `host.add`. That ownership does not extend to the other
management RPCs today — a known gap, pending owner confirmation:
`host.update` (label/enabled/identity replacement), `host.remove`,
`host.probe`, and `host.call` check only `tunnel.manage` and act on
any registration, whoever produced it; there is no
producer-or-`access.manage` check on those paths, so grant
`tunnel.manage` as authority over all registrations (see
[permissions.md](permissions.md)). Removing an entry allows its
producer to add it again. Disabling retains the opt-out. Registration fields are length-capped before save (source key/label/server id 256 bytes, producer 1024 to fit the qualified routed form below, URL 2048, credential 4096). Host add/update/remove/disable invalidates the cached physical link, and a cached link is only reused while the saved registration is still enabled and unchanged, so an edit made behind the link manager's back never rides a stale connection.

Each enabled registration owns one physical daemon link, shared by status monitoring and every
routed API scope. Each scope owns an isolated virtual session on B. A derives its identity from the
admitted origin session, producer, and logical SDK scope. B admits virtual sessions under the actual
physical link principal, then intersects forwarded caller grants with that link's current authority.
Changing or resuming a parent's grants closes its existing channels; reconnect re-admits demand with
current authority. A routed API cannot select a second hop:
`host.call.request` and `host.probe.request` on a virtual channel are
refused with `permission_denied`, even with `tunnel.manage`; only a
direct session probes or calls a registration. `host.call`
`params` must be an object when present (absent/`null` means no
params): a non-object is `invalid_request`, never dropped with
the bare RPC forwarded. Registration
management inside the channel (`host.add`/`host.update`/`host.remove`/
`host.list`) stays available under the qualified producer below.
Saving a host grants no reverse access.

A producer that registers a host through a routed API is qualified on B as
`route:<B principal>:<A serverId>:<A producer>`, with each component percent-encoded. This namespace belongs to the authenticated link
principal. An ordinary direct B consumer does not become that producer by supplying a source key.
The optional `server_info.sourceId` reports this producer identity separately from the authenticated admission principal; direct sessions omit it. The forwarding daemon asserts the origin in the channel envelope (`originServerId` + `originProducer`, both or neither, 128 bytes each; `null` counts as absent on either field, as it does for the envelope's `sessionPermissions`, so both null is no assertion and one null beside a value is refused); B qualifies it under the link principal at channel admission, a channel never silently changes producer, and `host.add` inside the channel registers under the qualified producer.
Trusted server plugins retain the authority of their runtime; they are not sandboxed by this feature.

## Delegating agents

Agent MCP discovers destination IDs with `list_hosts`. The 25 tools marked `serverId`
in [mcp.md](mcp.md) — agent create/list/inspect/logs/cancel/archive/prompt/switch/queue/rewind/fork,
provider list, permission respond, workspace create/list/status/run-script, and the six schedule tools — accept
`serverId`; omission selects the calling daemon. Remote `create_agent` requires `provider` and a `cwd` on the
destination (`model`/`modeId` are optional and take destination defaults; `workspaceId`,
when given, is a destination workspace). Caller filesystem defaults apply only on the
calling daemon. Prompting a remote child acknowledges acceptance and uses the existing idle wait for
finish notifications. Remote `list_agents` has no caller-directory default and no `cwd`
filter; it lists the destination's agents (archived/background only when asked).

The parent’s Subagents track shows qualified children across connected hosts. Opening a child uses
the ordinary conversation on the destination's session. The runtime selects among that host's
connection candidates, including direct connections and routes discovered through another daemon.
Adding a direct connection to a discovered host adds another candidate. If no candidate connects,
the destination workspace keeps its existing disconnected or reconnecting behavior.

Finish notifications name the destination server and child agent. The caller's daemon owns durable
subscription intent and restores observation through the same routed wait and permission observation
used during ordinary operation. Restarting the caller's daemon does not imply that a remote child
stopped. Three failed remote observation attempts end the subscription with a notification that the
child could not be observed and its status is unknown. This does not prove the host is offline: remote
RPC failures also prevent observation. Attempts use capped backoff; a connection still
in progress does not spend that budget. A confirmed removed registration reports host unavailability
immediately through the same path. Neither notice claims the child finished. Intent remains stored
until the parent accepts dispatch, then is consumed; reconnecting does not restore that watch. The
parent decides whether to inspect the child or delegate again.

A definitely unsent prompt returns a tool error and creates no notification. An ambiguous prompt
response retains the pending intent because the destination may have admitted it; its observer stays
guarded until the child is seen running, so a prompt that never landed reports nothing. A confirmed
missing child reports unavailability. Observers in several processes may watch one intent; dispatch
carries a stable `messageId` derived from the subscription, so the durable prompt receipt admits one
notice and the other observers stand down. Live observers per executor are capped at 1024, the
registration cap: a legacy or hand-written store holding more intent resumes up to the cap and
queues the remainder FIFO, promoting each as an observer finishes. Excess intent stays in the store
until its observer consumes it; it is neither dropped nor spawned unboundedly.

Remote creation and local subscription persistence are separate commits. A failed local write reports
failure even if the destination already created the child; inspect it before retrying creation.
See [finish notification lifetime](agent-lifecycle.md#relationships) for registration, acknowledgment,
and duplicate-delivery semantics. Concurrent prompts gain no turn attribution.

## Connections and recovery

The Rust host-link manager (`crates/agents-host-link`) owns each connection attempt, including a fresh
SSH process; target grammar validation lives in the `agents-host` kernel helpers. SSH reaches an
already running daemon. The SSH argv is a plain `-W` pipe: agent and X11 forwarding, local
commands, and connection multiplexing are disabled on the command line, so user ssh config
cannot widen the link. The link manager owns physical reconnect and keepalive; the registry
retains configuration, identity acceptance, and recovery status. Unreachable registrations remain saved. Identity is pinned when discovered. Self and duplicate
registrations remain inspectable; a changed destination requires explicit identity replacement.

Both daemons advertise `connectedHosts`. The link requires `dottedRpc` from the destination.
When the destination advertises `hostMultiplexing`, forwarded calls ride virtual-session
channels scoped to caller ∩ link grants. A destination without it cannot attenuate, so a
plain frame is sent only when the caller already covers every link-principal grant (nothing
widens); otherwise the call fails locally with `permission_denied` and no frame is sent.
`agent.subscribe` is never forwardable — remote finish observation polls `agent.list`
instead of subscribing on the shared physical session.
A completes capability and pinned-identity checks on each physical recovery before forwarding. There is no local fallback. An older daemon continues to serve existing local
operations; a destination without `dottedRpc` is retried with capped backoff, so it comes online once updated. Self, duplicate, changed-identity, and
authentication failures stay in `error` until an update changes the connection, `enabled`, or
`replaceIdentity`, or A restarts.

There is no long-lived routed API object to dispose: each forwarded call is one allowlisted RPC
over the shared physical link, scoped by its channel envelope. Connection loss fails in-flight
calls with an outcome-unknown error naming the registration; inspect the destination before
retrying a mutation. Mutations are not automatically replayed. Multiplexing changes only the
transport: ordinary permission RPC codes pass through unchanged.

Forwarded-call deadlines are per RPC. Prompt RPCs time out after 30s with outcome unknown.
Long RPCs — `agent.run`, `agent.queue.promote`, `agent.provider.switch`,
`agent.fork`, and `agent.timeline.rewind`, whose responses wait for a turn to settle, plus
`workspace.archive`, `workspace.unarchive`, and `workspace.recovery.restore`, which cascade
into agent teardown and git worktree removal/recreation, `workspace.create`, which may cut
a native or plugin-managed worktree, `workspace.git.status`, whose destination git
subprocesses can outlive 30s on a large repository (the CLI allows it 60s routed, and
600s for `workspace.create`), `workspace.script.run`, which answers when the
script settles under its 120s destination bound, `provider.list`, whose
catalog probes settle under the destination catalog-refresh timeout (120s by
default), `agent.list` and `workspace.list`, which refresh external state on
the destination (merging records a secondary process created, changed, or
deleted, with `workspace.list` also deriving `forgeWeb` per workspace),
`agent.create`, `agent.archive`, and `agent.delete`, which do
provider/process/filesystem startup or teardown work and can queue behind an
agent's operation lock, the flock-bound schedule mutations
(`schedule.create`, `schedule.update`, `schedule.pause`, `schedule.resume`,
and `schedule.delete`; `schedule.list` stays a prompt read) and
`agent.detach` / `agent.attention.acknowledge`, `agent.mode.set` and
`agent.model.set`, which apply to the provider and persist the record, and
`agent.skills.get_status`, `plugin.list`, and `plugin.logs`, which queue
behind destination skills convergence / plugin process state — have
no per-call deadline: a healthy long operation must not be misreported as a timeout. They are
bounded by the link instead; the keepalive declares a link with no inbound frame (pongs
count) inside the keepalive timeout dead, drops it, and fails in-flight calls with outcome
unknown. `workspace.labels.list` is exempt in the deadline table on the same
external-state-refresh grounds, though it is not forwardable today, so the
table stays aligned with the destination long-RPC set if it becomes
forwardable. That alignment is drift-tested: every forwardable RPC the
destination classifies as long is exempt, and every other forwardable RPC
keeps the 30s deadline.

Text session envelopes carry a channel identifier. There is no binary routing: the daemon
ignores a few binary frames (no terminal or file-transfer surface in this core) and closes
the socket (1003) past 16 frames / 1 MiB cumulative, and forwarded calls
are text JSON under the 100 MiB message limit. That limit applies
after admission: an unauthenticated socket is accepted with a
64 KiB frame/message framing cap, so a declared oversized frame is
rejected on its header before any credential is presented, and
admission raises the cap to 100 MiB (losing admission lowers it
again). Destination-supplied strings are likewise bounded before
use: at most 64 permissions of 128 bytes each, a 256-byte
`serverId`, and capped error code/message/reason strings.
Every inbound text frame on a link, correlated replies
included, charges its estimated parse expansion to the shared
parse budget (see [rpc-index.md](rpc-index.md)) before parsing;
a frame that does not fit drops the link outcome-unknown
instead of expanding unbounded, and the next call reconnects.
A correlated reply tree then charges a retained-reply budget
before handoff to its waiter — 256 MiB per link (the outbound
transport budget) and 512 MiB across all links (the shared
parse budget), charged at the estimated tree size — held
until the consumer has consumed and dropped the reply. A
reply that does not fit is discarded and that call alone
fails `resource_limit` with outcome unknown (the destination
already ran the RPC); the link stays up. One maximum-size
string-heavy reply, such as a full timeline page, fits the
per-link budget with headroom to spare.

Host links cap saved registrations, simultaneous channels, handshake lifetime, in-flight calls,
and queued outbound frames/bytes. A forwarded frame's serialized bytes are reserved against the
per-link outbound budget before the frame is admitted or serialized, and the caller's params are
moved into the frame rather than cloned; the daemon likewise charges its `host.call` params clone
against the inbound budgets before making it. A frame that does not fit fails `resource_limit`
with nothing admitted, evicted, or queued. On the destination, virtual channels reserve against the
physical socket's single 64 MiB outbound budget, shared with the physical session — 64
channels cannot each buffer a full budget behind one slow consumer. A channel that trips the
shared budget closes alone (the destination reports
`{type:"session",channelId,closed:true,reason:"outbound_budget"}` on the physical socket,
best effort) without closing siblings or the saved link; its registration is removed, so
the next envelope re-admits it fresh. The forwarding link handles that frame by failing
the channel's in-flight calls outcome-unknown and dropping its local channel tracking,
so no forwarded call hangs on a dead channel and the next call re-admits it. Local
channel eviction under the cap closes only idle channels; when every tracked channel
has a call in flight, a new channel's call is refused `resource_limit` instead of
aborting another producer's call. The same unregistration happens on any channel
forwarder exit (channel close frame, physical queue refusal), so fan-out never targets a
dead channel. Routed sessions release resources on disconnect.
