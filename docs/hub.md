# Agents Hub relationship (planned)

> **Status: relationship not ported yet.** This document is the design
> contract for the follow-up port. No Hub enrollment, login, or wire
> connection runs in the Rust core today. Two local slices do run
> without any Hub relationship existing: `workspace.title.set.request`
> (`workspace.manage|hub.execute`, feature `workspaceTitleSet`), and
> typed service principals (feature `daemonServicePrincipals`): a
> pairing invitation can mint a `service` principal with an opaque
> `externalSubject`, and a service session cannot manage its own
> access — no self-revoke, no minting a replacement service
> principal — while device principals minted by that service principal stay
> manageable with `access.manage` (no stored linkage ties them to it) (see [permissions.md](permissions.md#principal-kinds)).
> That is the principal shape a Hub relationship would authenticate
> as; enrollment, login, and wire hosting remain unported.

Everything below this status note is the planned contract, written
in the future tense of the port: the commands are the planned
`agents hub …` surface, and none of them exists in the CLI today.

The planned Hub relationship is an explicit opt-in connection from
one agents-core daemon to one Hub. Running a daemon does not register
it with a Hub. The relationship would begin only when a user runs
`agents hub connect [url]` from the daemon machine with an explicit
API key or matching stored CLI login.

The human CLI login and daemon relationship are separate identities. `agents hub login [url]` stores a durable organization-scoped CLI credential keyed by normalized Hub origin under `AGENTS_CORE_HOME`. Interactive login optionally connects the local daemon, then points to the Hub UI for trigger configuration; it does not scaffold or deploy configuration. `agents hub init` would be the explicit triggers-as-code scaffold: it writes one self-contained organization trigger under `.agents/triggers/`, validates it through the trigger API, and optionally installs it. `agents hub deploy` validates and installs every trigger in that directory; passing `--project` keeps deploying the legacy project bundle instead. `agents hub export [directory]` writes the active organization's current triggers in the same layout, using the active login unless another Hub or API key is selected. `agents hub run` dispatches a `manual.run` trigger through `POST /api/v1/manual-runs`, which takes inputs and prompt as one string; the CLI rejects what Hub would silently read as prompt text. Origin resolution would use explicit command input, `AGENTS_CORE_HUB_URL`, then the active login. There is no default Hub origin yet: hosting is an owner decision still to make, and the upstream `https://hub.paseo.sh` default is not inherited. Connect uses exact-origin authority to request a one-time enrollment token, then passes only that token to the daemon. The daemon generates and persists its own relationship credential.

## Connection and authority

The daemon enrolls over HTTP(S), then opens and maintains a direct outbound WebSocket to the Hub.
The Hub would never discover or acquire the daemon through a relay. A relay, if ported, remains an optional
encrypted path for normal clients and has no role in Hub enrollment, authentication, dispatch,
or reconnects.

The daemon persists a relationship ID and private connection credential before enrollment. The
relationship is independent of its current transport, so a future transport can replace the direct
WebSocket without pairing again. The current foundation supports one Hub relationship per daemon.

Normal authenticated daemon sessions may manage the daemon's Hub relationship and permissions.
Hub connections have no daemon permissions by default. Connecting gives Hub machine identity and
presence but no execution authority. The `hub.execute` permission lets workflows triggered from
GitHub, Slack, Discord, Linear, and other integrations create workspaces and run agents. Grant it
during interactive login or later with `agents hub permissions grant hub.execute`. Relationships
created before this split migrate their legacy execution scope to `hub.execute`. Hub sessions cannot
manage their own relationship or permissions.

## Session grants and agent operations

Hub uses the same authenticated, resumable Session protocol as other clients. Its persisted
`hub.execute` permission authorizes ordinary agent creation, workspace titling, messaging,
cancellation, archival, agent/workspace observation, timeline subscriptions, workspace recovery,
and schedule listing/mutation (`schedule.list` and
`schedule.create/update/pause/resume/delete`; see
[permissions.md](permissions.md) for why deferred execution rides
the same grant, and why routed schedule calls over a host link
instead require `automation.manage`). This authority is
daemon-wide; it is not limited to agents created by that Hub. Daemon configuration, terminals,
browser control, and permission management still require their own permissions. See
[permissions.md](permissions.md).

Creating an agent may create a directory workspace. The same `hub.execute` session can title that
workspace through `workspace.title.set.request` without `workspace.manage`.

Clients using this contract check `server_info.features.hubAgentRpc` and
`server_info.features.agentRequestReceipts` once. An older host must be upgraded; do not silently
fall back to creating a fresh agent when continuation was requested. This daemon advertises
`agentRequestReceipts` and `workspaceRequestReceipts`: prompt receipts (the `messageId`
on `agent.prompt.request`, see [agent-lifecycle.md](agent-lifecycle.md)) and the agent/workspace
creation keys below are implemented.

Hub owns conversation keys, trigger policy, execution records, and the mapping to workspace/agent
IDs. None of these routing concepts are part of the generic daemon RPCs. Creation accepts ordinary
provider configuration, exact MCP tool policy, environment, and workspace/worktree selection.
Private session configuration is persisted for recovery and is not exposed in agent snapshots.
Provider controls remain provider-native; see [providers.md](providers.md).

`agent.create.request` `idempotencyKey` identifies one creation operation. With a key, omit
`prompt` (the initial-prompt field; `initialPrompt` is not an
`agent.create` field and a non-null value is rejected, not ignored),
persist the returned agent/workspace identity, then deliver the prompt
using `agent.prompt.request` with a stable `messageId`. Request IDs
correlate individual attempts;
creation keys and message IDs identify the operation across attempts. A creation key is daemon-wide;
a message ID is scoped to its agent. Reusing either with different arguments is a conflict.
`workspace.create.request.idempotencyKey` provides the same creation guarantee for directory and
worktree workspaces, including native worktrees (`kind: "worktree"` with `worktreeSlug`): the
receipt is journaled before `git worktree add`, so a retry returns the same workspace without
cutting a second checkout, and an interrupted creation finishes by adopting the checkout it
already cut. Check `server_info.features.workspaceRequestReceipts` before using it.
Workspace creation keys and agent creation keys have separate namespaces. The app keeps these keys
for the lifetime of a draft and reuses the first message ID after failures. Every create field is
part of the key's payload — for agents: provider, cwd, `systemPrompt`, `modeId`, `model`,
`thinkingOptionId`, `title`, `providerOptions`, `mcpServers`, `internal`, parent agent,
`workspaceId`, `background`, `autoArchive`, and `notifyOnFinish`; for workspaces `background`
(and the MCP caller's parent workspace) — so reusing a key with any of them changed conflicts. Map-valued fields hash
canonically, so key order inside `providerOptions`, `mcpServers`, or workspace metadata is not a
difference. The receipt journal is shared by every core on the home: a key first used through the
daemon answers the same workspace to `agents workspace create --idempotency-key` run locally, and
the reverse.

The daemon journals the assigned agent ID before creation. Concurrent retries share one operation,
and a retry after a lost acknowledgement or restart returns the durable agent without creating a
workspace or starting a turn. Deleting that agent does not make its old creation key reusable.
Confirmed message delivery is also journaled, so retrying its message ID does not submit it again.
A direct send (one without `sourceAgentId`) rejected before its prompt is handed to a run, for
example because the agent could not be loaded or the requested mode could not be set, leaves no
receipt, so retrying its message ID submits it. A failure during or after run startup is treated
as an unfinished delivery.
An unfinished delivery after restart reports `agent_request_outcome_unknown`: a provider can have
accepted a prompt before the daemon recorded success, so automatic resubmission could duplicate
work. Inspect the agent before choosing a new message ID. Receipts contain identity and request
hashes, never prompts, environment values, or credentials.

Before messaging an archived workspace, call `workspace.recovery.inspect.request`, then
`workspace.recovery.restore.request` and await success. The native message handler unarchives the
agent and loads its persisted provider session. A Hub message is a direct send (no `sourceAgentId`), so `activeTurnBehavior: "steer"` uses the provider's native steering and interrupts the running turn when that provider cannot steer, and `activeTurnBehavior: "queue"` waits for the running turn to end when the host advertises `server_info.features.nonAgentMessageQueue`.
Execution completion and arrival-specific output authority remain Hub responsibilities.

There are no `hub.execution.*` RPCs in this daemon's dispatch (see
[rpc-index.md](rpc-index.md) for the full method set): continuation work uses the ordinary
RPCs above. `hub.execution.*` survives only as a legacy persisted scope string that migrates
once to `hub.execute` when a Hub relationship loads (see [permissions.md](permissions.md)).

## Disconnect and revocation

Normal socket loss reconnects the active relationship with bounded exponential backoff and jitter.
Daemon restart loads the same relationship and credential and reconnects without another enrollment
ceremony.

Hub authentication rejection or close code `4403` permanently revokes the local relationship. The
daemon deletes its credential, stops reconnecting, and retains only the relationship ID, Hub origin,
scopes, and a sanitized reason for status reporting.

`agents hub disconnect` disables socket reconnect and execution authority before making one bounded
remote revocation request. The daemon then removes the local relationship whether the request
succeeds or fails. A failed request returns a warning that server-side revocation may remain pending.
`--force` skips the remote request. Legacy persisted `disconnecting` records are removed on startup;
the daemon does not retry revocation in the background.

`agents hub logout` removes only the active human CLI credential and preserves credentials for other origins. Interactive logout inspects and optionally disconnects a same-origin daemon before deleting the login; a failed requested disconnect preserves the login. JSON and noninteractive logout never prompt or disconnect implicitly.

## Cross-repository compatibility

No consumer implementation exists for this core yet. In the upstream
project the consumer lives in Paseo Cloud, which owns its copy of the
Hub wire schemas with no runtime or build dependency on the daemon;
that split is the model for the port, not a live integration.
Cross-repository end-to-end verification would separately build a
source checkout and exercise the real daemon, CLI, direct WebSocket,
Hub service, and Postgres. That compatibility fixture is not a package dependency or fallback implementation.
Its `hub-e2e` ACP provider accepts only exact tool names on the injected `hub` MCP server. Other
custom ACP providers remain unsupported for unattended preapproval.
