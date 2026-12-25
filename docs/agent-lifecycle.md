# Agent lifecycle

How an agent is created, runs, becomes a subagent, and gets archived. The core owns lifecycle and archive; clients own presentation (tabs, lists) and must not invent lifecycle state of their own.

## States

```
initializing → idle → running → idle (or error → closed)
                 ↑        │
                 └────────┘  (agent completes a turn, awaits next prompt)
```

Each live agent in the orchestrator (`crates/agents-core/src/orchestrator.rs`) carries a `lastStatus` of `initializing`, `idle`, `running`, or `error`. `closed` is the persisted, resumable state for an agent record that has no live provider runtime. State transitions persist to disk and stream to subscribed clients via WebSocket.

## Daemon restart recovery

Restart recovery is off by default. Enable `agents.resumeOnStartup` in
`config.json` to resume interrupted agents after graceful shutdown or a crash. The daemon
reopens the saved provider conversation and settings, then sends `Resume working.`. Customize
the prompt with `agents.resumePrompt`.
Disabling recovery consumes pending intent; enabling it later does not revive old work.

Only agents recorded as running qualify. Idle and initializing agents stay inactive. Archived
agents or workspaces, private helpers and Hub-owned executions retain their own lifecycle.
Explicit creation environment overrides are saved with the agent and reapplied when reopening.

Startup chooses candidates before anything else reads or repairs persisted running state, then
opens connections and resumes every candidate in the background. Resume turns and restored-queue
dispatch share a cap of four concurrent provider runs; further candidates wait in order and
still run. A provider that is slow to reopen
holds back only its own agent; a failed reopen is logged. Graceful shutdown records intent before
closing runtimes.

This is best-effort continuation. A crash between saving intent and dispatching a prompt can lose
or repeat a continuation. Provider resume owns conversation restoration; there is no recovery retry
loop or exactly-once turn guarantee.

## Runtime residency

An unarchived agent may be `closed` without being deleted or archived. Closing releases its provider
processes and subscriptions while retaining its core identity, persistence handle, timeline,
workspace, labels, title, usage, attention, timestamps, and parent relationship. Opening or prompting
the agent runs through `ensureAgentLoaded()`, which resumes the durable provider session under the
same agent ID. Resume does not read provider history when the agent already has a timeline;
see [owned history](timeline-sync.md#owned-history).

Reload releases the old runtime before resuming its durable session: an idle provider process can
still own an exclusive writer. A close failure retains that runtime for cleanup and blocks the
replacement. Once closure succeeds, a failed resume leaves the durable agent closed and retryable.

Idle resumable runtimes are collected after one hour without activity, checked once a minute.
Collection releases the process and preserves the agent record, conversation, relationships, and
provider session. The next prompt resumes that session. Set `agents.idleRuntimeCleanup: false` in
host config to disable automatic collection. The setting is re-read on every sweep and again
before each close, so disabling it mid-sweep stops further collection. A close already
started finishes. Re-enabling keeps the existing idle timestamps.

Foreground runs, permissions and responses, queued deliveries, lifecycle operations, and working
managed or native descendants prevent collection. Outstanding local or remote finish subscriptions
also protect their caller, including registration, recovery and notification dispatch acknowledgment.
An idle managed child can still own background work.

The daemon baseline always applies. An optional provider `canStopRuntime()` adds a veto: false,
errors and timeouts retain ownership, while true cannot override daemon blockers. Without a provider
check, the baseline decides collection after the same one-hour idle period. Once protected work
finishes, a fresh idle hour starts. There is no deadline that overrides a veto.

The orchestrator (`collect_idle_runtimes`) owns the clocks, eligibility policy, and sweep.
The fresh-hour clock after a blocked sweep is in-memory; a restart re-derives eligibility from
the record's activity timestamp.

The collector rechecks daemon state after the asynchronous provider probe, inside the
per-agent operation lock, and closes without interrupting anything. A prompt admitted before
closure (queued, dispatching, or holding the operation lock) prevents collection. A prompt
arriving after closure starts waits for release and resumes the saved session.

Provider checks follow the signals their runtimes expose:

- Claude uses its process-local background roster and pending completion notifications. A fresh
  process starts empty. CLI 2.1.292 or newer is known to support the roster; older binaries must
  demonstrate support by emitting one. Unknown versions stay resident until then.
- Codex vetoes while a foreground turn is active or a server approval request is pending —
  the signals the session already tracks. Background terminals are not ported yet, so they
  cannot veto; a Codex runtime owning one can still be collected.
- OpenCode vetoes while an execution is active (the turn loop runs until `session.idle`) or a
  permission is pending. PTY/shell/inbox inventories are not checked.
- Pi checks streaming, compaction, pending replies, and adapter-owned operations. Known native
  subagent signals also protect their parent through the daemon's subagent store.
- OMP additionally requires `get_state.isSettled: true` and `hasPendingAsyncWork: false`.
  These protect jobs with unsuppressed completion delivery, pending deliveries, queued result
  injection, and admitted or scheduled continuations that can re-wake the session. Older OMP
  runtimes without either field stay resident. These signals are not an inventory of arbitrary
  processes.
- ACP vetoes while a foreground turn holds the session's incoming stream, or a permission /
  server request is pending. This client advertises no terminal capability, so there are no
  ACP terminals to check, and processes launched internally by the provider are not inspected.

These checks do not discover arbitrary detached processes or work hidden by third-party
extensions. A provider plugin adds its own veto through the runtime safety contract in [plugins.md](plugins.md).

A provider runtime can still die on its own — crash, OOM kill, host suspend. Work the agent parked
inside that process dies with it: Claude Code's background Bash shells, `Monitor` watches, and
workflows all live in the CLI process, and the completion notification that would have woken the
agent never arrives. A runtime that dies mid-turn is reported by whatever is draining its stream.
Between turns nothing is watching, so the agent can sit at `idle` looking healthy while its
background work is gone; the death is only observed when the next prompt arrives. That prompt must
not be sacrificed to the dead process: Claude checks whether its child already exited before
sending, respawns it with `--resume` for the same session, and clears the dead process's
background-task roster (a fresh process starts empty; resume reconcile frames rebuild whatever it
still knows). The parked background work itself is still lost — respawn restores the conversation,
not the shells/watches/workflows that lived in the old process. OMP relaunches from its session
file on the next prompt; the unfinished turn is lost.

### Cancellation

Provider interruption is idempotent at the `AgentSession` boundary. It resolves when the prior
foreground turn can no longer run, including when the provider reports that it is already idle. It
rejects only when the provider may still own the turn. Provider adapters translate native errors
into that contract; lifecycle callers do not interpret provider-specific errors.

After an acknowledged interrupt, the manager settles the captured run even when no terminal event
arrives or the run was still waiting for its provider turn id. The captured run token prevents an
older cancellation from settling a newer turn. A Stop captures the session and machine turn it
aims at and rechecks both after persisting the queue hold and after the provider interrupt: if
that turn settled and a newer one started during either wait, the Stop reports nothing interrupted
(or, once the provider cut landed, leaves the newer turn's machine and record alone) instead of
cancelling the newer turn. If interruption is rejected or times out, the agent
keeps its active foreground turn and replacement, reload, rewind, and Stop report the failure.
Accepting new work after an ambiguous interruption would create a split-brain session.

## Relationships

Agents can launch other agents via the agent-scoped `create_agent` MCP tool. Agent-scoped creation is always asynchronous and always stamps `agents.parent-agent-id`, pointing back at the caller. Omit `workspaceId` to use the caller's workspace, or pass an existing workspace ID returned by `create_workspace`. Placement never changes parentage.

- **Subagents** — exist as part of the creating agent's work, appear in that agent's subagent track, and are archived with it.
- **Detached agents** — stand on their own after an explicit detach transition, do not appear in the former parent's subagent track, and are not archived with it.

Parent archive detaches a subagent instead of archiving it when either condition holds:

- The child belongs to another workspace.
- The child is currently open in an agent tab.

All other children archive with the parent. After the workspace layout hydrates, the client marks
every managed subagent present in its tabs with `agents.open-agent-tab.<client-id>=true` (the legacy `paseo.open-agent-tab.<client-id>` spelling is still read) through the
generic agent metadata update. This includes background and restored tabs; navigation does not own
the marker. Closing a tab sets that client's label to `false`. Any `true` client label keeps the child
open. Detach clears the parent and every open-tab label. The surviving child therefore becomes a
normal root agent immediately, and closing its still-open tab archives it.

Agent-scoped workspace creation records the caller's workspace as `parentWorkspaceId`.
This is informational ancestry for future workspace grouping. It does not change placement,
visibility, status, or archive behavior. Archiving a parent workspace preserves its children's
records and parentage. Unscoped creation and existing workspaces have no parent; ancestry is
never inferred from directories, projects, or Git branches.

Runtime ownership is resolved from explicit workspace ID and caller context, never from `cwd`. Workspace creation is a separate operation with `local | worktree` isolation; agent creation reuses that workspace unless a new workspace is explicitly requested.

> **Target contract — setup workflow not implemented.** There is no
> workspace setup workflow, Setup panel, per-command setup snapshot, or
> combined setup log in this core today, and no configured-terminal
> launch for setup to precede (terminal/PTY execution is not ported;
> see [data-model.md](data-model.md#runtime-only-terminal-sessions)).
> The paragraph below is the upstream design a future setup unit must
> meet; do not build a client against it yet. What exists today is
> only the named `package.json` script runner (`workspace.script.run`
> / MCP `run_script`), which runs one script on demand and returns its
> capped stdout/stderr — it is not a setup phase and runs nothing at
> workspace or agent creation.
>
> Setup belongs to the workspace, including combined workspace-plus-agent creation and the supported agent `worktree` request. Run setup through the workspace workflow before launching configured terminals or scripts. Setup output is read in the Setup panel from per-command snapshots; never produce setup chat timeline rows or concatenate command logs. Legacy agent `git`/`worktreeName` inputs and hidden MCP worktree placement are rejected with workspace-creation guidance. Existing wire schemas retain an empty combined-log string for parsing compatibility.

Users can also detach an existing subagent from the subagents track. Detach is deliberately a manual lifecycle gesture, not an agent-facing MCP tool. It removes the parent and open-tab lifecycle labels: it does not stop, archive, move, or restart the agent. The agent keeps its current `cwd` and `workspaceId`, leaves the former parent's track, and behaves like a root agent for tab close, workspace activity, and future parent archive.

`notifyOnFinish` defaults to `true` for agent-scoped creation and prompt follow-ups because most delegated work needs to report back to the creating agent. Set it to `false` for explicit reporting or no completion callback. The setting persists on the agent: `agent.create.request`, `agent.prompt.request`, `agent.run.request`, MCP `create_agent` / `send_agent_message` (local and `serverId`-routed alike), and the CLI `--notify-on-finish` / `--no-notify-on-finish` pair on `create`/`run` (including `run --agent-id`, local and daemon-routed alike) all apply it, a later prompt omitting it keeps the stored value, and an explicit `true` re-enables. The finish notice is dropped when the parent no longer exists or is archived, and when the core stopped and restarted after the child's turn settled — it never queues for a gone parent or wakes one in the new epoch.

Agent-originated messages and automatic notifications share a recipient-daemon delivery module. The daemon saves a queued message, then acknowledges it with a receipt, before provider dispatch. The module keeps one ordered queue per recipient, and the recipient reads its prompts in the order the daemon admitted them. Nothing overtakes an older queued message. A prompt takes its place when the daemon admits it, even while the provider is still starting an earlier turn, and a message stays in the queue until the turn that carries it starts. The turn has started when the agent manager acknowledges the run start; a turn that fails after that point is not delivered again.

Any sender picks `queue`, `steer`, or `interrupt` with `activeTurnBehavior`. Agent senders and finish notifications default to `steer` (falling back to `queue` on providers without `steerActiveTurn`); non-agent senders (app, CLI, plugins, Hub, top-level MCP) default to `interrupt` (or `steer` in composer settings). Each kind of prompt is released this way:

- **`queue`** waits for any running or starting turn (including compaction) to end on its own or fail, then delivers the queued prompts together. The daemon releases it when it observes the recipient settle; a two-second timer also retries. On an idle recipient, agent messages wait two quiet seconds (steady arrivals cannot hold that window open past ten seconds); a non-agent queued message skips that quiet window and starts a turn at once. A non-agent queued message is sent unwrapped when dispatched alone, and in a `kind="user-message"` envelope when it shares a prompt with other messages.
- **`steer`** from an agent sender enters the running turn without cutting it, carrying earlier agent-queued messages ahead of it while leaving human-queued items untouched in the queue. Finish notifications batch across the two-second quiet window before steering so parallel completions arrive together. If the provider cannot steer (`canSteer` is false, e.g., ACP agents) or rejects steering mid-turn without ending the turn, the daemon keeps the message queued until the turn ends rather than interrupting it.
- **`interrupt`** is dispatched at admission the same way, replacing the running turn and carrying earlier non-human-queued messages ahead of it.
- **A person's direct prompt** (`steer` or `interrupt` from app, CLI, plugins, Hub, or top-level MCP) runs immediately by itself and does **not** sweep queued messages. Queued messages stay intact in the queue track and dispatch once the turn settles, unless the queue is behind a staged provider switch (where the switch queues behind items meant for the current provider). When a non-command, non-resume direct human prompt succeeds on a held queue (after Stop or a refused start), it reopens the held queue so remaining queued items resume after the turn ends.
- **Stop** (the stop button, Escape, `cancel_agent`, a Hub interrupt) starts nothing. Messages admitted before the Stop are held, not dropped, including an interrupt whose turn had not started yet. Held items wait until reopened by a direct non-command prompt, a newly admitted message, or explicit Send now (`promote`). A queue step or dispatch decided before the Stop is void, and the queue is held again when the message that reopened it is withdrawn. A replacing prompt, a reload, and a rewind are not a Stop. Neither is `cancel_agent` on a recipient with no running or starting turn: it stops nothing, reports that it canceled no run, and a queued message keeps its quiet window.

The admission receipt carries the applied behavior and a `guidance` text for the sender. The text comes from two facts known at admission: whether the recipient has a running turn, and whether its provider can steer (the session's `can_steer_active_turn`; ACP and one-shot CLI sessions cannot). Guidance for a message queued behind a running turn tells the sender to send a short `steer` or `interrupt` follow-up instead of resending, because an agent follow-up carries earlier agent-queued messages ahead of it. A `steer` that stays queued (non-steering provider, refused receipt transition, or a failed steer attempt) keeps its admitted `behavior` and its guidance notes that it waits until the turn ends; a held queue and a duplicate `messageId` get their own guidance instead of a dispatch claim. The MCP `send_agent_message` result (local, and routed from the destination payload — `null` from an older daemon), the WebSocket `agent.prompt.response`, the daemon-routed CLI `run --detach` output, and the connected-host path (which forwards the `agent.prompt` payload verbatim) all relay this one text.

Older CLIs and connected hosts send an explicit `steer` for every default agent send. The daemon reads an agent sender's `steer` as `queue` unless the client advertises the `agent_active_turn_behaviors` capability. A new client talking to a daemon without `server_info.features.agentActiveTurnBehaviors` sends no behavior for `queue` and refuses a `steer`. A new client talking to a daemon without `server_info.features.nonAgentMessageQueue` refuses a non-agent `queue` before sending.

A command the provider accepts out of band is the one exception to admission order: it runs alone without ending the turn. A queued command runs ahead of older messages, and a `steer` or `interrupt` that runs this way takes no queued message along. A person's command leaves the queue where it is. A prompt is a command when it starts with a slash and a name that has no second slash, so `/compact` is one and `/tmp/build.log is stale` is plain text.

One provider prompt has one session mode. A batch released by a steer, an interrupt, or a person's prompt uses the latest explicit choice in it, the person's own first. Queued messages with conflicting choices keep separate ordered dispatches.

**Provider switch wire:** gate on `server_info.features.providerSwitch`. The request is
`agent.provider.switch.request` with top-level `agentId`, `provider`, a required non-empty
`prompt` (or its `message` alias — exactly one of the two, a supplied blank alias never falls
back, and `agent.prompt.request` applies the same rule; there is no default continuation
prompt), and optional `model`, `modeId`,
and `thinkingOptionId` (a present-but-blank setting is `invalid_request`, never silently dropped;
the same blank rejection applies to `agent.create` `model`/`thinkingOptionId`). It needs `workspace.write|hub.execute`. `activeTurnBehavior` absent/`null` or
`"direct"` inserts the switch behind items queued for the current provider, `"queue"` appends
behind everything already queued, and `"interrupt"` admits direct then promotes the switch
(preflight, interrupt the running turn, dispatch in queue order); `"steer"` and any other value
are `invalid_request`, because a switch cannot enter a running turn. A client-supplied
`messageId` is ignored — the core generates the queued message id. The response is
`agent.provider.switch.response` with `payload: {agentId, accepted: true, queued, messageId,
provider, finalText, error, code, canceled, requestId}` (`finalText`/`error`/`code` null and
`canceled` false while queued; a dispatched switch that settled carries its outcome, like
`agent.run`). Mid-turn admission acknowledges at once with `queued: true`; on an idle
agent admission dispatches synchronously, so the response can wait for the switch turn to settle
and reports `queued: false`. A pre-swap failure (unknown or unavailable target) answers
`rpc_error` code `provider_unavailable` and the switch message stays in the held queue. The same
operation is `agents switch <agent-id> <provider> --prompt <text>` on the CLI and the
`switch_provider` MCP tool (which also accepts `serverId` routing; the RPC is host-link
forwardable under `workspace.write`). The switch message carries the target provider and settings (model, mode, thinking option; an absent setting drops the
current provider's value instead of carrying it across), shares a prompt with nothing, and divides
the queue: what is ahead of it goes to the current provider, and it and what follows go to the
target. A direct provider switch queues right behind any items queued for the current provider so
those items dispatch first; a switch admitted mid-turn stays queued whatever the behaviour and
dispatches when the turn settles. Promoting the switch preflights the target (registered and
available) before cutting the running turn, then dispatches in queue order. A chat already on the
target takes the message and its settings as a plain prompt, with no marker and no handoff. A switch
`modeId` for a registered target is validated at admission against the target catalog with the
agent-creation rule (unknown mode is `invalid_request`, nothing queued, same- and cross-provider
alike), and re-validated at dispatch — live-session modes first on a same-provider switch — so a
restored row or a changed catalog cannot land on the driver default while the record claims a
typo; an unregistered target has no catalog to check and still queues, failing pre-swap at
dispatch with the batch held. A switch `thinkingOptionId` is validated against the target driver and catalog at dispatch and applied to the
live session (respawn/reconfigure per driver; Pi refuses a change on a live session) or at target
session creation; an undeliverable or undeclared id fails before the swap with the queue held,
instead of stamping runtime info the session never applied (see [providers.md](providers.md)). A
cross-provider switch builds the handoff from the timeline, creates the target session, swaps the
record (provider/config, persistence cleared), closes the old session, appends a `provider_switch`
timeline marker, and runs the prompt with the handoff prepended; the timeline user row keeps the
plain prompt. A switch that fails before the swap (unknown/unavailable target, target session
creation failure) keeps the message, holds the queue, and leaves the current provider untouched; the
reason is in the daemon log. A failure after the swap surfaces and does not resurrect the old
provider. Turn dispatch, switch execution, and archive/close/delete for one agent are serialized by
a per-agent operation lock. Lock order is workspace archive lane, then agent operation lock
(workspace archive cascades into agent archive), never the reverse: the autoArchive hook
archives its isolated workspace only after dropping the operation lock. Rewind journals its
intent to `rewind-intents/<agent>.json` before the provider call and again with the returned
handle before the record or timeline rows move; startup completes a `provider_done` intent
(adopt handle, retire rows) and discards a `prepared` one (rewind is fork-style, so the old
handle is still valid). Fork journals the new id in the receipt journal (`agent.fork`, scope =
forked id) before copying the timeline under it with strict appends, and deletes the journal
after the forked record is published, so a crash or copy failure never exposes a partial
history. The forked record is built from the source record re-read under the source operation
lock, so a provider switch that lands while the fork queues there forks the post-switch record
with the post-switch session's handle, never a mix of the two. Primary startup reconciles leftover
fork journals: no record means the copy never published, so the orphan timeline and journal are
deleted; a record means only the journal is
deleted. Secondary/read-only starts never reconcile, because journal-without-record is also
what a fork still copying in the primary looks like.

**Rewind wire:** gate on `server_info.features.timelineRewind`. The request is
`agent.timeline.rewind.request` with top-level `agentId` and `messageId`
naming a user timeline row, and needs `workspace.write|hub.execute`. The
response is `agent.timeline.rewind.response` with
`payload: {agentId, retired, requestId}`; subscribers refetch on
`agent.timeline.retired`. Semantics, provider support, and error codes are in
[timeline-sync.md](timeline-sync.md#rewind-retires-rows).

The queue is saved in `$AGENTS_CORE_HOME/agents-core.db` ([data model](data-model.md#agent-message-queues)),
and a message is saved before its receipt is sent. The queue
holds text only — there is no attachment upload or storage,
and a queued row carries no attachment references. Until
attachment storage lands (owner design), this host refuses a
non-empty `images`/`attachments` field on prompt-bearing requests with
`attachments_unsupported` before any receipt is claimed, instead of silently dropping it;
absent/`null`/empty stays compatible. Schedule create/update scan
recursively, so a field nested in the schedule target is refused
with its path too ([data model](data-model.md#3-schedule)). An empty message is refused, and a recipient holds at most 100
messages.

A message is marked `dispatching` before the provider can receive it and removed when the provider
admits it. A dispatch that fails transiently (busy/non-steering turn, run-start timeout, mode/RPC
error, or rejected start) returns the batch to the queue rather than deleting it; non-busy failures
also hold the queue until the next prompt reopens it. Only pre-dispatch unresolvable payloads (such
as missing local attachments) or rejected out-of-band commands are discarded so they do not block later messages.

Shutdown does not send the queue. It waits only for dispatches already in flight, and everything
else stays saved, held messages included. Closing an idle runtime keeps the queue. Archiving or
deleting the agent clears it.

Bootstrap restores queues before restart recovery resumes agents, and before finish subscriptions,
change-request watches, and ingress start. A held queue stays held. Other queues are sent, after the
resume prompt for an agent that restart recovery resumes. A crash can leave a message marked
`dispatching`, so the daemon looks for it in the recipient's history: a message found there is
removed, and one not found, or whose history cannot be read, is sent again.

**Prompt receipt wire:** `agent.prompt.request` accepts an optional `messageId` (1–256 bytes),
`activeTurnBehavior` (`queue` | `steer` | `interrupt`; absent, the sender kind decides), an
optional `senderKind` (`human` | `agent` | `system`; absent/`null` means `human`, and an
unknown or wrong-typed value is `invalid_request`, never silently read as `human` — the
kind decides the default behaviour above), and a
strict-boolean `notifyOnFinish` (applied to the agent before admission, under the same
`workspace.write|hub.execute` gate as the prompt), and needs `workspace.write|hub.execute`. The daemon awaits admission — queue admission plus the receipt
claim, and a steer attempt when the behaviour asks for one — then answers
`agent.prompt.response` with `payload: {agentId, accepted: true, messageId, status, behavior,
guidance}`, where `status` is `queued` (waiting behind a running turn or a held queue),
`dispatched` (handed to dispatch, or steered into the running turn), or `duplicate`, and
`guidance` is the admission guidance text above (relayed verbatim by MCP, CLI `--detach`,
and connected-host forwarding). Without a `messageId` the daemon
generates the queue id, writes no receipt, and otherwise behaves as before.

With a `messageId`, the core claims a durable receipt in `agents-core.db`
(`agent_request_receipts`, namespace `agent.prompt`, scope the agent id, key the `messageId`)
before dispatch. On queued paths the claim and the queue-row mirror commit in one SQLite
transaction, so a crash cannot leave an `admitted` receipt whose prompt never queued (a retry
acked `duplicate` for a prompt that never ran) or a queue row with no receipt. The direct
interrupt path has no queue row and claims `dispatching` up front, so a crash before the
handoff reads outcome-unknown. Queue mutations are abort-safe by phase: a task that panics or
is aborted after mutating the queue but before the provider handoff (taking a drain batch,
marking a steer row, withdrawing, admitting a message or switch, promoting) rolls the mutation
back — batch returned to the held queue, steer row unmarked with its behaviour restored,
withdrawn row reinserted, unclaimed admitted row withdrawn, claimed row kept held — and
re-persists after any detached sync from the aborted persist lands. An abort after the handoff
clears the dispatching marker and holds the queue (no automatic redispatch; the receipt stays
`dispatching` and a retry answers outcome-unknown) instead of wedging the queue track until
restart; the same drop-guard shape frees a schedule whose run task dies. The row holds a SHA-256 hash of agent + text + sender + effective
behaviour and the stored result, never the prompt. It moves `admitted -> dispatching -> completed`
as the prompt is handed to a turn and that dispatch finishes. A retry with the same id and the
same request is acknowledged as `duplicate` from the stored receipt and submits nothing, in this
process and after a restart, whether the receipt is `admitted`, `completed`, or `dispatching`
live in this process. The same id with a different request answers `message_id_conflict`. An id
left `dispatching` by a previous process answers `agent_request_outcome_unknown`: the provider may
have accepted the prompt before the daemon died, so inspect the agent and choose a new id instead
of resubmitting. A prompt rejected before handoff — unknown agent, empty text, invalid
`messageId`/`activeTurnBehavior`, full queue — leaves no receipt, so retrying its id submits it.
A lone dispatched prompt records its canonical user timeline row under the `messageId`; a prompt
joined into a multi-message batch or steered into a running turn records no row under that id.
Receipts are not deleted when an agent is archived, and a queued prompt withdrawn
before dispatch keeps its `admitted` receipt, so its id stays spent. Deleting an agent
deletes its own prompt receipts (the id is never reused); daemon-wide creation receipts
stay. Completed receipts are retained for 30 days: at primary startup, `completed`
receipts in the `agent.prompt`, `agent.create`, and `workspace.create` namespaces whose
`updated_at` is older than 30 days are swept (in batches), after which the key becomes
reusable — a retry with the same id and request executes again instead of answering
`duplicate`, and a creation key may be claimed by a fresh create. `admitted` and
`dispatching` receipts are never swept, however old, and neither are `agent.fork`
journal rows. The queue itself is durable: every queue mutation mirrors the recipient's queue into
`agent_message_queue_items`, and startup restores it (held queues stay held) and drains
non-held queues. Restore streams one recipient at a time from a light recipient list: a
corrupt queue row or receipt freezes only that agent's queue (persisted rows preserved,
admission refused) while other agents restore normally, and a queue whose mirror already
matches skips the restore re-sync. Only a store that cannot be opened or enumerated
freezes every queue. An `admitted` receipt found after a restart answers `duplicate` without
resubmitting; the restored queued copy is what dispatches. A receipted item left
`dispatching` by a previous process is dropped from the restored queue instead — its
outcome is unknown and it is never resubmitted blindly. Creation idempotency keys are covered by `idempotencyKey` on `agent.create.request` /
`workspace.create.request` (separate namespaces, assigned id journaled before creation;
see [hub.md](hub.md)), and the daemon advertises
`server_info.features.agentRequestReceipts` + `workspaceRequestReceipts`.

Finish notification intent has a separate daemon-owned lifetime. The finish-subscriptions module
persists caller, child, host, and ownership policy through an injectable store; its JSON adapter uses
`$AGENTS_CORE_HOME/finish-subscriptions.json`. Registration must commit before creation or queued-prompt
acknowledgment promises a notification. A remote prompt's intent is
stored pending (`accepted: false`) before the prompt is sent and marked
accepted only on the destination's acknowledgment; its observer may
already be watching, but a settled, missing, or status-unknown reading
counts only after acceptance or after the child was observed running,
so an idle child from before the prompt never reports a finish for a
turn that did not start. A definitely-unsent prompt withdraws only the
intent that call created, never a coalesced earlier watch. A pending replacement retains its predecessor until dispatch
accepts; rejected dispatch removes only the candidate. The record keeps the prompt's `messageId`, so
withdrawing that message removes the subscription, also after a restart. Recovery coalesces
registrations for the same caller, child, and host into one watch.

Bootstrap restores these watches after repairing stale running records to `closed` and before opening
ingress. Reading a closed child's result does not load its provider. A finish notification reports that
the child has settled (see below); the parent decides whether its task is complete. A child chosen for restart
recovery is observed only after its resume was sent, so the parent never hears that it was closed
in between. A subscription whose prompt is still queued stays pending until that prompt is
dispatched, so a held follow-up reports nothing. Archived or deleted parents suppress delivery;
parent-owned creation watches also stop
reporting after detachment.

Intent remains stored until the parent's notification dispatch is acknowledged. Dispatch failure
retries the captured notification; it does not change the child's reported outcome. Remote host loss
follows the [connected-host observation policy](connected-hosts.md#delegating-agents). Shutdown stops
observation and retains outstanding intent. A final or permission notice has an id derived from its
subscription, so observing the same outcome again while the notice is queued adds nothing. A crash
after successful dispatch but before removal commits can repeat the notification. This is an
at-least-once wakeup, without turn attribution or exactly-once delivery.

> **Target contract — finish "following" not implemented.** The next
> two paragraphs are the upstream design, not current behavior: there
> is no pending-work probe (`AgentSession.hasPendingWakeup` does not
> exist), no `followingSince` field, no 24-hour following window, and
> no suppression of a redundant `finished` notice after a child
> messages its caller. Today a local child's turn end notifies its
> parent at once (unless `notifyOnFinish` is `false`), whatever
> background work the child may still have pending, and a remote
> child's watch settles on the first settled/missing reading. The
> following design is recorded as backlog in `REMAINING.md`.
>
> A turn end is not always a settled child. A child can end its turn with work that will start its next
turn by itself: a running turn, queued messages, a pending provider wake-up
(`AgentSession.hasPendingWakeup`: Claude background tasks, task notifications, and one-shot
wake-ups), or the child's own outstanding finish subscriptions as a caller. Heartbeats, recurring
crons, change-request watches, and other daemon background items never count: they are external
triggers, not work the caller is waiting for.

Every turn end reports `finished` at once, unless the child already sent an agent message to its
caller during that turn and started no further tool work afterwards. In that case the child's
message already delivered its reply, so the redundant `finished` notice is skipped: a settled watch
ends silently, and a watch with pending work keeps following silently until a later turn starts or
the work drains. Starting another non-reporting tool call or a new turn clears that mark (plain text output after the
message does not), and errors, permission requests, cancellations, and closes are never suppressed. When work is still
pending on an unreported turn end, the notice names it and the subscription follows the child: each
later turn end reports `finished` again, and the child settling with nothing pending sends a final
`finished` and removes the subscription, even when the work drains without another turn. Reporting
at once keeps a long-lived task, such as a dev server, from leaving the caller without the child's
reply. Following is what lets the caller hear the reply a background task wakes up later
([#6346](https://github.com/getpaseo/paseo/issues/6346)). A work change that leaves work pending
sends nothing. Errors, permission requests, and closes report as they happen. `followingSince` is
stored when following starts, so a restart keeps following instead of waiting for another turn end.
After 24 hours of following, the caller gets a final `finished` with the child's last reply and the
subscription ends. Remote children and providers without the probe report their first turn end as a
settled `finished`.

Permission requests are notification checkpoints, not the end of that subscription. The caller is notified again after a permission response when the child finishes, errors, or requests another permission.
The permission notification includes the normalized request plus the child and request IDs, so the caller can inspect it and respond without fetching agent status.
The response fields `updatedInput` (allow) and `interrupt` (deny) exist only on the daemon
`agent.permission.respond.request` RPC payload — neither the CLI `permission respond` nor the MCP
`respond_to_permission` tool exposes them — and no provider driver consumes them yet: the core
refuses a non-empty `updatedInput` or `interrupt: true` as `invalid_request` instead of acking a
no-op, leaving the request pending.
A watched child that closes before its finish event also notifies the caller so delegated work cannot disappear silently during archive or workspace teardown.

## Provider-managed child agents

Some providers can create their own child sessions inside one provider runtime. OMP's task tool reports these with `child_session` events; `AgentManager` imports the live provider handle, stamps `agents.parent-agent-id`, and surfaces the result as a normal subagent in the parent's subagents track.

The provider still owns the underlying runtime. The core keeps an agent record so the child can be opened, tracked, archived, and cascaded with the parent, but prompts and history hydration route through the provider adapter for that native child handle.

## Background visibility

An agent is effectively background when it or its workspace is background:
`agent.background || workspace.background`. Background controls discovery only. Background agents
and the agents in background workspaces are ordinary durable agents: provider history, plugin
hooks, parentage, finish notifications to a caller, archive, and restart recovery keep their
normal behavior. Both flags are fixed at creation.

- **Agent.** `agent.create.request` `background` marks the agent. Use it for helpers the user does
  not watch, such as a plugin's classifier in the user's open workspace. A background agent never
  raises attention, adds nothing to its workspace's status bucket or Last prompt time, and stays
  out of tabs, the parent's subagent track and agent lists in the app. A tab opened by id still
  works.
- **Workspace.** `workspace.background` hides the workspace from the sidebar unless **Show
  background** is on.
- **Inheritance.** When `background` is omitted, an agent created by a caller agent takes the
  caller's own `background`. A new workspace takes the caller's effective background. A request
  that creates its workspace applies `background` to both the agent and the workspace. Explicit
  true or false always wins.

The core's agent registry owns visibility for lists.
Default workspace and agent lists, including History requests, exclude background work;
`includeBackground` includes it. Exact-ID operations bypass discovery filtering. The app
replicates inclusively and filters at each surface.

Sources without the `background_agents` hello capability get workspace-only visibility on
inclusive reads and subscriptions: agents in background workspaces, but no agent-level background
agents. Older apps replicate inclusively and auto-open a tab for every root agent, so a classifier
run would otherwise open a tab each turn. That visibility has its own directory sync generation.

Sequenced directories keep complete canonical collections. A filtered read must never replace
those collections with its subset. Inclusive and default observations have distinct cursor
scopes, so changing scope requires a fresh snapshot rather than reusing an incomplete cache.
Clients gate background workspaces and inclusive discovery on `features.backgroundWorkspaces`.
They gate a background agent placed in an existing workspace or under a caller on
`features.backgroundAgents`.

### Private daemon helpers

Branch-name and commit-message generators still use private disposable internal runtimes.
`AgentManager` does not persist them or their provider sessions, excludes them from public
discovery and plugin hooks, and drops their timelines on archive. An archived helper retains
its exact-ID result briefly to cover completion before a waiter attaches. This internal
lifecycle is separate from public workspace visibility and is not a public creation option.

## Archive

Archive is a **soft delete**: the agent record stays on disk with `archivedAt` set, the runtime is closed, and the agent disappears from active lists. Archive is **global** — it lives on the server and propagates to every connected client.

Archive sets `archivedAt`, invokes the provider's native archive hook, and cascades to managed
children. The timeline and the provider children stay, so an archived chat reads them without its
provider; deleting the agent removes them.
An archived agent accepts no new work: prompt admission, a direct run, a provider switch, and
creating a schedule that targets it all refuse with the typed `agent_archived` error (a schedule
whose target is archived after creation fails its runs with that error instead of running).
Unarchive/restore first, then prompt.

`agent.create.request` can opt an agent into `autoArchive`. In that mode the daemon archives the agent after the first terminal turn event (`turn_completed`, `turn_failed`, or `turn_canceled`). When the agent owns an isolated workspace, auto-archive archives that workspace too; the managed worktree is removed when its final workspace reference is gone.

Archiving runs through `AgentsCore::archive_agent` (`crates/agents-core/src/orchestrator.rs`):

1. Snapshot the current session into the registry
2. Set `archivedAt` and normalize `lastStatus` away from `running`/`initializing`
3. Notify subscribers
4. Close the runtime (kills the process if still running)
5. **Resolve children** — detach cross-workspace and open-tab children; cascade-archive the rest recursively

Cascade is what keeps subagent fleets from outliving their orchestrator.

Workspace archive is a separate lifecycle. Archiving or removing a worktree can close a surviving
agent record without setting the agent's `archivedAt`, while its `workspaceId` still points at the
archived workspace. History navigation must not infer workspace lifecycle from `agent.archivedAt`
or mutate either lifecycle. The workspace route asks the daemon for authoritative recovery state;
the route exposes explicit Unarchive and Restore actions.

Workspace archive is undoable while the undo window is open.
The daemon runs one archive lane per workspace, shared by every connection:

| A request arrives while  | Result                                                    |
| ------------------------ | --------------------------------------------------------- |
| an archive runs: archive | joins the running archive                                 |
| an archive runs: undo    | aborts the archive, waits for it to settle, then restores |
| an undo runs: archive    | waits for the undo, then archives                         |
| an undo runs: undo       | joins the running undo                                    |

A request takes its place in the lane before its first `await`. Arrival order decides, so an undo
sent right behind its archive still cancels it.

Agent admission uses the same lane. Creating an agent in a workspace, and publishing a fork of an
agent in one, recheck under the lane that the workspace is still active before the record lands:
admission ahead of an archive is included in its cascade, and admission behind one refuses
instead of leaving an active agent in an archived workspace whose worktree was removed. Restore
the workspace first, then create or fork.

An aborted archive stops at its next checkpoint and reports `canceled`; the undo unarchives only
the agents that archive itself archived. Deleting the worktree directory is the point of no
return: an undo after it recreates the worktree through workspace recovery. The client shows or
hides the row by the latest local intent, so a late remove or upsert from a superseded request
does not flip it back. Tabs and layout are purged only once the undo window closes with the
archive committed.

History navigation opens the selected agent without changing either archive state. Workspace
**Unarchive**, **Restore**, Undo, and reopening the directory recover the agents closed by that
workspace archive, including
after a daemon restart or after the toast expires. Agents archived individually beforehand stay
archived. A failed worktree recreation leaves the workspace and its agents archived for retry.
Each recovered agent runs the provider's native unarchive hook before interactive resume and
history hydration. Restore is retryable after a partial failure: if the workspace record is
already active but agents the archive stamped are still archived, restore completes their
unarchive instead of reporting success. Symmetrically, archiving surfaces a failed
`git worktree remove` as an error with the workspace archived and its checkout still present;
retrying archive completes the removal, and restore still works in between.

Opening an agent is a navigation choice, independent of whether its details are cached. The
layout retains that choice across reload while the panel fetches the agent from the daemon.
Once the daemon reports the agent active, its tab follows normal archive propagation again.
An empty active list cannot cancel an explicit History selection. Agent-detail loading does
not own selection or release the explicit open.

Persisted resume, native restore, and both live and stored-only archive enter the same per-agent
lifecycle queue. Resume chooses its history or interactive purpose from the durable record after
entering that queue. Shutdown must finish before the manager releases runtime ownership; a failed
close retains the runtime for cleanup and blocks replacement through that close operation.

Authoritative timeline catch-up can use a runtime-only `history` resume purpose. The retained
history session contains only the read results and must release its provider process once replay
finishes. Codex reads the persisted thread and child histories on a temporary app-server and never
loads, resumes, or unarchives a native thread, including legacy records whose native archive failed.
ACP providers spawn the CLI, replay the session through `session/load`, and terminate the process
before returning. Interactive resume remains responsible for repairing a provider session archived
outside the core while its agent is active.

Provider session connection owns every process it spawns until the session is registered with
`AgentManager`. If initialization, persisted-session resume, or initial history hydration fails,
`connect()` must dispose that process before rethrowing; the manager cannot clean up a session it never
received.

## Tabs vs archive

These are two distinct concepts that used to be conflated:

| Concept                    | Scope      | Triggers                   |
| -------------------------- | ---------- | -------------------------- |
| **Tab** (workspace layout) | Per-client | User opens/closes a view   |
| **Archive** (lifecycle)    | Global     | Explicit lifecycle gesture |

Closing a tab on a **root agent** still archives — the tab is the agent's home, so closing it means "I'm done with this agent." A confirm dialog protects against archiving a running agent by accident.

Closing a tab on a **subagent** (any agent with `parentAgentId`) is **layout-only**. The app clears the current client's open-tab label before removing the tab. Another client's open tab remains protected. The agent stays unarchived and stays in its parent's track, so a later parent archive cascades to it when no client still has it open. The user can re-open the tab from the track at any time. Single and bulk tab close apply the same policy.

The asymmetry is intentional: a subagent's persistent relationship lives in the parent's track. Same-workspace subagents are not auto-opened as tabs; the user opens one from that track when needed. A cross-workspace subagent is also auto-opened as a tab in its own workspace so opening that workspace does not appear empty. It remains in the parent's track until it is actually detached.

## Workspace activity

Agent lifecycle status stays literal: a parent agent is `idle` when its own turn is idle, even if a child is running.

Workspace status is an aggregate activity signal computed **per `workspaceId`**. Ownership is never derived from `cwd` — many workspaces may share one directory, and same-`cwd` siblings do not clump under one status. Root agents and cross-workspace subagents contribute their normal state bucket to their own workspace. Same-workspace descendants contribute `running` to the nearest ancestor in that workspace; their non-running attention, permission, and error states stay in the parent's subagents track. This makes a cross-workspace subagent behave like a detached agent for workspace visibility and status without removing its parent relationship.

Running provider-native subagents contribute `running` to the workspace owned by their parent agent. Their completed, failed, and canceled states stay in the parent's subagents track.

Only the parent's current runtime makes a provider child running. A child's stored status is the last report about it, and that report can come from provider history or from a runtime an earlier daemon ran, so a stored `running` child does not make the workspace running or keep the parent's runtime alive. It counts again once the live session reports it running. Closing a runtime cancels the children that runtime reported running; children it never reported keep their stored status.

A finished or failed workspace can be marked unread after it has been reviewed. The daemon restores
attention on its newest eligible workspace-root agent, `error` for an agent whose lifecycle is
`error` and `finished` otherwise, without sending a new notification. Opening a workspace restores
its selected tab; attention on another agent remains unread until that agent is focused or the
workspace is explicitly marked read.

Attention is set by the agent finishing or failing and acknowledged by deliberate focus or
interaction with its chat, including repeat clicks in an already focused pane. A completion
arriving while focused stays unread until the next interaction; leaving does not acknowledge it. Loading an agent's runtime is
neither, so resuming carries the stored attention and the stored last-activity time through
untouched. Forging either makes a background resume look like the user read a workspace and like the
agent worked in it just now, which rewrites the sidebar timestamp permanently — persisted
`updatedAt` is what workspace `statusEnteredAt` is re-derived from on the next daemon start.

The `failed` bucket follows unread `error` attention, not lifecycle status. An agent stays `error`
until its next turn starts, so reading the chat dismisses the red dot the same way it dismisses the
green one. For the same reason every new failure raises `error` attention, including a failed reload
that leaves the lifecycle at `error`, and replaces unread `finished` attention; otherwise the failed
agent would show the green dot or none. Subagents track marks are the exception: they follow the
child's lifecycle, because the track is where a failed child stays visible.

## The message queue

The queue is the list of messages the host holds for an agent. One list covers every sender, in the order the host sends
them: queued prompts, agent messages, finish notifications, and change-request updates.

The host owns the [queue](#relationships). A queued message therefore
survives a client reload, is sent with every client closed, and shows on
every client that views the agent. Rows are text only: there
is no attachment upload or storage today, a non-empty
`images`/`attachments` field is refused with
`attachments_unsupported` before anything is queued (above),
and no client can open a row's attachments because a row
never carries any.

**Queue track wire:** gate on `server_info.features.agentQueueTrack`.
`agent.queue.list.request` (`workspace.read|hub.execute`) answers
`agent.queue.list.response` with `payload: {agentId, held, messages, cursor, unchanged}`, the
rows in dispatch order and dispatching rows included (`dispatching: true`).
A row is `{messageId, text, sender, behavior, seq, dispatching}`
(`sender` is the `senderKind` kind: `human` | `agent` |
`system`; no attachment fields) plus
`providerSwitch` on a staged switch. `agent.queue.withdraw.request` and
`agent.queue.promote.request` (both `workspace.write|hub.execute`) take
`agentId` + `messageId`; withdraw answers `{agentId, messageId, withdrawn:
true, message}` with the removed row, and the withdrawn prompt's receipt
stays spent, so its `messageId` answers `duplicate` instead of
resubmitting. Promote takes `activeTurnBehavior: "steer"` (the default) or
`"interrupt"` and answers `{agentId, accepted: true, messageId, behavior,
queued, status, finalText, error, code, canceled}` (`finalText`/`error`/`code`
`null` and `canceled` `false` while still queued; a promote that dispatched
synchronously and settled carries that turn's outcome, like `agent.run`):
`steer` enters the running turn and stays `queued: true`
when the provider cannot steer, `interrupt` cuts the running turn, reopens
a held queue, and dispatches in queue order so nothing overtakes an older
row, and a provider-switch row always promotes through the switch path
(preflight, interrupt, dispatch in queue order) whatever behaviour was
asked for. Steering a row queued behind a staged switch is refused, since
it would enter the current provider's turn instead of the switch target's.
An unknown row answers `queue_message_not_found`, a dispatching row
`queue_message_dispatching`, and an unknown agent `agent_not_found`. The
same operations are `agents queue list|withdraw|promote <agent-id>
[message-id] [--behavior steer|interrupt] [--since-cursor <cursor>]` on the CLI (against the running
daemon, which owns the live queue) and the `list_agent_queue` /
`withdraw_queued_message` / `promote_queued_message` MCP tools; all three
RPCs are host-link forwardable (`agent.queue.list` under `workspace.read`,
withdraw/promote under `workspace.write`), and the MCP tools accept
`serverId` routing.

Every queue mutation (admission, hold/reopen, dispatch start and settle,
withdraw, promote, clear) fans out to subscribed
`workspace.read|hub.execute` sessions as `agent.queue.changed` carrying the
whole snapshot payload. Cursor sync is versioned-snapshot, not delta:
gate on `server_info.features.agentQueueCursorSync`. Every snapshot
(list response and `agent.queue.changed`) carries an opaque `cursor`
(`{epoch}:{version}`; the version bumps on every mutation, the epoch
changes per daemon process, so cursors never survive a restart) and
`unchanged: false`. `agent.queue.list` accepts `sinceCursor`: when it
equals the current cursor the response is `{agentId, held, messages: [],
cursor, unchanged: true}` — keep the rows already held, do not replace
them with the empty list. Any other cursor (stale, foreign epoch,
absent) answers the full snapshot. A client that missed events
(broadcast lag, reconnect) refetches with its last cursor and either
learns nothing changed or replaces its rows; snapshots with an older
version than one already applied are stale and dropped. Row `seq` is
dispatch order, never a cursor. True row deltas remain deferred until
a client needs them. Admission bounds the snapshot: 100 messages and
32 MiB aggregate serialized bytes per recipient (half the 64 MiB
per-connection outbound budget, so a whole-queue frame fits with
headroom); past either, admission refuses with `resource_limit` /
queue-full. A queue restored over the byte cap is grandfathered —
rows are never dropped, an idempotent retry still acks, and only new
admissions refuse until it drains. `QueueChanged` bursts coalesce in
daemon fan-out (only the last per agent in a drained batch is sent).
A snapshot past 48 MiB (grandfathered queues only) is not sent whole:
fan-out, `agent.queue.list`, and the local MCP `list_agent_queue`
answer an additive `invalidated: true` payload with no rows and
the current cursor instead of a frame that would overflow the
outbound budget and close the connection (the MCP tool answers
from the queue descriptor, without cloning the rows); clients
must not treat it as an empty queue, and
refetch once the queue drains below the cap. A fan-out queue read
error answers the same invalidation shape, never a synthesized
empty snapshot.

Rows take these commands:

- **Send now** promotes the row as `interrupt` when your send behavior setting is `interrupt`, and as `steer` otherwise (including `queue`, where the row is already waiting and Send now should not cancel the turn).
- **Edit** is offered on your own messages only. It withdraws the row, then replaces the composer
  draft with its text (rows carry no attachments to restore), and stages the row's provider switch again. If the host
  already started sending the row, the draft stays as it is.
- **Cancel** withdraws the row.

A message you send directly (`steer` or `interrupt`) runs right away without sweeping the queue track;
queued rows stay visible in place and dispatch after the turn ends (unless held by Stop).

A message sent mid-turn with a staged provider switch is queued whatever the send behavior, and its
row names the target.

A row the host is `dispatching` takes no command. A held queue shows a paused notice. The notice
does not name Stop, because a refused turn start holds the queue too.

A host without `server_info.features.agentMessageQueue` has no queue. Clients offer no
Queue action there, and a `queue` send behavior sends as `steer`, so it does not cut the running
turn.

## Subagents

Clients present an agent's children as a subagents list attached to the parent. Presentation is the client's; the membership rules below are the core's.

The rows combine two kinds of children:

- **Managed subagents** are full managed agents. Their membership rule is:

```
parentAgentId === thisAgent.id  AND  !archivedAt
```

- **Provider subagents** are child executions owned by Claude, Codex, or OpenCode. They are not inserted into the registry as managed agents. Providers emit a separate descriptor and timeline stream through `agent.provider_subagents.*`; the client keeps that state outside the normal agent store and merges only the presentation rows into the track. A descriptor's optional `parentSubagentId` identifies its direct provider-subagent parent; an absent value identifies a direct child of the managed agent.

Provider timelines use the same structural timeline item format but deliberately have a separate lifecycle and transport. A provider thread/session identifier is not a core agent identifier, and closing its view is always layout-only.

Provider descriptors may include one compact subtitle. The provider owns its contents and formatting; clients display and truncate it without interpreting provider-specific model, thinking, or usage fields.

### Claude provider subagents: the task protocol

Claude Code announces subagent lifecycle on the SDK stream (`task_started` / `task_updated` / `task_notification` / `task_progress`), and the core reads those announcements rather than reconstructing them from sidechain frames. Live and replay sources translate into one observation vocabulary, so a fact is derived once for both paths instead of once per path. Gotchas that are not obvious from the SDK types:

- **Not every announced task belongs in the track.** Task subagents announce as `local_agent` and workflows as `local_workflow`; a backgrounded shell announces as `local_bash` with the same `tool_use_id` shape, and ambient housekeeping sets `skip_transcript`. The Claude provider normalizes a workflow to a generic provider-subagent descriptor titled `Workflow`, using Claude's summary as its description and timeline opener. Shared storage, protocol, and UI do not distinguish it from another provider subagent.
- **A task that was never declared gets no descriptor, by any route.** Filtered tasks still emit `task_notification`s carrying a `tool_use_id`, and still emit frames carrying `parent_tool_use_id`. Attributing either produces a descriptor with no identity and a defaulted `running` status — a nameless row that never finishes. Status, presentation updates, and sidechain frames all route through the declaration table.
- **Task ids are session-scoped, not turn-scoped.** Cancelling a turn must not clear the routing table: a backgrounded child settles after the interrupt and needs its descriptor to still exist. Cancellation instead terminalizes the declared children that were running in the foreground, and a later `task_notification` is free to correct that guess. Backgrounded children are identified by `is_backgrounded` on `task_started` (set at spawn; a resumed subagent is always background) or, when moved there later, on `task_updated.patch`.
- **A resumed task can be announced again with a new `tool_use_id`.** The first Task tool id remains the canonical descriptor and later ids are routing aliases for the same session-scoped task. The resumed prompt is added to that child timeline.
- **Effort is only reachable through hooks.** It appears nowhere on the message stream at any depth, and the level the core requests is not necessarily the level that runs — a model that does not support it is silently downgraded. A hook firing inside a subagent reports the active post-downgrade level next to its `agent_id`, which is the same id `task_started` calls `task_id`.
- **Backgrounded subagents emit no frames carrying `parent_tool_use_id` at all.** Everything keyed off that field sees nothing for one; they are visible only because the task protocol announces them.
- **Only `system/init` and `result` bracket a main-session turn.** Background subagents emit neither on the main stream, while their task frames, their own background jobs' `task_notification`, and `rate_limit_event` arrive with no `parent_tool_use_id`, the same shape as main-session work. `session_state_changed` stays `running` for as long as any background subagent lives (Claude Code 2.1.280), so it cannot open a turn; its `idle` can close one.
- **Nested ownership comes from the launching sidechain, not `spawn_depth` alone.** A sidechain's Agent or Bash tool call records the direct owner of that `tool_use_id`; the following `task_started` inherits it. This routes a grandchild descriptor and child-owned background notifications without relying on labels or flattening them into the managed parent.
- **On replay, `<session>/subagents/` holds every descendant beside the root.** Resolve the tree one proven generation at a time: the root transcript admits direct children, then each admitted sidechain transcript admits its children by `toolUseId`. `spawnDepth` orders candidates but does not establish ownership. Unresolved sidecars remain excluded as ambient or unrelated work.
- **Replay `totalTokens` is a context-size reading, not cumulative spend.** Claude Code finalizes a subagent by summing the _last_ assistant message's usage block and shipping that as `usage.total_tokens`. Summing per-entry usage instead multiplies the cached prefix by the turn count and reports a number several times larger than the live path.

Archived managed subagents leave the membership set (`!archivedAt` above). Provider-owned rows have no individual lifecycle controls in the core.

To keep the agent alive but remove it from the parent's track, use **detach**. The daemon clears the relationship lifecycle labels, emits the normal agent update, and every client reclassifies the agent from subagent to root/sibling from that updated snapshot.

## Limitations

### Creation caps

Creation is admission-capped; a refusal is the typed `resource_limit` error naming the limit and the remedy. The caps gate creation only — a home already past a cap still loads and serves its agents and schedules, and creation resumes once deletes bring the count back under it.

- **Agents: 10,000 records.** Every record counts, archived, background, internal, forks, and children included, because each occupies a record file and registry memory and every load/list/cascade scales with records ever created. Archiving does not free capacity; deleting does. Concurrent creates admit exactly one at the boundary.
- **Children: 128 non-archived per parent; spawn depth 16** (root = 0). Archived children stop counting. A parent label naming no record ends the depth chain (the parent may live on another host); a label cycle refuses as invalid config.
- **Schedules: 1,024.** Deleting a schedule frees capacity.

A parent that spawns many subagents still accumulates managed children until they are archived or detached; the core does not auto-archive finished subagents. The child cap is the backstop, not a cleanup policy.

### Schedule-agent retention

A `new-agent` schedule stamps each agent it creates with `agents.schedule-id`. Before creating the next one, it deletes its own older settled agents (idle/error/closed) past the newest 50, oldest first. A running agent is never deleted by retention; it is pruned on a later run once settled, so the count can sit above 50 while runs are in flight. Agents the operator archived are left alone. Agents created before the stamp existed are found through the schedule's run records. Retention runs on the create path only; there is no startup sweep.

## Storage

```
$AGENTS_CORE_HOME/agents/{cwd-with-dashes}/{agent-id}.json
```

`{cwd-with-dashes}` is derived from the agent's filesystem `cwd`. It is not the workspace id; agent storage stays cwd-keyed while workspace identity is the opaque workspace id.

Each agent is a single JSON file. Fields relevant to this doc:

| Field                                        | Type          | Meaning                                                                            |
| -------------------------------------------- | ------------- | ---------------------------------------------------------------------------------- |
| `id`                                         | `string`      | Stable identifier                                                                  |
| `archivedAt`                                 | `string?`     | Soft-delete timestamp (ISO 8601)                                                   |
| `labels["agents.parent-agent-id"]`            | `string?`     | Parent agent ID, set automatically for agent-scoped creation and removed by detach |
| `labels["agents.schedule-id"]`                | `string?`     | Schedule that created this agent (`new-agent` run); retention deletes by it        |
| `labels["agents.open-agent-tab.<client-id>"]` | `string?`     | `"true"` protects an open tab on that client; detach clears every matching label (legacy `paseo.open-agent-tab.*` still read) |
| `lastStatus`                                 | `AgentStatus` | `initializing` / `idle` / `running` / `error` / `closed`                           |

See [`docs/data-model.md`](./data-model.md) for the full agent record.
