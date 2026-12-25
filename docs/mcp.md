# MCP server

`agents-mcp` is the stdio MCP server over the core tool catalog
(`crates/agents-mcp`, catalog in `crates/agents-core/src/tools.rs`).
It speaks newline-delimited JSON-RPC 2.0 on stdin/stdout — no
HTTP/SSE transport. Usage:
`agents-mcp [--home <dir>] [--provider <id>] [--caller-agent <id>]`
(home resolution matches the CLI/daemon: `--home`, else
`$AGENTS_CORE_HOME`, else legacy `$PASEO_HOME`, else
`~/.agents-core`; blank/tilde values are startup errors).
The daemon injects one per agent session with `--caller-agent`, so
agent-scoped identity (parent stamping, message attribution, finish
notifications) comes from the injection argv, never from
model-supplied arguments. Startup validates that identity:
`--provider` must name a known provider (registered, or an exact
`agents.providers` config key) and `--caller-agent` must be
non-blank and name an existing agent in the home; either refusal
exits `2` before serving, never a silent fall-back to the global
tool policy or an unscoped caller. A config-load failure at
startup exits by the typed taxonomy (docs/cli.md): invalid
config `2`, corrupt-JSON/IO load failure `1`. The injected
server starts secondary against the home (see
[architecture.md](architecture.md)); it never
owns the home the way the daemon does. The daemon locates the binary
to inject via `$AGENTS_MCP_BIN` first (when it resolves to a trusted
program), then an `agents-mcp` sibling of the daemon executable, then
`PATH`; if none resolves, injection is skipped — a missing tools
server must not break provider sessions. There is no legacy
`PASEO_MCP_BIN` spelling.

## Client setup

Stdio only: there is no HTTP/SSE endpoint to point a client at, so
the client must spawn `agents-mcp` as a subprocess. Install the
binaries first (README "Install": `cargo install --path
crates/agents-mcp --locked`, alongside `agents` and
`agents-daemon`), or use the absolute path to a build-tree binary
(`target/debug/agents-mcp`) as the command.

Clients that take an `mcpServers` JSON block (Claude Code's
`.mcp.json` / `~/.claude.json`, and other MCP hosts with the same
shape):

```json
{
  "mcpServers": {
    "agents-core": {
      "command": "agents-mcp",
      "args": ["--home", "/home/you/.agents-core"]
    }
  }
}
```

Codex reads the same server definition from TOML
(`~/.codex/config.toml`):

```toml
[mcp_servers.agents-core]
command = "agents-mcp"
args = ["--home", "/home/you/.agents-core"]
```

`--home` is optional when the default home (`~/.agents-core`, or
`$AGENTS_CORE_HOME`) is the one you mean; set it explicitly when
the daemon runs against a different home, because a standalone
`agents-mcp` and the daemon must agree on the home to see the
same agents. Do not add `--caller-agent` here: that flag is how
the daemon stamps an injected per-agent server with its caller's
identity, and a hand-configured server has no caller agent.

Methods: `initialize`, `ping`, `tools/list`, `tools/call`, the
client-sent `notifications/initialized` and
`notifications/cancelled`, plus the server-sent
`notifications/tools/list_changed` below. No
resources, prompts, sampling, roots, elicitation, logging, or
completions: those methods answer `-32601`.
`initialize` is negotiation only, not a lifecycle gate: the
handler keeps no session state beyond the catalog watch
below and requests dispatch concurrently, so
`tools/list` / `tools/call` / `ping` work without it,
`initialize` may repeat, and `notifications/initialized` is an
optional no-op. Its `protocolVersion` is echoed when it names
a supported version (`2025-06-18`, `2025-03-26`, `2024-11-05`);
a missing, non-string, or unknown version negotiates the
newest supported (`2025-06-18`), and `capabilities` /
`clientInfo` are accepted and ignored. The live-config
server (the shipped binary) declares
`capabilities.tools.listChanged: true`; a static-catalog
embedder declares no `listChanged`, because its list cannot
change. `tools/list` is a single page — the whole
policy-filtered catalog, no `nextCursor` member — so a `cursor` parameter (any non-null
value; this server never issues one) is refused `-32602`
instead of being ignored into a re-served first page.

Envelope rules are exact. A notification is a JSON object
with no `id` member: it never gets a reply and is never
dispatched, even when the rest of the envelope is invalid
(wrong `jsonrpc`, non-string `method`, array `params`,
unknown method, a `tools/call` shape). A request carries
`"jsonrpc": "2.0"` exactly, a non-empty string `method`, an
`id` that is a string (empty included) or an integer, and
`params` absent or an object; extra top-level members are
ignored. Anything else with an `id` member — null, boolean,
object, array, or fractional id, missing/empty/non-string
method, non-object `params` (null and arrays included),
wrong `jsonrpc` — plus batches and non-objects, which have
no `id` member to claim notification status, answers
`-32600` with a null id when no valid id can be echoed.
A line over the 100 MiB stdio cap is refused with a parse error and discarded to the next
newline. At most 32 requests are in flight, with up to 32 more
buffered pending admission: the reader reads lines without an
in-flight permit (so notifications stay readable while every
slot is busy) and a request task waits for admission before its
handler runs. Buffered request lines (pending plus in flight)
share a 128 MiB byte budget (whole-MiB weights), so near-cap
lines cannot pin gigabytes; past the buffered bound the reader
backpressures until buffered requests settle, and a
cancellation queued behind that flood waits with it.
`notifications/cancelled` (a `jsonrpc: "2.0"` notification
with `params.requestId`; string and integer ids are distinct)
aborts the named request: a pending one
never reaches the executor, an in-flight one's handler is
dropped, its permits freed, and its response suppressed unless
it already reached the writer queue (ignore a late response, as
the MCP cancellation rules require). Cancelling an unknown or
completed id is a no-op; duplicate in-flight ids are all
aborted. Cancellation does not roll anything back: a mutation
may already have committed, and work the handler detached
before the cancel — a `create_agent` initial turn, a finish
observer, a blocking commit — runs on. The reader's envelope
probe (method, id, `params.requestId`; everything else skipped)
runs under a skip budget — 16 MiB of parse-expansion charge
(raw bytes, per-node token charge, string content) — so a
number-dense or frame-sized line is not scanned whole in the
reader while a cancellation waits behind it. A request whose
line the reader cannot probe for an id (duplicate probed
fields, non-object `params`, an id string over 8 KiB, a skip
past the probe budget) still dispatches and answers normally
under the parse budget below, but cannot be cancelled by id; a
notification-shaped line past the probe budget takes the
dispatch path and is dropped or refused there instead of in
the reader.
Each request also charges the shared parse budget (the same account as the
daemon, host-link, plugin, and provider readers) for its
estimated parse expansion before parsing, held for the whole
handler including the tool call: a number-dense line expands
many times past its raw size, so raw-byte budgets alone do not
bound the parsed trees. Past the budget the request is refused
pre-parse with `-32603` and a `resource_limit:` message (null
id — recovering the id would pay the parse being bounded) and
the executor never runs. A local `create_agent` initial `prompt`
turn outlives its request, so it is admitted before the agent is
created under its own bound (32 detached initial turns per executor,
plus a shared-parse-budget charge for the retained prompt, both held
until the turn settles); past either bound the create answers
`resource_limit` and creates no agent. Routed creates are admitted
by the destination daemon under its long-RPC caps instead.
Responses queue to the writer under a 64 MiB byte budget:
each request's lines charge their total length before
enqueue and the charge releases only after the last write
settles, so a slow client backpressures dispatch instead
of pinning queued responses whose tasks already ended.
A response over 64 KiB only try-charges: if the remaining
budget cannot cover it at once, it is dropped and replaced
by a small `-32603` `resource_limit:` error (null id)
instead of being held in memory waiting for budget — with
32 requests in flight, waiting senders could otherwise pin
far more than the queue budget itself. Small responses and
the replacement error still wait to charge, so dispatch
backpressure is unchanged for them; a `list_changed`
notification ahead of a shed response is still delivered
first. A single response over the 64 MiB cap is replaced
by the same small error rather than queued or truncated.
Responses
are written in 64 KiB
chunks under a 30 s no-progress deadline per chunk; a client
that stops reading stdout trips it, in-flight tasks are
aborted, and the server exits instead of hanging on the dead
pipe after stdin closes.

Errors follow JSON-RPC: `-32700` parse error, `-32600` invalid
request envelope (above), `-32601` unknown method, `-32602`
invalid params (unknown tool, a `tools/list` cursor, or
arguments that fail the tool's schema validation — missing/empty required
arguments, blank optional strings, blank or over-256-byte
`idempotencyKey` / `messageId` values (the bound is bytes,
so the schemas carry no `maxLength`), a non-UTC schedule
`timezone`, and `create_agent` with both `idempotencyKey`
and `prompt` are refused before the executor runs),
`-32603` internal
error (including the pre-parse `resource_limit` refusal above). A tool that runs and fails is not a JSON-RPC error: it
answers a normal result with `isError: true` and the message as
text content. Core domain failures prefix that text with the
canonical wire code (`agent_not_found: ...`,
`invalid_request: ...` — `AgentsError::wire_code`, the same
taxonomy daemon RPC reports; the CLI alias for the latter is
`invalid_config`, see [cli.md](cli.md)). Successful results carry the JSON value both as text
content and as `structuredContent`.

Explicit `null` on an optional tool argument means absent,
uniformly: schemas advertise `[type, "null"]` for every
non-required property (enums include `null`), the validator
counts a null as not present for every conditional rule, and
the executor and routed daemon RPC read it as omitted.
Required arguments refuse null. The exception is
`schedule_update` `name` / `maxRuns`, where null clears the
stored value instead of meaning absent. Blank strings are
neither absent nor a clear: they refuse as invalid params.

Tool policy (`daemon.tools` ∩ provider `agentsTools`, legacy alias `paseoTools`) filters the
catalog per session: a disabled tool is absent from `tools/list`
and rejected by `tools/call` as unknown. The table below is the
unfiltered builtin catalog.

Config is live, not a startup snapshot: each `tools/list` and
`tools/call` fingerprints `config.json`, and on change the server
reloads it, replaces the provider registry, and re-resolves the
policy (enforced at the executor, routed calls included). A
daemon config patch that adds or disables a provider, or changes
`daemon.tools` / a provider's `agentsTools`, applies to an
already-injected server without restarting the agent session. A
config that no longer parses — or a `--provider` that is no
longer a registered provider or `agents.providers` key — refuses
tools (`-32603` on `tools/list`, `isError` on `tools/call`) until
the config is fixed, instead of serving the startup registry or
falling back to the global policy.

When the served catalog changes, the server announces
`notifications/tools/list_changed` (no `id`, empty `params`)
so a client that cached `tools/list` at `initialize` re-lists
instead of calling a just-disabled tool or missing a
just-enabled one. The stdio server polls the config
fingerprint every 2 s for this, so the announcement does not
wait for the client's next request; a `tools/list` /
`tools/call` that observes the change first announces it
ahead of its own response, and each change is announced
exactly once across both paths. Entering refusal (broken
config) and recovering from it each announce once — the
cached list is stale in both directions — while repeated
refusals and unchanged catalogs announce nothing. Nothing
is announced before `initialize`: a change observed earlier
is already in the client's first `tools/list`.

## Scope

The catalog is the agent-orchestration subset an agent (or an
MCP host acting for one) needs: discover providers, hosts,
agents, and workspaces; create/message/cancel/archive/fork/
rewind/switch agents; read logs and queues; answer permission
requests; create workspaces, read their git status, and run
their named scripts; and manage schedules. Tool policy
(above) can only narrow that set per session.

Deliberate omissions, all reachable through the CLI or daemon
RPC instead: operator/admin surfaces (daemon config, auth and
pairing, host registration add/update/remove, plugin
management, provider configuration and doctor), agent and
workspace record editing (delete, detach, mode/model set,
title/metadata/labels, workspace archive/restore/recovery),
and the terminal, forge/checkout, usage, skills, and browser
surfaces. There is no general shell or file tool:
`run_script` runs only a script named in the workspace
`package.json`. `list_hosts` is the one tool without
`serverId` — it is the discovery surface for the ids the
other tools route by.

## Tools

`Required` is the input schema's required arguments (`a|b` means
exactly one of the two). `serverId` marks tools that accept a
connected-host `serverId` (from `list_hosts`) and route to that
host; omission — or this daemon's own id — selects local
execution, and an unknown id errors, never falls back to local.
See [connected-hosts.md](connected-hosts.md) for routing semantics
(forwarded RPCs, grant intersection, finish notifications).
`Annotations` is the MCP `annotations` object on each
`tools/list` entry: `read-only` means
`{readOnlyHint: true, destructiveHint: false}` (the tool only
lists/reads), `destructive` means
`{readOnlyHint: false, destructiveHint: true}` (delete,
truncate, interrupt — including `promote_queued_message`,
which can cut the running turn — archive, arbitrary script,
or granting a permission), and `—` means both hints are `false` (a plain
mutation). Both hints are always explicit booleans, including
for custom catalog tools (neither hint by default). Hints are
advisory client metadata, never an authorization decision:
tool policy and daemon permissions still decide what runs.

This table is kept honest by a drift test in
`crates/agents-mcp/src/lib.rs`: it builds the server over the
builtin catalog, reads `list_tools()` and each tool's input
schema, and fails if the table's tool set, required arguments,
`serverId` marks, or annotation hints diverge.

<!-- mcp-tools:begin -->
| Tool | Required | `serverId` | Annotations |
| --- | --- | --- | --- |
| `agent_logs` | `agentId` | yes | read-only |
| `archive_agent` | `agentId` | yes | destructive |
| `cancel_agent` | `agentId` | yes | destructive |
| `create_agent` | `provider`, `cwd` | yes | — |
| `create_workspace` | `cwd` | yes | — |
| `fork_agent` | `agentId` | yes | — |
| `inspect_agent` | `agentId` | yes | read-only |
| `list_agent_queue` | `agentId` | yes | read-only |
| `list_agents` | — | yes | read-only |
| `list_hosts` | — | no | read-only |
| `list_providers` | — | yes | read-only |
| `list_workspaces` | — | yes | read-only |
| `promote_queued_message` | `agentId`, `messageId` | yes | destructive |
| `respond_to_permission` | `agentId`, `requestId`, `behavior` | yes | destructive |
| `rewind_agent` | `agentId`, `messageId` | yes | destructive |
| `run_script` | `workspaceId`, `script` | yes | destructive |
| `schedule_create` | `prompt` | yes | — |
| `schedule_delete` | `scheduleId` | yes | destructive |
| `schedule_list` | — | yes | read-only |
| `schedule_pause` | `scheduleId` | yes | — |
| `schedule_resume` | `scheduleId` | yes | — |
| `schedule_update` | `scheduleId` | yes | — |
| `send_agent_message` | `agentId`, `message` | yes | — |
| `switch_provider` | `agentId`, `provider`, `prompt\|message` | yes | destructive |
| `withdraw_queued_message` | `agentId`, `messageId` | yes | destructive |
| `workspace_status` | `workspaceId\|cwd` | yes | read-only |
<!-- mcp-tools:end -->

A routed result has the local result's key set plus
`serverId` (e.g. `cancel_agent` answers
`{agentId, interrupted, serverId}`); destination transport
keys never leak (`respond_to_permission`'s `requestId` is the
permission id, mapped from the destination's
`permissionRequestId`, not transport correlation), and list
rows keep the local row keys. `create_agent` / `send_agent_message` also
carry `finishSubscriptionId` when a finish watch was
registered. `send_agent_message` carries the admission
`guidance` text on both paths (routed: the destination's,
`null` from an older daemon; see agent-lifecycle.md). Settled switch/promote outcomes ride both paths
as `finalText`/`error`/`code`/`canceled` (null/false while
queued; `finalText` is a convenience copy capped at 1 MiB with a
`[final text truncated]` marker — the timeline keeps the full
text), and `list_agent_queue` carries `invalidated` on
both (local and routed snapshots alike are size-invalidated
with rows withheld past 48 MiB; see agent-lifecycle.md).

Notes on individual tools:

- `create_agent` / `send_agent_message` accept `notifyAgentId`
  for durable finish notification of a remote child; it requires
  a remote `serverId` and is refused (not ignored) without one.
  Their `notifyOnFinish` persists on the child local and routed
  alike (routed send forwards it to the destination
  `agent.prompt`): `false` stays silent for later prompts that
  omit it, `true` re-enables.
  With `--caller-agent` injection it defaults to the caller —
  on those two tools only. Other routed tools (list, cancel,
  schedule, …) get no defaulted `notifyAgentId` and route
  normally from an agent-scoped server; passing one explicitly
  there is still refused.
- `create_workspace` `action` accepts `branch-off`,
  `checkout`, and the `checkout-branch` alias (executor/RPC/
  CLI parity); `checkout`/`checkout-branch` require
  `refName`.
- `create_workspace` with `kind: "worktree"` and no
  `worktreeSlug` records an existing worktree at `cwd` (the
  daemon `workspace.create` record path); with a slug it cuts
  a native worktree, and `refName` / `action` require that
  slug. Worktree fields with any other kind refuse.
- `list_workspaces` accepts `includeArchived` and
  `includeBackground` (both excluded by default), local and
  routed alike.
- `list_agents` accepts the same `includeArchived` /
  `includeBackground` pair with the same defaults (both excluded),
  local and routed alike; exact-ID reads (`inspect_agent`,
  `agent_logs`) bypass that discovery filtering.
- `create_agent` inheritance is local-only: with `--caller-agent`
  injection and no `serverId`, an omitted `workspaceId` inherits the
  caller agent's workspace and an omitted `background` inherits the
  caller's setting. With `serverId` neither inherits — the
  destination has no caller workspace to inherit from — so pass both
  explicitly for a routed creation that needs them.
- `agent_logs` reads one timeline page (daemon `agent.logs`,
  routed with `serverId`): `limit` defaults to 200 and must
  be `1..=1000` (the CLI/RPC bound, refused rather than
  clamped), `direction` is `tail`/`after`/`before` — a
  `cursor` (`{seq, epoch?, retirementCount?}` from a
  previous page) alone defaults to `after`, `after`/`before`
  require it, and `tail` refuses it — and `wholeTurns`
  extends the page to turn boundaries. The result is the
  `agent.logs` payload (`items`/`rows`/`retirements`,
  `epoch`, `reset`/`staleCursor`/`gap`, `window`,
  `hasOlder`/`hasNewer`, `startSeq`/`endSeq`,
  `retirementCount`) with the same keys local and routed;
  an unknown agent is `agent_not_found`, never an empty page.
- List rows are enriched, with identical keys local and
  routed (a field an older destination omits fills null or
  its typed default): `list_agents` rows are the core agent
  wire projection (workspace, model/mode, parent, background,
  attention/error, timestamps, pending permissions, children
  — the daemon `agent.list` / CLI `--json` shape),
  `list_workspaces` rows are the redacted workspace record
  (`id` aliases `workspaceId`; kind, display name/title,
  branch/worktree fields, labels/metadata, pinned/archived
  timestamps), and `schedule_list` rows are the redacted
  schedule record minus run history (name, cadence, target,
  next/last/paused/expires timestamps, `maxRuns`,
  `totalRuns`).
- `list_agents` / `list_workspaces` / `schedule_list` /
  `list_providers` / `list_hosts` responses are capped at a
  64 MiB serialized byte budget (envelope included): rows
  are charged as they are built and the listing stops at
  the bound with a `resource_limit` tool error, never a
  partial list. Routed lists enforce the same budget at
  the MCP server on the projected rows, so a destination
  answering many sparse rows cannot expand past it.
- `list_hosts` answers `{self: {serverId}, hosts: [...]}` — the
  discovery surface for `serverId` values.
- `inspect_agent` answers `{agent: <row>}` — the
  `list_agents` row shape for one agent (CLI `inspect
  --json` parity), archived/background included; an unknown
  id is `agent_not_found`, never an empty row. Routed, it
  reads the destination `agent.list` (archived/background
  included) and picks the row — there is no single-agent
  read RPC — under the same `workspace.read` grant as
  `list_agents`, with the same not-found error.
- `list_providers` answers `{providers: [...]}` — the
  daemon `provider.list` catalog (provider, label,
  description, order, available/runnable, models, modes,
  defaultModeId, incomplete, error, capabilities), so a
  caller can pick a provider/model/mode before
  `create_agent` / `switch_provider`. `providerId` narrows
  to one catalog; an unknown id is `provider_unavailable`,
  never an empty list. A catalog read can probe provider
  binaries and settles under the catalog-refresh timeout
  (120 s by default); routed it forwards `provider.list`
  under `daemon.read` in caller and link alike, with no
  30 s link deadline for the same reason. Rows carry the
  same keys local and routed (an older destination's
  omitted fields fill null or their typed default).
- `workspace_status` takes exactly one of `workspaceId` /
  `cwd` (both or neither is `-32602`; explicit null is
  absent, so `{workspaceId, cwd: null}` is the
  `workspaceId` form), matching the daemon
  `workspace.git.status` subject choice without its
  both-present precedence. `workspaceId` resolves the
  workspace record (archived included; unknown is
  `workspace_not_found`) and the snapshot carries that
  `workspaceId` and the record's `cwd`; `cwd` snapshots
  that directory directly and omits `workspaceId`. Routed,
  the chosen subject forwards as-is: a `workspaceId` names
  a destination workspace, a `cwd` a destination
  directory.
- `run_script` runs a named `package.json` script in a workspace
  (`sh -c`, 120s bound, capped output); the script name must exist
  in the manifest before anything executes. With `serverId` it
  forwards `workspace.script.run` to that host (the
  `workspaceId` names a destination workspace;
  `workspace.write` in caller and link alike) and the result
  carries the local key set plus `serverId`. A non-zero script
  exit is a settled result (`success: false`, `exitCode`), not
  a tool error, on both paths. The same operation is the CLI
  `workspace run-script <workspace-id> <script>`.
- `schedule_create` / `schedule_update` `timezone` is UTC
  only (`UTC`, `Etc/UTC`, `GMT`, `Etc/GMT`); cron next-run
  computes UTC, so other zones are refused, not reinterpreted.
  On `schedule_update`, `timezone` alone retimes an existing cron
  schedule, local and routed alike: a routed call first reads the
  destination's schedule list to recover the cron expression,
  then forwards the update with that expression and the new
  timezone. An interval (`everyMs`) schedule refuses it, and an
  unknown schedule id is `schedule_not_found`, on both paths.
  Blank optional schedule strings (`name`, `model`, `modeId`,
  `thinkingOptionId`, `title`, `systemPrompt`) are refused at
  admission on CLI and daemon RPC too, not only here.
- `create_agent` / `schedule_create` config inputs
  (`systemPrompt`, `providerOptions`, `featureValues`,
  `mcpServers`) are size-capped before the call is routed or
  executed, so an oversized value is never cloned into a
  forwarded frame or retained on the agent/schedule record.
  The limits are the core admission caps in
  [data-model.md](data-model.md); the tool schemas advertise
  the entry counts (`maxProperties`) and byte limits.
- `respond_to_permission` requires an explicit `behavior`
  (`allow`/`deny`); omission is never consent. With
  `serverId` it forwards `agent.permission.respond` to the
  host owning the agent and answers the local
  `{agentId, requestId, followUp}` shape plus `serverId`.
  `selectedActionId` is ACP-only (an offered option on the
  same side as `behavior`; unknown or opposite-kind ids
  refuse) and a deny `message` is delivered only where the
  driver has a wire shape for it (OpenCode reject feedback,
  legacy Codex approvals). A field the driver cannot
  deliver refuses with the request still pending — it is
  never acked and silently dropped, and no resolved event
  is published for a refused response. `updatedInput` /
  `interrupt` are not tool arguments: they exist only on
  the daemon RPC response payload, and the core refuses
  meaningful values there too (see agent-lifecycle.md).
- `images` / `attachments` arguments exist in some schemas for
  compatibility but non-empty values are rejected as unsupported.
  On `schedule_create` / `schedule_update` the check is recursive:
  a non-empty field nested in a target argument (for example
  `providerOptions.images`) is refused naming its path, local and
  routed alike, instead of being dropped by the flat target
  builder. Agent-creation fields (`workspaceId`, `background`,
  `autoArchive`, `notifyOnFinish`) are not schedule arguments and
  are refused as unknown.
