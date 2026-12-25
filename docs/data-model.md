# Data Model

## Project identity

Projects are allocated for the exact root selected by the caller, normalized lexically (never canonicalized through symlinks). New project IDs are opaque `prj_<16 hex>` values. Existing remote-shaped or path-shaped IDs are retained as readable compatibility records and are never rekeyed. An active exact root is idempotent; archived-only matches do not resurrect an old project. Workspace `projectId` is stable membership: reconciliation may update git-derived kind and branch metadata, but never rehomes a workspace or changes a project's root, ID, or default name.

`projectKey` is a persisted, opaque equivalence key used only to group the same logical project
across hosts. It is separate from the host-local `projectId`; today's producer prefers a normalized
Git remote and otherwise uses the local project root. Consumers never derive it from live Git.
Creation persists it with the project, and normal boot reconciliation fills it for
older records where the field is absent—there is no migration.

`kind` and `projectKey` are mutable metadata, not identity. Workspace reconciliation watches active project roots and
updates those fields and `updatedAt` when Git facts change, preserving the project's ID, root path,
names, and workspace foreign keys. Attached workspaces are independently refreshed
from their own cwd, so an explicit project root never implies a workspace checkout. Empty projects
are observed too.

The workspace registry model defines placement once: initial directory/worktree construction,
mutable reconciliation fields, and the persisted-to-wire checkout projection. Its update policy
preserves `displayName` and `baseBranch`. `WorkspaceProvisioningService` owns the corresponding
registry writes, so directory opens, agent imports, and worktree creation all enter through that
service instead of constructing records independently. The workspace record is then the durable
placement authority: `cwd` is the exact execution directory, while `worktreeRoot` is the backing
checkout root. They intentionally differ for an exact subproject inside a worktree. Archive,
restore, branch auto-name, and descriptor flows consume those persisted facts rather than
rediscovering ownership from a directory that may already be gone. Reconciliation may refresh
mutable placement facts, but never changes `projectId`, `cwd`, `displayName`, or `baseBranch`.
An explicit base selection is stored in the checkout's Git-directory agents-core metadata and
mirrored to `baseBranch` in every workspace record sharing that checkout. The record keeps
recovery possible after the checkout metadata is deleted. A newly opened workspace inherits
the checkout's selected base; separate worktrees keep separate bases.
Workspace archive runs lifecycle teardown from the exact `cwd` but removes only the backing
`worktreeRoot` after its last active reference disappears. Worktree recovery recreates that backing
checkout from `mainRepoRoot`, then restores the relative path from `worktreeRoot` to `cwd`.

Most stores are JSON files; agent timelines and agent message queues live in the [daemon database](#daemon-database). JSON data is validated at runtime with serde types in `crates/agents-core`. JSON stores write atomically (write to temp file, then rename) and fsync the
parent directory after the rename; deleting a durable state file fsyncs the
parent directory the same way, so a crash cannot resurrect a deleted record
or lose a committed rename. There is no schema-versioning/migration framework for JSON stores — types rely on optional fields with defaults for forward compatibility.

State files use `agents-core.db`/`agents-core.pid`/`agents-plugin.json`; legacy `paseo.db` migrates on first writable open, `paseo.pid` is dual-locked, and `paseo-plugin.json` is still accepted.

Environment variables use `AGENTS_CORE_*` names; legacy `PASEO_*` spellings remain a compat alias (new name wins).

All core stores live under the core home (`$AGENTS_CORE_HOME`, defaults to `~/.agents-core`).
On Unix the home is mode `0700`; an existing home with group/other access
is tightened to `0700` on writable start. The state subdirectories under
it (`agents/`, `projects/`, `schedules/`, `timeline/`, `rewind-intents/`,
`plugin-settings/`, `plugin-installs/`, the skills transaction dir, and
nested `agents/{sanitized-cwd}/`) get the same treatment when created or
written through: created `0700`, tightened when loose, and a symlinked
subdirectory is refused instead of followed. The user worktrees root is
excluded. Generic private writes (atomic state files, lock files, the
database) create only their missing parent components `0700` and refuse
a symlinked immediate parent; pre-existing parents are never chmodded. Skill sync writes each file
via a temp file in the destination directory plus rename (manifest
included), so a crash mid-sync never leaves a torn skill file.

## Store Surface Rules

Store APIs own persistence atomicity and should not make services coordinate raw reads and writes. A good store method maps cleanly to one SQL statement or one SQL transaction, even when the current implementation is JSON files. If a caller needs a queue, lock, read-merge-write loop, or uniqueness race workaround, that behavior belongs behind the store surface.

---

## Directory layout

```
$AGENTS_CORE_HOME/
├── config.json                          # Daemon configuration
├── server-id                            # Stable daemon identifier (plain text, "srv_<base64url>")
├── agents-core.pid                            # Daemon PID lock file
├── local-credential                     # Per-run local client credential (mode 0600)
├── daemon-auth.json                     # Principals/credentials (mode 0600)
├── hosts.json                           # Connected-host registrations (mode 0600)
├── finish-subscriptions.json            # Routed finish-notification intent (mode 0600)
├── agents-core.db                             # Daemon database (SQLite, with -wal and -shm files)
├── worktrees/                           # Default root for core-owned worktrees (worktrees.root)
├── agents/
│   └── {sanitized-cwd}/
│       └── {agentId}.json               # One file per agent
├── schedules/
│   └── {scheduleId}.json                # One file per schedule
├── projects/
│   ├── projects.json                    # Project registry
│   ├── workspaces.json                  # Workspace registry
│   ├── workspace-labels.json            # Shared host-local label catalog
│   └── workspace-labels.transaction.json # Recoverable catalog/assignment compound commit
├── plugin-settings/
│   └── {pluginId}.json                  # Per-plugin settings
└── plugin-installs/
    └── {pluginId}/                      # Git-sourced plugin checkout
```

The `agents/{sanitized-cwd}/` directory name is derived from the agent's `cwd` by stripping the filesystem root and replacing path separators with `-` (Windows drive letters become a `C-` style prefix). Short names keep that exact spelling; a name over 200 bytes, or a dot-unsafe one (`.`/`..`, all dots, trailing dot/space), is truncated and suffixed with `-<sha256(cwd)[..16]>` instead, so a deep cwd still creates its directory and a dot cwd never writes outside `agents/`. Persistent server stores write atomically by writing a temp file in the target directory and then renaming it into place.

---

## 1. Agent Record

**Path:** `$AGENTS_CORE_HOME/agents/{project-dir}/{agentId}.json`

Each agent is stored as a separate JSON file, grouped by project directory.

| Field                | Type                                     | Description                                                                                                                                                                                                                                                                                                                                                                         |
| -------------------- | ---------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id`                 | `string`                                 | UUID, primary key                                                                                                                                                                                                                                                                                                                                                                   |
| `provider`           | `string`                                 | Agent provider (`"claude"`, `"codex"`, `"opencode"`, etc.)                                                                                                                                                                                                                                                                                                                          |
| `cwd`                | `string`                                 | Working directory the agent operates in                                                                                                                                                                                                                                                                                                                                             |
| `workspaceId`        | `string?`                                | Owning workspace id — the single source of ownership. Every agent is stamped with one at create time; legacy cwd-only records are backfilled once at load (the only place a cwd→id mapping exists). Runtime code never infers ownership or status from cwd: status is computed per `workspaceId`, and same-cwd siblings are independent. |
| `createdAt`          | `string` (ISO 8601)                      | Creation timestamp                                                                                                                                                                                                                                                                                                                                                                  |
| `updatedAt`          | `string` (ISO 8601)                      | Last update timestamp                                                                                                                                                                                                                                                                                                                                                               |
| `lastActivityAt`     | `string?` (ISO 8601)                     | Last activity timestamp                                                                                                                                                                                                                                                                                                                                                             |
| `lastUserMessageAt`  | `string?` (ISO 8601)                     | Last user message timestamp                                                                                                                                                                                                                                                                                                                                                         |
| `title`              | `string?`                                | User-visible title                                                                                                                                                                                                                                                                                                                                                                  |
| `labels`             | `Record<string, string>`                 | Key-value labels (default `{}`). The core uses `agents.parent-agent-id` for parentage (dual-written with the legacy `paseo.parent-agent-id` alias, read primary-first) and client-scoped `agents.open-agent-tab.*` labels (legacy `paseo.open-agent-tab.*` still read) while managed subagent tabs are open — see [agent-lifecycle.md](./agent-lifecycle.md)                                                                                                                                                           |
| `metadata`           | `Record<string, JsonValue>`              | Plugin-owned data (default `{}`). The core stores and forwards it and never reads a key. Persisted, default `{}`. Set by `agent.metadata.update.request` (`workspace.write|hub.execute`, feature `metadataUpdate`): replace-whole-object, object required, 64 KiB serialized cap; exposed as `metadata` (with `labels`) on agent JSON                                                                                                                                                                                                   |
| `lastStatus`         | `AgentStatus`                            | One of: `"initializing"`, `"idle"`, `"running"`, `"error"`, `"closed"`. `closed` means the record is resumable but has no live provider runtime; archive remains represented separately by `archivedAt`.                                                                                                                                                                            |
| `lastModeId`         | `string?`                                | Last active mode ID                                                                                                                                                                                                                                                                                                                                                                 |
| `config`             | `SerializableConfig?`                    | Agent session configuration (see below)                                                                                                                                                                                                                                                                                                                                             |
| `runtimeInfo`        | `RuntimeInfo?`                           | Live runtime state (see below)                                                                                                                                                                                                                                                                                                                                                      |
| `features`           | `AgentFeature[]?`                        | Provider-reported features (toggles/selects)                                                                                                                                                                                                                                                                                                                                        |
| `sessionMetrics`     | `AgentMetric[]?`                         | Provider-reported session metrics, already formatted for display; the latest report replaces the list                                                                                                                                                                                                                                                                               |
| `persistence`        | `PersistenceHandle?`                     | Handle for resuming sessions                                                                                                                                                                                                                                                                                                                                                        |
| `lastError`          | `string?` (nullable)                     | Last error message, if any                                                                                                                                                                                                                                                                                                                                                          |
| `requiresAttention`  | `boolean?`                               | Whether the agent needs user attention                                                                                                                                                                                                                                                                                                                                              |
| `attentionReason`    | `"finished" \| "error" \| "permission"?` | Why attention is needed                                                                                                                                                                                                                                                                                                                                                             |
| `attentionTimestamp` | `string?` (ISO 8601)                     | When attention was flagged                                                                                                                                                                                                                                                                                                                                                          |
| `internal`           | `boolean?`                               | Whether this is a system-internal agent                                                                                                                                                                                                                                                                                                                                             |
| `archivedAt`         | `string?` (ISO 8601)                     | Soft-delete timestamp                                                                                                                                                                                                                                                                                                                                                               |
| `lastErrorCode`      | `string?`                                | Machine code for `lastError` (`permission_blocked`, `turn_failed`, …), persisted with it so a later `wait` reports the settled code, not just the message |
| `background`         | `boolean?`                               | Background agent: never raises attention, stays out of default listings; absent means foreground. Fixed at creation |
| `autoArchive`        | `boolean?`                               | Archive after the first terminal turn event (see [agent-lifecycle.md](agent-lifecycle.md)) |

A record file that exists but does not parse is corrupt, not missing:
loads skip it with a warning, primary merge-refresh never tombstones
the in-memory agent for it, and saves refuse with a corrupt-record
error instead of `agent_not_found`, leaving the bytes for manual
recovery. A file deleted by another process is missing: merge
tombstones it and saves report not-found without resurrecting it.
Delete removes the registry record before the queue and timeline, so a
refused delete leaves the agent intact and a crash mid-delete leaves
orphaned rows, never a record whose history was deleted under it.

### Nested: SerializableConfig

| Field              | Type                       | Description                  |
| ------------------ | -------------------------- | ---------------------------- |
| `title`            | `string?`                  | Configured title             |
| `modeId`           | `string?`                  | Configured mode              |
| `model`            | `string?`                  | Configured model             |
| `thinkingOptionId` | `string?`                  | Thinking/reasoning level; delivered only by drivers with `supportsThinkingOption` (Claude, Codex, Pi, ACP with an advertised `thought_level`), rejected at creation otherwise, and validated against the selected model's catalog `thinkingOptions` when declared — see [providers.md](providers.md) |
| `featureValues`    | `Record<string, unknown>?` | Persisted agent `providerOptions` (legacy `featureValues` fold under explicit `providerOptions` at creation); delivered only by drivers with `supportsProviderOptions` (Claude, Codex, OpenCode serve), non-`null` values rejected key-specific at creation otherwise — see [providers.md](providers.md) |
| `extra`            | `Record<string, any>?`     | Provider-specific config     |
| `systemPrompt`     | `string?`                  | Custom system prompt; delivered only by drivers with `supportsSystemPrompt` (Claude, OpenCode serve), rejected at creation otherwise — see [providers.md](providers.md) |
| `mcpServers`       | `Record<string, any>?`     | MCP server configurations; only fields the driver's wire format carries are accepted (Claude: all incl. `alwaysLoad`; Codex: stdio/http-url, no `sse`/`headers`/`alwaysLoad`; ACP: no `alwaysLoad`; no-MCP drivers reject any), rejected key-specific at creation otherwise — see [providers.md](providers.md) |

Client-supplied `systemPrompt`, `providerOptions`/`featureValues`, and
`mcpServers` are size-capped at admission, on agent creation and on
schedule `new-agent` targets alike (every surface: MCP, daemon RPC,
CLI): at most 262144 bytes per field (`providerOptions`/`mcpServers`
serialized, with a 1 MiB retained-size backstop against node-dense
values), at most 64 `providerOptions`/`featureValues` entries, 64 MCP
servers, and 64 `args`/`env`/`headers` entries per server. The folded
`featureValues` + `providerOptions` record must fit the same caps.
Records already on disk over the caps still load and resume; only new
admission (and a schedule run's agent creation) refuses. Operator
provider defaults and daemon system-prompt appends are config, not
client input, and are not capped by this rule.

### Nested: RuntimeInfo

| Field              | Type                       | Description                    |
| ------------------ | -------------------------- | ------------------------------ |
| `provider`         | `string`                   | Active provider                |
| `sessionId`        | `string?`                  | Active session ID              |
| `model`            | `string?`                  | Active model                   |
| `thinkingOptionId` | `string?`                  | Effective thinking option the session applied (after any explicit provider-option override) |
| `modeId`           | `string?`                  | Active mode                    |
| `extra`            | `Record<string, unknown>?` | Provider-specific runtime data |

### Nested: PersistenceHandle

| Field          | Type                   | Description                                                           |
| -------------- | ---------------------- | --------------------------------------------------------------------- |
| `provider`     | `string`               | Provider that owns the session                                        |
| `sessionId`    | `string`               | Session ID for resumption                                             |
| `nativeHandle` | `any?`                 | Provider-specific handle (Codex thread ID, Claude resume token, etc.) |
| `metadata`     | `Record<string, any>?` | Extra metadata                                                        |

### Nested: AgentFeature (discriminated union on `type`)

**Toggle:**

| Field         | Type       |
| ------------- | ---------- |
| `type`        | `"toggle"` |
| `id`          | `string`   |
| `label`       | `string`   |
| `description` | `string?`  |
| `tooltip`     | `string?`  |
| `icon`        | `string?`  |
| `value`       | `boolean`  |

**Select:**

| Field         | Type                  |
| ------------- | --------------------- |
| `type`        | `"select"`            |
| `id`          | `string`              |
| `label`       | `string`              |
| `description` | `string?`             |
| `tooltip`     | `string?`             |
| `icon`        | `string?`             |
| `value`       | `string \| null`      |
| `options`     | `AgentSelectOption[]` |

---

## Runtime-only Terminal Sessions

> **Not implemented.** Terminal/PTY execution is deliberately not
> ported into the headless core (see `REMAINING.md`): there are no live
> terminal sessions, no terminal list/read RPC, and no terminal
> contribution to workspace status today. Only the pure decision
> helpers in `crates/agents-terminal` exist, for a UI consumer to
> build on. The two paragraphs below are the upstream target contract
> for whoever ports terminals; do not build against them yet.
>
> Terminals are live daemon state, not persisted JSON records. A terminal carries a `workspaceId` while it is running; workspace-scoped terminal lists include only terminals with the matching `workspaceId`. Legacy live terminals without an owner remain visible to unscoped terminal reads but contribute to no workspace status.
>
> Terminal activity contributes to the workspace status bucket **per `workspaceId`**: a working terminal drives `running` onto the workspace it carries only. Same-`cwd` siblings are untouched; terminal visibility is likewise `workspaceId`-scoped.

---

## Daemon database

`$AGENTS_CORE_HOME/agents-core.db` is one SQLite file that the core opens at startup
(`crates/agents-store`, over the timeline backends in
`crates/agents-timeline`). Agent timelines and agent message queues live here. Each store is a
schema module: its own table-name prefix and an append-only list of migrations.

- **Migrations.** Startup runs every module's pending migrations in one transaction, so a failed
  migration leaves the file as it was. `schema_versions` records each module's version and
  `min_reader_version`. Mark a migration `breaking` when an older daemon cannot read the result,
  for example a dropped or renamed column. An older daemon then refuses to start with
  `DatabaseSchemaTooNewError`. Additive migrations leave older daemons working, and they ignore
  modules they do not know. This matters because the app and the daemon update separately, and a
  user can run an older daemon on the same `$AGENTS_CORE_HOME`.
- **Failure.** A file that SQLite cannot open stops the daemon with `DatabaseOpenError`, which
  names the path. The daemon does not delete or recreate the file.
- **Access.** The file holds every prompt and reply, so the daemon sets it and its `-wal` and `-shm`
  files to mode `0600` on every open. SQLite gives the WAL files it creates the mode of the database
  file.
- **Durability.** The database uses WAL with `synchronous = NORMAL`. A power loss can drop the
  last commits but does not corrupt the file.
- **Checkpoints.** Writer connections run `wal_autocheckpoint=0` so no
  turn pays the checkpoint stall on its committing thread. A writable
  core checkpoints passively every 30 s from a `spawn_blocking` worker
  with its own connection, plus once at clean stop; read-only cores
  never checkpoint. Last-connection close still checkpoints, so
  short-lived CLI opens do not grow the WAL without bound.
- **Transactions.** Store writes are synchronous, so a transaction never spans an
  `await` point and transactions never interleave.

### Agent timelines

The timeline store owns each agent's history, and its SQLite backend stores the projected rows, the
source ranges, retirements, the open rewind, and provider children in `timeline_*` tables. The text
of a streamed assistant or reasoning message is stored as one chunk per source event, beside its
row, so a chunk never rewrites the message. An earlier file store rewrote the whole transcript on
every update. See [owned history](timeline-sync.md#owned-history).

### Agent message queues

The message-queue store (`crates/agents-store`) stores undelivered per-recipient messages in `agent_message_queue_items`
and monotonic per-recipient sequence counters in `agent_message_queue_recipients`. Message text and
structured payloads are stored as JSON strings so NUL bytes and lone surrogates round-trip exactly.
The core mirrors each recipient's in-memory queue here after every mutation and restores
it at startup (held state included), so queued prompts survive a daemon restart. Admission
with a client `messageId` commits the receipt claim and this mirror in one transaction
(both tables live in the same file). Rewind intents live outside the database, one JSON
file per agent under `rewind-intents/`; see [agent-lifecycle.md](agent-lifecycle.md).

### Agent request receipts

`agent_request_receipts` (schema module `agent_request_receipts` v2, Rust-only) journals
idempotency receipts keyed by `(namespace, scope_id, key)`: request hash, state
(`admitted` | `dispatching` | `completed`), timestamps, and the stored result JSON. It never
stores prompt text. Client idempotency receipts are written for prompts (`agent.prompt`
namespace, scope the agent id, key the client `messageId`), agent creation (`agent.create`,
scope `daemon`, key the `idempotencyKey`, result the assigned agent id), and workspace
creation (`workspace.create`, same scope/key, assigned workspace id). A fourth namespace,
`agent.fork`, is not a client key: it journals fork timeline copies (scope the forked
agent's id, key the source agent id), claimed before the copy starts and deleted after the
forked record is inserted, so a crash mid-copy leaves a journal entry naming the orphan
timeline scope for primary startup reconciliation. Completed client receipts are swept
after 30 days at primary startup (schema v2 adds the `(state, updated_at)` index for the
sweep; admitted/dispatching rows and `agent.fork` journal rows are never swept) — the
retention contract lives in [agent-lifecycle.md](agent-lifecycle.md); see also
[hub.md](hub.md).

---

## 2. Daemon Configuration

**Path:** `$AGENTS_CORE_HOME/config.json`

Single file, validated with `PersistedConfigSchema`.

`agents.skills.selection` stores the orchestration-skill preference for the daemon host, and a
missing value defaults to `{ mode: "all" }`. The daemon does not persist installed state. It
derives installed state from `~/.agents/skills`, `~/.claude/skills`, and `~/.gemini/config/skills`,
and serializes configuration and filesystem convergence through one owner. Codex and Gemini CLI
discover `~/.agents/skills`, while Antigravity discovers `~/.gemini/config/skills`. Updates retire
unchanged files from core-managed copies in `~/.codex/skills` and preserve user edits and
untracked files.

Config is read and validated once at daemon startup. That snapshot drives resolution,
classification, application, and reload bookkeeping. `DaemonConfigStore` owns applying runtime-safe
fields and their removal/default semantics; session handlers and the CLI only relay the structured
result. Normal config patches persist only the requested fields, so launch overrides and resolved
defaults never leak into the file. Startup-only fields remain compared with the daemon's launch
snapshot so a mixed edit can apply its live subset and still name the paths that require restart.

The config RPCs are `daemon.config.get.request` (`daemon.read`) and
`daemon.config.update.request` (`daemon.manage`), gated on
`server_info.features.daemonConfig`; they are local-daemon only and are not forwarded over
connected-host links. `get` returns `{config, restartRequired, storedNoConsumer}`: the stored document with
secret values redacted to `[redacted]` — `daemon.auth.password`, provider
`env`/`options`, MCP `env`/`headers`, plugin settings, and any other
secret-named field, with keys and shape visible — plus the startup-only paths whose stored value differs from the
launch snapshot. `update` takes `{patch}` — a sparse object merged recursively into the raw
document — and returns `{config, applied, restartRequired, storedNoConsumer}` with the same redacted view.
`null` removes a key and restores its default semantics; arrays replace whole, never merge
(see [Profile lists](#profile-lists)). A near-miss spelling of a known key is rejected naming
the likely key; a far-unknown key inside a known section and an unknown top-level section
pass through raw and stay preserved in the file and the read view. Their classification
differs, as stated below.
Known fields are validated before writing, and a malformed patch (or one whose result no
longer parses) leaves the file byte-for-byte unchanged. A patch — and the document it
produces — is capped at 4 MiB serialized, the `config.json` state-file cap; an over-cap
patch is refused before it is normalized or queued on the file lock. `daemon.auth` is not
patchable — password changes go through `daemon.auth.password.set` — and writing the
`[redacted]` sentinel back into any redacted secret field is refused, so a get-modify-update
round trip cannot overwrite a secret; omit unchanged env entries instead.

Live fields are the ones a consumer re-reads per session or per operation:
`daemon.appendSystemPrompt`, `daemon.tools.enabled`,
`daemon.tools.groups.orchestration`/`schedules`/`changeRequests`/`browser`,
`daemon.mcp.enabled`/`injectIntoAgents`, `agents.skills.selection` (only that subtree of
`agents.skills`), `agents.idleRuntimeCleanup`, `agents.catalogRefreshTimeoutMs`,
`agents.providers.<id>.options.*`, `agents.providers.<id>.disallowedTools`,
`agents.providers.<id>.agentsTools`/`paseoTools` `enabled`/`disabledTools`, and
`worktrees.root`. Two `options` keys are excluded from the live class:
Pi's `options.rpcTimeoutMs` is captured when the provider registry is built, and
`options.clientCapabilities` has no consumer (stored-no-consumer, below).
Known provider registry fields — `extends`, `label`, `description`, `order`, `command`,
`args`, `env`, `envPassThrough`, `enabled`, `models`, `additionalModels`, and
Pi's `options.rpcTimeoutMs` — apply when patched through `daemon.config.update`, because the
daemon rebuilds the registry; editing `config.json` directly takes effect on restart or
the next such patch. Applying includes live sessions: each provider's config
fingerprint (hash of its override JSON and resolved `extends`, plus resolved
env) is compared on replace, idle sessions of a changed provider are evicted
and respawn under the new config on the next turn, unchanged providers keep
their sessions across the rebuild-all, and a mid-turn/permission-pending
session is evicted once idle (docs/custom-providers.md). Patch and registry reload are
one cancellation-safe unit: aborting the update handler (revoke, disconnect) while it is
still queued behind another update cancels it before anything commits, but once the
patch commits the reload and live-applied mark run to completion in a detached task, so
the live registry is never left stale behind the stored config. A reload that still
fails after bounded retries leaves the provider paths in `restartRequired` instead of
claiming them applied.
Startup-only fields — `daemon.listen`, `daemon.hostnames`, `daemon.cors.allowedOrigins`,
`daemon.git.*`, `agents.resumeOnStartup`/`resumePrompt`, `pluginsEnabled`, known
`plugins.<id>` fields, and unknown top-level sections — are written immediately but
reported in `restartRequired` until a patch reverts them to their launch value (spelling
an explicit default does not count as a change).
`applied` names only the changed live paths and the changed known provider paths the
registry rebuild took in.

Fields with no consumer are a third class, reported in `storedNoConsumer` (changed paths
on `update`, stored paths on `get`): `log.*`, `daemon.log.*`, `daemon.trustedProxies`,
`daemon.agentProfiles`, `daemon.terminalProfiles`, `daemon.relay.*` (including
`requireProtectedSecurity`), `daemon.browserTools.*`,
`agents.providers.<id>.options.clientCapabilities`,
`agents.providers.<id>.options.rpcTimeoutMs` on every base except Pi
(and a non-positive-integer value on Pi), a non-boolean
`agents.providers.<id>.options.supportsMcpServers` (`"false"`, `0`;
the boolean form is live), the launch fields
(`command`/`args`/`env`/`envPassThrough`) of a `mock`- or
`muse`-base entry plus a `mock`-base entry's
`models`/`additionalModels` (mock is in-process with a fixed
catalog; muse is catalog-only and never spawned, though its
models reach the catalog), `app.baseUrl`,
`worktrees.servicePorts`, `providers.local.modelsDir`, `agents.metadataGeneration`,
`features.dictation`/`features.voiceMode`, and any far-unknown key inside a known section,
`agents.providers.<id>.<unknown>` included. They persist for forward compatibility, but
nothing reads them: they are never `applied` — the provider registry rebuild does not move
them there — and a restart does not make them take effect, so they never appear in
`restartRequired` either. The per-base provider fields above also
make the registry refuse to register that entry as written: it
lists unavailable with an `error` naming the fields
([custom-providers.md](custom-providers.md)); `clientCapabilities`
is the exception, stored without a diagnostic. There is no
file logging: the daemon logs to stderr, and
`log.*`/`daemon.log.*` configure nothing.

`relay.requireProtectedSecurity` in a patch maps to the stored
`daemon.relay.requireProtectedSecurity`; the read view mirrors the effective value at both
paths. The flag defaults to `true`, only an explicit stored `false` opts out, and a malformed
stored value parses as `true` (fail-closed) while a non-boolean patch value is rejected.
No relay transport consumes the flag yet — it is stored-no-consumer (see above) until
enforcement arrives with the relay port ([relay-endpoint-security.md](./relay-endpoint-security.md)). The skills writer persists `agents.skills.selection` through the same store
patch, so a selection save writes only that field.

```
{
  version: 1,
  daemon: {
    listen: "127.0.0.1:6767", // bind address when --host/--port are not given (per-field CLI wins)
    hostnames: true | string[],   // legacy alias `allowedHosts` is migrated on load
    trustedProxies: true | string[], // defaults to ["loopback"]; Express proxy names/CIDRs
    tools: { enabled: boolean, groups: { orchestration, schedules, changeRequests, browser: boolean } },
    mcp: { enabled: boolean, injectIntoAgents: boolean }, // `enabled: false` always disables injection; `injectIntoAgents` is legacy, read only when `tools` is absent
    browserTools: { enabled: boolean },  // stored-no-consumer: no browser tools ship
    git: { maxProcessesPerSecond: number, maxProcessConcurrency: number },
    appendSystemPrompt: string,    // composed into the session system prompt; drivers without supportsSystemPrompt reject agent/session creation while it is set (providers.md)
    terminalProfiles: TerminalProfile[],  // named shell commands; omitted means DEFAULT_TERMINAL_PROFILES
    agentProfiles: AgentProfile[],        // named agent launch bundles; omitted means none
    cors: { allowedOrigins: string[] },
    relay: { enabled: boolean, endpoint: string, publicEndpoint: string, useTls: boolean, publicUseTls: boolean, requireProtectedSecurity: boolean }, // requireProtectedSecurity defaults true, fail-closed; no relay consumer yet
    auth: { password: string }    // bcrypt hash, optional
  },
  app: {
    baseUrl: string
  },
  worktrees?: {
    root?: string            // optional root for new worktrees; defaults to $AGENTS_CORE_HOME/worktrees
    servicePorts?: {         // optional dynamic service port allocation policy
      range?: string         // inclusive range, e.g. "3000-4000"
      portScript?: string    // executable that receives service/workspace context and prints one TCP port
    }
  },
  providers: {
    local: { modelsDir: string }
  },
  agents: {
    skills?: {
      selection?: { mode: "all" } | { mode: "custom", skills: string[] }
    },
    resumeOnStartup: boolean,   // resume interrupted agents on daemon start (agent-lifecycle.md)
    resumePrompt: string,       // prompt sent on resume; default "Resume working."
    idleRuntimeCleanup: boolean, // collect idle runtimes after 1h; live field
    catalogRefreshTimeoutMs: number, // provider catalog refresh bound; live field
    // ProviderOverrideSchema; legacy entries with `command: { mode, ... }` are migrated to the
    // current shape on load via `migrateProviderSettings`. Custom provider IDs must declare
    // `extends` (one of the built-ins or `"acp"`) and `label`.
    providers: Record<providerId, ProviderOverride>,
    metadataGeneration: {
      providers: [{ provider, model?, thinkingOptionId? }],
      instructions?: string
    }
  },
  pluginsEnabled: boolean,
  plugins: Record<pluginId, { source: "directory" | "git", path?, url?, ref?, revision?, subdir?, enabled?, permissions?, settings? }>,
  features: {
    dictation: { enabled, stt: SpeechSttConfig },
    voiceMode: { enabled, llm, stt: SpeechSttConfig, turnDetection, tts: SpeechTtsConfig }
  },
  log: {
    level, format,
    console: { level, format },
    file: { level, path, rotate: { maxSize, maxFiles } }
  }
}
```

All fields are optional with sensible defaults. The live / restart-required /
stored-no-consumer classification is stated above; the daemon does not advertise
`features.agentProfiles`.

Managed plugins appear as directory sources in `config.json`; it owns the active path and enabled
state. `plugins/sources.json` is written atomically and stores only managed kind and the Git acquisition
remote. Installed revision, package/subdirectory identity and ownership root come from retained
artifacts and the fixed managed layout; [plugins.md](plugins.md) describes the plugin source layout. An update prepares a new directory before replacing the active path and
removing the previous version. Old record fields are accepted at the store boundary and ignored;
there is no startup migration or persistent update policy.

### Profile lists

`terminalProfiles` and `agentProfiles` are both whole-list fields: a config patch replaces the
array, never merges entries, so a client sends the complete next list on every add, edit, reorder
and remove. List order is the display order.

Absent and empty mean different things for terminal profiles in the target contract — omitting
the key falls back to the default profile list, while `[]` means the user removed them all.
Agent profiles have no defaults, so both mean none. Neither list has a daemon consumer today
(stored-no-consumer, above); the distinction is preserved in storage for the future consumer.

### Agent provider core tools

`agents.providers` is keyed by the exact provider ID used to launch the agent. The built-in IDs are
`mock`, `claude`, `codex`, `copilot`, `antigravity`, `opencode`,
`opencode-acp`, `pi`, `muse`, `cursor`, `kimi`, `kiro`, and
`trae` (`omp` is not wired; configuring it lists an unavailable
provider with the reason). Custom provider IDs are their literal
configuration keys, such as `my-claude` or `zai`, not the provider named by `extends`.

Each entry may include a core-tool policy:

```json
{
  "agents": {
    "providers": {
      "my-claude": {
        "extends": "claude",
        "label": "My Claude",
        "agentsTools": {
          "enabled": true,
          "disabledTools": ["create_agent"]
        }
      }
    }
  }
}
```

Absent `agentsTools`, or absent fields within it, means core tools are
enabled and all tools are allowed. `enabled: false` disables the
provider's core catalog; `disabledTools` lists exact tool IDs to omit
(`create_agent` above). Unknown IDs in `disabledTools` are a silent
no-op — nothing validates them against the catalog, so a typo disables
nothing and reports nothing. The legacy spelling `paseoTools` is
accepted as an alias on read; `agentsTools` is the primary key and the
one written back. Do not set both spellings on one provider entry.
The browser tool group and voice `speak` tool were removed in the
extraction; their config keys are still parsed and ignored.
This policy controls the catalog presented to an agent. It is not an
authorization boundary for agents that can access the host through a shell.

`daemon.tools` is the global override. When `enabled` is `false`, no
provider receives the core catalog; otherwise each group in
`daemon.tools.groups` and then the provider policy applies. Only two
groups have tools today — `orchestration` and `schedules`.
`changeRequests` and `browser` are parsed and recorded as disabled
groups when set `false`, but the catalog contains no tool in either
group, so both flags currently filter nothing. Plugin tools are not
part of this catalog at all: they are operator-only
(`plugin.tool.call.request` or `agents plugin call`), agents never
receive them, and neither `daemon.tools` nor a provider policy gates
them. `daemon.mcp.enabled: false` disables core-tool injection even
when `daemon.tools` is present. When `daemon.tools` is absent, the
daemon also reads the legacy `daemon.mcp.injectIntoAgents` field.
`daemon.browserTools` is parsed and ignored (stored-no-consumer); no
browser tools ship.

Injection also has opt-outs the policy does not express: a provider
entry with `options.supportsMcpServers: false`, a provider client
that cannot consume per-session MCP servers, the `mock` provider, an
agent record that already carries an `agents-core` (or legacy
`paseo`) MCP server, a missing `agents-mcp` binary, or a config that
fails to load. Operator-configured `mcpServers` on the agent record
are passed through regardless of this policy (subject to the
driver-format validation in [providers.md](providers.md)); the
policy governs only the injected core catalog. A stored server
that no longer parses fails session creation/resume naming the
server instead of being dropped.

The policy is resolved at two different times, and then kept live.
When a session is created, resumed, imported, or reloaded, the core
resolves it to decide whether to inject the `agents-mcp` server at
all (only the enabled/opt-out outcome matters there). The injected
`agents-mcp` process resolves the full policy — global groups plus
the provider's `disabledTools`, for the exact provider ID it was
launched with — at startup, then re-fingerprints `config.json` on
every `tools/list` and `tools/call`: on change it reloads the
config, replaces its provider registry, and re-resolves the policy,
so a daemon config patch that adds or disables a provider, or
changes `daemon.tools` / a provider's `agentsTools`, applies to the
already-injected server without restarting the agent session
(docs/mcp.md). A config that no longer parses, or a launched
provider that is no longer known, refuses tools until the config is
fixed instead of serving the startup registry or widening to the
global policy. The injection decision itself is not revisited: a
policy change does not inject a server into a session that started
without one, or remove the server process from one that has it. A
standalone `agents-mcp` without `--provider` resolves the global
policy only, live the same way.

Target contract (stored-no-consumer today): `agents.metadataGeneration.providers` selects the models for daemon-side metadata tasks: commit messages, PR text, branch names, and generated titles. An empty list is Automatic; a non-empty list is Manual and only those models are tried. `agents.metadataGeneration.instructions` adds host-wide guidance to every metadata generation prompt alongside the built-in or per-project style.

### Git process limits

Git process limits are global to one daemon. The start-rate limit defaults to `64` processes per
second, and the concurrency limit defaults to `8`:

```json
{
  "daemon": {
    "git": {
      "maxProcessesPerSecond": 64,
      "maxProcessConcurrency": 8
    }
  }
}
```

`maxProcessesPerSecond` limits Git process starts in any one-second interval. The allowance can
start as a burst; it does not wait for earlier processes to exit. `maxProcessConcurrency` limits
the number of Git processes that have started but not exited. Which
commands the limits cover is stated below; it is not every `git`
process on the machine.

Commands wait in one of three lanes (`GitPriority` in
`crates/agents-core/src/subprocess.rs`), drained high, then normal,
then background, FIFO within a lane:

- `High` — the orchestrator's `git_text` path only: native worktree
  create/remove/prune and the archive/restore worktree operations.
- `Background` — file-observer work only: watcher-triggered status
  refreshes, git-directory discovery, and ignored-root scans.
- `Normal` — everything else that runs `git` through the bounded
  runner, including explicit `workspace.git.status` reads, plugin git
  clone/fetch/checkout, and reconciliation reads. There is no
  background fetch/poll lane today; work that is not listed above is
  normal-lane, however periodic it is.

Either limit clamps to `1..=4096`: a zero, negative, or huge
configured value (including one past `u32` range) never disables
or wraps the limiter. Queueing counts against the command's own
timeout — a command that cannot start within it times out in the
queue instead of getting a fresh timeout once it starts — and at
most 1024 commands queue; past that, new commands fail fast
instead of piling up waiter threads.

Only a direct `git` program through the shared bounded runner takes a
permit. Forge CLIs (`gh`/`glab`/`tea`) do not count against either
limit — including any `git` they spawn as a grandchild, which the
limiter never sees — and neither does a `git` invoked outside the
runner. Workspace-git reads, the file observer, and plugin git all
count, in their lanes above.

Environment variables override `config.json`:

| Environment variable                 | Setting                  |
| ------------------------------------ | ------------------------ |
| `AGENTS_CORE_GIT_MAX_PROCESSES_PER_SECOND` | `maxProcessesPerSecond`  |
| `AGENTS_CORE_GIT_MAX_PROCESS_CONCURRENCY`  | `maxProcessConcurrency`  |
| `AGENTS_CORE_GIT_CONCURRENCY`              | Legacy concurrency alias |

Each name also accepts its legacy `PASEO_*` spelling (the
`AGENTS_CORE_*` name wins). `AGENTS_CORE_GIT_MAX_PROCESS_CONCURRENCY`
wins when it and the legacy concurrency alias are both set. The Rust
daemon resolves env over `config.json` once at core start. There is
no reload command yet: config and environment changes require a
daemon restart.

`features.dictation` and `features.voiceMode` are persisted compat-only since the speech runtime was excised: the daemon config store still merges and re-saves them, and no runtime reads them.

---

## 3. Schedule

**Path:** `$AGENTS_CORE_HOME/schedules/{id}.json`

One file per schedule. ID is 8 hex characters.

| Field       | Type                                  | Description                      |
| ----------- | ------------------------------------- | -------------------------------- |
| `id`        | `string`                              | 8-char hex ID                    |
| `name`      | `string?`                             | Human-readable name              |
| `prompt`    | `string`                              | The prompt to send               |
| `cadence`   | `ScheduleCadence`                     | Timing (see below)               |
| `target`    | `ScheduleTarget`                      | What to run (see below)          |
| `status`    | `"active" \| "paused" \| "completed"` | Current state                    |
| `createdAt` | `string` (ISO 8601)                   |                                  |
| `updatedAt` | `string` (ISO 8601)                   |                                  |
| `nextRunAt` | `string?` (ISO 8601)                  | Next scheduled execution         |
| `lastRunAt` | `string?` (ISO 8601)                  | Last execution time              |
| `pausedAt`  | `string?` (ISO 8601)                  | When paused                      |
| `expiresAt` | `string?` (ISO 8601)                  | Legacy auto-expire time (see below) |
| `maxRuns`   | `number?`                             | Max executions before completing |
| `totalRuns` | `number`                              | Durable execution count, including runs trimmed from `runs`; `maxRuns` compares against this, not the history length |
| `runs`      | `ScheduleRun[]`                       | Execution history (newest 50 kept; a due tick skips while a run of the same schedule is executing)                |

`nextRunAt` is computed on create, pause, resume, and update; it is
`null` while paused or completed. When `totalRuns` reaches `maxRuns`
the schedule becomes `completed` with `nextRunAt: null` — including
`maxRuns: 0` at creation (it never fires) and an update lowering
`maxRuns` to or below `totalRuns`. Raising `maxRuns` (or clearing it)
on a completed schedule reactivates it when a next run can still land
at or before `expiresAt` (back to `paused` if it was paused before it
completed); reactivation and cadence changes reset the timing baseline
to the update instant, like resume, so neither fires immediately off a
stale `lastRunAt`. `expiresAt` is legacy-only: no create or
update surface sets it
(new schedules persist without it), but a record that already
carries one is honored — no next run lands after it, and a
completed schedule only reactivates when a run can still land at
or before it. Likewise the `target` is fixed at creation: schedule
update carries only `name`, `prompt`, `cadence`, and `maxRuns`
(plus the cadence `timezone` retime), so retargeting a schedule
means deleting and recreating it. An update with no field set is refused
(`invalid_request`) in the core, so CLI, daemon RPC, and MCP
all refuse the empty no-op instead of bumping `updatedAt` on a
change that never happened. Records written before `totalRuns` existed load it
as 0 and seed the count from the retained `runs`; a history already
trimmed to 50 therefore undercounts, and such a schedule may run past
its cap by the number of runs already trimmed before the counter
catches up.

### Nested: ScheduleCadence (discriminated union on `type`)

- `{ type: "cron", expression: string, timezone?: string }` — canonical cadence for new writes; absent `timezone` means UTC; non-UTC timezones are rejected until tz-aware compute exists
- `{ type: "every", everyMs: number }` — legacy rolling interval, still readable and executable during the compatibility window. Admission enforces `1000 ≤ everyMs ≤ 31622400000` (1s–366d); a below-floor value already on disk still loads and fires. The daemon ticks every 15s, so the effective fire floor is ~15s regardless of a smaller `everyMs`; missed intervals coalesce into one run, they do not burst.

### Nested: ScheduleTarget (discriminated union on `type`)

- `{ type: "agent", agentId: string }` — send to existing agent
- `{ type: "new-agent", config: { provider, cwd, modeId?, model?, thinkingOptionId?, title?, providerOptions?, featureValues?, systemPrompt?, mcpServers? } }` — create a new agent

The nested camelCase shape above is canonical: it is what the daemon
persists and returns. Readers also accept the legacy flattened form
(`{ type: "new-agent", provider, cwd, mode_id?, model?,
thinking_option_id?, title?, provider_options?, feature_values?,
system_prompt?, mcp_servers? }`, flat camelCase siblings, and
`{ type: "agent", agent_id }`); when both are present the nested
`config` value wins per field, and the next rewrite migrates the
file to the canonical shape. Wrong-typed fields are parse errors,
never silent drops, and so is any other key on the target or inside
`config`: agent-creation fields a schedule target does not carry
(`workspaceId`, `background`, `autoArchive`, `notifyOnFinish`, …)
fail admission naming the field instead of storing a schedule that
ignores them (the opaque `providerOptions`/`featureValues` maps and
`mcpServers` values keep their own key rules). Schedule
create/update also refuse a non-empty `images`/`attachments` field
at any nesting depth (`target.config.images`, …) with
`attachments_unsupported` naming the path, on daemon RPC and MCP
alike; absent/`null`/empty stays compatible. Every `config` field
reaches the run's agent at tick time: `thinkingOptionId`, `title`
(falling back to the schedule name, then `schedule {id}`),
`systemPrompt`, and `mcpServers` pass
through, and legacy `featureValues` fold under `providerOptions`
(explicit options win per key, plain objects deep-merge) before
provider-default merging. Creation validates a non-empty prompt,
non-empty `provider`/`cwd` for `new-agent`, and that an `agent`
target exists at creation time. A `new-agent` target's cwd must
exist at admission, and its `modeId` must be one the provider
catalog offers when the provider is registered in the creating
process (agent creation's catalog rule and errors), so a typo
fails creation instead of every run. An unregistered provider is
admitted with its mode unchecked beyond cwd existence: a
registry provider may appear later (a custom provider added to
`agents.providers`, or a registry the creating process does not
share). A plugin-contributed provider never satisfies this —
contributed providers are an operator surface that does not
join the provider registry or the agent lifecycle
([plugins.md](plugins.md)), so a schedule naming one fails
every run until the target is recreated with a registry
provider. Tick-time agent creation
re-validates provider/mode/cwd plus `providerOptions`,
`systemPrompt`, and `thinkingOptionId`, recording a failed run
if the provider never appears or the mode is still unknown. Optional strings (`name`, and
`model`/`modeId`/`thinkingOptionId`/`title`/`systemPrompt` in the
target config) refuse a present-but-blank value at admission on
every surface (CLI, daemon RPC, MCP) — omission is the absent
form, and clearing a name on update is `null`/`--clear-name`, not
a blank string. A stored record with a blank
`model`/`modeId`/`thinkingOptionId` is quarantined on load like a
blank `provider`/`cwd` (it could only fail every run); blank
`title`/`systemPrompt`/`name` records written before the check
still load, since run time filters them to absent. A schedule file that cannot be read
or parsed is skipped with a warning naming the file (left in place
for the operator); the remaining schedules still load and fire.
`schedule.list.request` reloads the directory first when its
stat fingerprint changed, so a schedule a secondary process
(CLI/MCP) created, edited, or deleted lists immediately
instead of at the next tick; `workspace.labels.list.request`
refreshes external state the same way for a secondary label
edit. Schedule RPC authority is in [permissions.md](permissions.md).

### Nested: ScheduleRun

| Field          | Type                                   | Description             |
| -------------- | -------------------------------------- | ----------------------- |
| `id`           | `string`                               | Run ID                  |
| `scheduledFor` | `string` (ISO 8601)                    | Intended execution time |
| `startedAt`    | `string` (ISO 8601)                    |                         |
| `endedAt`      | `string?` (ISO 8601)                   |                         |
| `status`       | `"running" \| "succeeded" \| "failed"` |                         |
| `agentId`      | `string?` (UUID)                       | Agent used for this run |
| `output`       | `string?`                              | Agent output text       |
| `error`        | `string?`                              | Error message if failed |

---

## 4. Project Registry

**Path:** `$AGENTS_CORE_HOME/projects/projects.json`

Array of project records.

| Field                | Type                        | Description                                                                                                                                |
| -------------------- | --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `projectId`          | `string`                    | Host-local primary key; new records use opaque `prj_<16 hex>` IDs                                                                          |
| `projectKey`         | `string \| null`            | Persisted opaque cross-host grouping key; reconciliation backfills absent values                                                           |
| `rootPath`           | `string`                    | Exact lexically normalized selected root; never realpathed                                                                                 |
| `kind`               | `"git" \| "non_git"`        | Mutable Git observation about `rootPath`, never a membership key                                                                           |
| `displayName`        | `string`                    | Selected-root basename, stable across remote and Git changes                                                                               |
| `customName`         | `string \| null`            | User-set override layered over `displayName`. Null means "use the derived name".                                                           |
| `customIconRevision` | `string \| null`            | Identifies the host-local custom icon stored under `projects/icons/`. Null means the icon is discovered by scanning the project directory. |
| `createdAt`          | `string` (ISO 8601)         |                                                                                                                                            |
| `updatedAt`          | `string` (ISO 8601)         |                                                                                                                                            |
| `archivedAt`         | `string \| null` (ISO 8601) | Soft-delete timestamp; required nullable                                                                                                   |

Uploading a file and pasting a website or image URL are two ways of _acquiring_ the same custom
icon. The client fetches URL imports and sends their bytes through the upload RPC. The daemon never
receives or fetches the URL; it validates the uploaded bytes, stores them, and records a new
`customIconRevision`. Going back to automatic deletes the stored image, as does removing the
project.

Custom icons are not implemented yet: no upload RPC, no `projects/icons/` storage, and no
discovery scan. The acquisition shape above is the design contract; the remaining choices
(accepted formats and size limits, revision naming, serving bytes back to clients) are owner
decisions, so this unit only preserves `customIconRevision` (explicit null included) and any
unknown project fields through load/save instead of inventing them.

Active exact roots are idempotent using lexical platform-equivalence semantics. Existing legacy
remote-shaped and path-shaped IDs remain readable, including duplicate roots; reconciliation never
merges them, transfers names, archives them, or moves workspace foreign keys. An explicit
workspace `projectId` is authoritative when it names an active project, regardless of cwd
containment. Archived-only exact-root records are not resurrected by explicit add/open; a fresh
opaque project is allocated instead. Agent restore is separate and restores the agent's existing
workspace together with its owning project.

---

## 5. Workspace Registry

**Path:** `$AGENTS_CORE_HOME/projects/workspaces.json`

Array of workspace records. A workspace is a specific working directory within a project.

| Field                          | Type                                                         | Description                                                                                                                                                                                   |
| ------------------------------ | ------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `workspaceId`                  | `string`                                                     | Opaque stable identifier (`wks_<hex>`), generated independently of the directory. MUST NOT be treated as a path; compare by exact equality. Use the `cwd` field for directory access.         |
| `projectId`                    | `string`                                                     | FK to Project.projectId; the workspace's stable project membership                                                                                                                            |
| `cwd`                          | `string`                                                     | Exact execution directory selected for agents, files, scripts, and setup                                                                                                                      |
| `kind`                         | `"local_checkout" \| "worktree" \| "directory"`              | Mutable checkout classification                                                                                                                                                               |
| `displayName`                  | `string`                                                     | The human name (the generated/derived title). Decoupled from `branch` by construction.                                                                                                        |
| `title`                        | `string \| null`                                             | User-set name override layered over `displayName`. Null means "use `displayName`".                                                                                                            |
| `branch`                       | `string \| null`                                             | The current Git branch for git-backed workspaces. Separate from `displayName`/`title`; a background branch refresh never rewrites the name.                                                   |
| `worktreeRoot`                 | `string \| null`                                             | Backing checkout/worktree root. May differ from `cwd` for exact subprojects and remains persisted after the worktree is deleted so restore can reproduce the placement.                       |
| `baseBranch`                   | `string \| null`                                             | Current base retained across archive and restore. Explicit selections and branch-off creation store exact refs; older records may store branch names. Null means no recorded base.            |
| `isAgentsOwnedWorktree`         | `boolean`                                                    | Whether the core owns and may remove/recreate the backing `worktreeRoot`                                                                                                                         |
| `mainRepoRoot`                 | `string \| null`                                             | Main repository root for worktree checkouts, independent of both exact `cwd` and backing `worktreeRoot`                                                                                       |
| `createdAt`                    | `string` (ISO 8601)                                          |                                                                                                                                                                                               |
| `updatedAt`                    | `string` (ISO 8601)                                          |                                                                                                                                                                                               |
| `archivedAt`                   | `string \| null` (ISO 8601)                                  | Soft-delete; required nullable                                                                                                                                                                |
| `autoArchivedChangeRequestUrl` | `string \| null` (target)                                    | **Target contract, not implemented:** no code writes or reads this field today (it only round-trips as an unknown field, below). Design: change request whose merged state triggered auto-archive; restore replaces it with the current merged change request, when present, so repeated snapshots cannot archive the workspace again. |
| `labels`                       | `string[]?`                                                  | Normalized display names assigned from this host's shared label catalog. Missing means unlabelled.                                                                                            |
| `metadata`                     | `Record<string, JsonValue>`                                  | Plugin-owned data (default `{}`). The core stores and forwards it and never reads a key. Set at creation or by `workspace.metadata.update.request` (`workspace.manage`, feature `metadataUpdate`): replace-whole-object, object required, 64 KiB serialized cap                                         |
| `pinnedAt`                     | `string \| null` (ISO 8601)                                  | Pinned-to-top-of-sidebar timestamp; null means "not pinned"                                                                                                                                   |
| `background`                   | `boolean?`                                                    | Background workspace: hidden from default lists/discovery unless `includeBackground`; absent means foreground. Fixed at creation (see [agent-lifecycle.md](agent-lifecycle.md)) |
| `parentWorkspaceId`            | `string?`                                                     | Informational ancestry: the caller's workspace when an agent-scoped creation made this workspace. Absent for unscoped/existing workspaces; never inferred from directories, projects, or branches |
| `untrustedSource`              | `{ kind: "change_request", forge, number, headRepository }?` (target) | **Target contract, not implemented:** not a modeled field today — it rides the unknown-field preservation (`extra`) and nothing captures, checks, or removes it, so it gates no automation. Design: provenance captured when a cross-repository change request creates the workspace; missing means repository automation is allowed; explicit setup removes the field. |

> **Opaque-ID invariant:** `workspaceId` is opaque identity, never a filesystem path. Filesystem and git operations take `cwd`/`workspaceDirectory` only — never the id. A compatibility-only first-materialization bootstrap still groups pre-registry agent records by path and Git remote so existing installs retain their legacy records. That grouping never runs against a live registry, and its keys are not runtime project or workspace identity.

### Workspace label catalog

**Path:** `$AGENTS_CORE_HOME/projects/workspace-labels.json`

The catalog is shared by every workspace on one host. A definition contains a display name and one
of the ten identity colour names; trimmed, collapsed, case-insensitive name identity is
unique within that file. Definitions have no portable ID or principal owner and remain after their
last assignment. Editing a label takes a new name, a new colour, or both in one commit, so the two
fields cannot land half-applied. Workspaces store label names, so a rename and a delete rewrite
workspace assignments through one serialized compound commit while a recolour is catalog-only; a
rename onto a name the host already has is refused rather than merged. A prepared
`workspace-labels.transaction.json` contains both before and after images. The daemon writes the
catalog and workspace files, then atomically changes the transaction to committed; that phase
change is the durable commit point. Primary recovery runs under the workspace registry flock
(`projects/registry.lock`, bounded wait, the same lock write sections
take), so a prepared marker belonging to a label transaction another
process is still committing is never rolled back from underneath it.
Recovery rolls prepared transactions back before either
directory is served. A committed marker proves both data files were already written, so recovery
only loads the current catalog and retries marker cleanup; it never reapplies stale workspace
after-images over later registry mutations. A request rejected before the commit point therefore
cannot take effect after restart. If the live daemon cannot determine or restore the durable state,
the workspace registry freezes every write and later label mutations fail with
`workspace_label_storage_uncertain` until daemon restart performs recovery. Reads remain available,
but may reflect the last acknowledged cache until restart. Workspace directory and catalog updates
publish only after the commit point; publication failure does not roll durable state back.

The catalog is served by `workspace.labels.list.request` (`workspace.read|hub.execute`, feature
`workspaceLabels`; the payload also carries the ten `colors`) and mutated under
`workspace.manage` only: `workspace.labels.create.request` (`{name, color}`),
`workspace.labels.update.request` (`{name, newName?, color?}` — at least one edit field), and
`workspace.labels.delete.request` (`{name}`), each answering `{label, labels}` with the whole
catalog. Assignment is `workspace.labels.set.request` (`{workspaceId, labels}`, also
`workspace.manage`): at most 1024 names per request (more is `invalid_request`, checked
before any lookup), names are normalized and looked up case-insensitively, unknown names fail
with `workspace_label_not_found`, duplicates collapse, the stored names are the catalog display
names, and an empty array clears the assignment back to absent. Duplicate creation or a rename
onto an existing name fails with `workspace_label_already_exists`; an empty name, a normalized
name over 128 bytes, or a colour outside the ten fails with `workspace_label_invalid` (the
rejected colour/name echo in the error is capped at 256 bytes). The catalog holds at most 1024
entries (creating past that fails `resource_limit`) and each entry's preserved unknown fields
are capped at 4 KiB retained; a planted catalog violating any of these bounds — like a duplicate
name or bad colour — freezes registry writes until the file is fixed, while reads stay available.
Mutation responses build `{label, labels}` row by row under the same bounded-rows budget as
`workspace.labels.list`, never by cloning the whole catalog first. The CLI mirrors this as
`agents workspace labels ls|create|update|delete|set`. Secondary/read-only loads never perform
transaction recovery: a prepared or corrupt marker freezes their writes with the same uncertain
error while the marker is present. A daemon read-refresh that merely races a CLI
label transaction in flight skips that merge pass and freezes nothing; an external
freeze (leftover marker, invalid catalog) clears on the next refresh/write once the
cause is gone, instead of lasting until restart.

Pinning is `workspace.pin.set.request` (`{workspaceId, pinned}`, `workspace.manage` only — no
`hub.execute` widening — feature `workspacePinSet`; CLI `agents workspace pin|unpin`): pin stamps
`pinnedAt`, unpin clears it to explicit null, and re-pinning keeps the original timestamp so a
retry cannot reorder the sidebar. Project and workspace records preserve unknown fields through
load/save, and every `| null` field above serializes as an explicit null; only the `?` fields
(`labels`, `untrustedSource`) stay absent when unset.

`projectId` is still a real FK: workspace records should have a matching project record. Read-only
history surfaces tolerate transient orphaned workspaces by omitting those rows so one bad FK cannot
blank the whole History screen, but mutation paths should repair or remove the orphaned state rather
than treating it as valid.

---

## 6. Daemon meta files

These small files are not validated as full schemas but are persisted under `$AGENTS_CORE_HOME` for daemon identity and runtime coordination.

| Path                  | Format                                                         | Notes                                                                             |
| --------------------- | -------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| `server-id`           | Plain text, e.g. `srv_<base64url>`                             | Stable per-`$AGENTS_CORE_HOME` daemon ID. Overridable via `AGENTS_CORE_SERVER_ID` env.        |
| `daemon-auth.json`    | Principals + credential hashes | Mode `0600`; see [permissions.md](./permissions.md). |
| `hosts.json`          | Connected-host registrations | Mode `0600`, holds destination credentials; see [connected-hosts.md](./connected-hosts.md). |
| `finish-subscriptions.json` | Routed finish-notification intent | Mode `0600`; see [connected-hosts.md](./connected-hosts.md). |
| `agents-core.pid`           | JSON `{ pid, startedAt }`                                      | Daemon home lock: the daemon holds an exclusive non-blocking `flock` on it from before primary start for its whole lifetime, so a second daemon on the same `$AGENTS_CORE_HOME` exits naming the holder, before recovery or `local-credential` rotation. The record is diagnostic only — a stale file left by a crashed daemon never blocks a restart, and it is not deleted on shutdown. Non-Unix has no flock; the record is still written and the socket bind is the only guard. |
| `local-credential`    | 32 random bytes encoded as base64url text                      | Rotated before each listen and deleted on shutdown; mode `0600`.                  |
There is no `daemon.log` file and no relay keypair file: the daemon logs to stderr, `log.*`
config is stored-no-consumer, and no relay transport is implemented.

---
