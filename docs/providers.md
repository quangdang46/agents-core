# Providers

A provider is an adapter that runs one kind of coding agent behind the
core's `AgentClient` / `AgentSession` traits
(`crates/agents-core/src/provider.rs`). Adapters live in
`crates/agents-providers`; `agents-core` never spawns a provider process
itself — the adapters do. Providers handle their own login, and provider
API keys reach the adapter's child through inherited known key variables,
configured `env`, or `envPassThrough` (see
[custom-providers.md](custom-providers.md) and
[SECURITY.md](../SECURITY.md#agent-authentication)).

User-facing configuration (profiles, custom binaries, ACP agents) is
[custom-providers.md](custom-providers.md). This doc is for adding or
changing an adapter in code.

## Built-in adapters

| Adapter | Transport | Providers |
| --- | --- | --- |
| `mock.rs` | In-process fake | `mock` (tests, demos) |
| `cli.rs` | Launch specs (binary/modes/models) for the CLI providers, plus the one-shot fallback client | Specs: Claude Code, Codex, OpenCode, Pi, Copilot, Antigravity, Muse Code — but the registered drivers are `claude.rs`/`codex.rs`/`opencode.rs`/`pi.rs` for the first four and ACP for Copilot/Antigravity; only Muse Code runs on the `cli.rs` client, catalog-only |
| `claude.rs` | Claude Code interactive stream-json driver | Claude Code |
| `acp.rs` | ACP over stdio JSON-RPC | Cursor, Kimi, Kiro, Trae, Copilot, Antigravity (`agy acp`), OpenCode (`opencode-acp`, opt-in) |
| `codex.rs` | Codex AppServer over stdio JSON-RPC | Codex (interactive) |
| `opencode.rs` | `opencode serve` HTTP + SSE | OpenCode |
| `pi.rs` | Pi JSONL RPC (`pi --mode rpc`) | Pi |
| `msp.rs` | Muse Session Protocol (`muse serve`, one host per session) | Muse Code |
| `jsonrpc.rs` / `process.rs` | Shared newline-delimited JSON-RPC transport; spawn and binary-resolution helpers | — |

`registry.rs` builds the built-in registry (`builtin_registry()`):
mock, the proven interactive drivers (Claude Code, Codex, OpenCode,
Pi), the CLI launch specs, and the ACP specs (registered last, so
an ACP spec wins over a CLI spec for the same id — Copilot and
Antigravity run over ACP, their one-shot forms unavailable). The
unproven ACP specs (Cursor, Kimi, Kiro, Trae, Copilot, Antigravity)
are registered anyway, configured from vendor docs; only
`opencode-acp` is proven live in this repo, so those ids list and
attempt to run, but no live proof backs them yet. Muse
Code stays catalog/library only until its live proof unblocks.

## Capability matrix

`provider.list` (and `agents provider catalog <id>`) carries each
provider's `capabilities` flags as the client reports them
(`AgentClient::capabilities_snapshot`); diagnostic entries (broken
config, no client) omit the field, and an absent field or absent
optional flag means unknown, never unsupported. This matrix is the
pre-spawn view of the built-in registry and is drift-tested against
the constructors (`capability_matrix_matches_constructors` in
`crates/agents-providers/src/registry.rs`): change a flag and this
table in the same commit.

| Provider | Rewind | Fork | Dynamic modes | MCP servers | Persistence | Reasoning stream | System prompt | Thinking option | Provider options | HTTP MCP |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `mock` | yes | yes | yes | yes | yes | no | no | yes | no | unknown |
| `claude` | no | no | yes | yes | yes | yes | yes | yes | yes | unknown |
| `codex` | yes | yes | yes | yes | yes | yes | no | yes | yes | unknown |
| `opencode` | no | no | yes | no | yes | yes | yes | no | yes | unknown |
| `pi` | yes | yes | no | no | yes | yes | no | yes | no | unknown |
| `muse` | no | no | no | no | no | no | no | no | no | unknown |
| `cursor` | no | unknown | unknown | yes | unknown | yes | no | yes | no | unknown |
| `kimi` | no | unknown | unknown | yes | unknown | yes | no | yes | no | unknown |
| `kiro` | no | unknown | unknown | yes | unknown | yes | no | yes | no | unknown |
| `trae` | no | unknown | unknown | yes | unknown | yes | no | yes | no | unknown |
| `copilot` | no | unknown | unknown | yes | unknown | yes | no | yes | no | unknown |
| `antigravity` | no | unknown | unknown | yes | unknown | yes | no | yes | no | unknown |
| `opencode-acp` | no | unknown | unknown | yes | unknown | yes | no | yes | no | unknown |

Notes:

- Claude dynamic modes are real: mode is launch argv, so `set_mode`
  respawns the session with `--resume` and the new mode on the next
  turn. Codex likewise respawns and `thread/resume`s; OpenCode reads
  the mode per prompt/permission ask; Pi accepts only its `default`
  mode, hence no dynamic modes. The library-only MSP client
  is the same: its mode id is never sent (`session/start`
  hardcodes `approvalMode: "onRequest"` and no proven
  mode-to-approvalMode mapping is wired), so its catalog
  publishes only `default`, `supportsDynamicModes` is
  `false`, and a non-default mode rejects at create, resume,
  and `set_mode`. Its model rides `session/start` only:
  `session/resume` sends no model, so a requested resume
  model the resumed session does not report rejects instead
  of stamping locally, and a live `set_model` change rejects
  the same way. Provider-supplied ids retained or echoed
  back are capped at 8 KiB where they are extracted
  (`MAX_PROVIDER_ID_BYTES`): session/native ids, permission
  request ids, and MSP cursors. An over-cap session id
  refuses creation (or reads as absent on stream-capture
  paths), an over-cap permission id is auto-denied at
  admission, and an over-cap persisted handle is stale —
  the value is never stored for the session's life,
  persisted, or echoed back on resume/respond.
- Catalog modes carry `isUnattended` only when the semantics are
  known: `true` for Claude `bypassPermissions` and Codex/OpenCode
  `full-access`, `false` for the other built-in Claude/Codex/
  OpenCode/Pi/mock modes, and absent for ACP-advertised modes
  and the catalog-only Muse/MSP modes, whose
  approval behaviour the core cannot prove. Absent means unknown,
  never attended; do not guess it from a mode's name.
- Pi/Codex rewind+fork are wired (Pi fork-style cut, Codex
  `thread/fork`); Claude/OpenCode/ACP have no wired conversation
  rewind. ACP `session/fork` clones at the current position only.
- Four optional flags are not matrix columns because every
  built-in answers the same: `supportsRewindFiles`,
  `supportsRewindBoth`, `supportsSessionListing`, and
  `supportsNativeAgentsTools` are `false` for all built-ins —
  rewind cuts conversation only (no file restore), no driver
  wires a session-listing surface, and core tools ride MCP
  injection rather than native delivery. Absent still means
  unknown for an embedder client that never declares them.
  The legacy `supportsNativePaseoTools` spelling is still read
  as an alias; serialization emits the agents spelling only.
- ACP fork/persistence/http-MCP are learned from `initialize`
  (`sessionCapabilities.fork` / `agentCapabilities.loadSession` /
  `agentCapabilities.mcpCapabilities.http`), and dynamic modes
  from the session's advertised mode `configOptions` select:
  before the first spawn fork and http-MCP are unknown (flags
  absent) and persistence and dynamic modes are unproven
  (reported `false`, never claimed — the bools have no unknown
  spelling); after a session spawns, the client caches the
  learned flags and `provider.list` reports them, and the
  session itself reports `supportsDynamicModes` only while it
  advertises a mode select (a `config_option_update` adding or
  removing the select flips it) and `supportsHttpMcpServers`
  as the learned http answer. Every other driver's
  `supportsHttpMcpServers` flag is absent (unknown, never
  unsupported); whether an http server is delivered or
  rejected is the MCP note below, not that flag. A custom
  `extends: "acp"` provider follows the same rule. The ACP
  `initialize` result must report `protocolVersion` as exactly
  the integer `1` this client sends: missing, wrong-typed
  (string/float/null/bool), and unsupported integers all refuse
  session creation/resume before `session/new`/`session/load`,
  with distinct errors.
- System prompt (`supportsSystemPrompt`): only the Claude driver
  (`--append-system-prompt` on every spawn/respawn) and the OpenCode
  serve driver (prompt body `system` on every turn) deliver the
  composed prompt — agent `systemPrompt` plus the embedder append
  and `daemon.appendSystemPrompt`, merged ahead of the provider
  option (`providerOptions.appendSystemPrompt` for Claude,
  `providerOptions.system` for OpenCode). Every other driver,
  `opencode-acp` and the one-shot CLI fallback for non-Claude
  bases included, rejects a
  non-blank composed prompt at agent creation and again at session
  creation/resume; no proven prompt shape is wired for them, and a
  silent drop is the bug this replaces. Custom providers inherit
  their base driver's answer through `extends`. A schedule
  `new-agent` target is not provider-checked at schedule creation
  (the provider may register later), so an unsupported target fails
  each run's agent creation with the same error.
- Thinking option (`supportsThinkingOption`): Claude delivers
  `thinkingOptionId` as `--effort` on every spawn/respawn (only
  `low`/`medium`/`high`/`xhigh`/`max`; a live change respawns
  with `--resume`), Codex as thread config
  `model_reasoning_effort` on `thread/start`/`thread/resume`/
  `thread/fork` (a live change respawns and `thread/resume`s),
  Pi as `--thinking` at spawn (no live shape is wired, so
  changing it on a live Pi session refuses; it applies at the
  next create/resume), and ACP as `session/set_config_option`
  on the advertised `thought_level` select (OpenCode's
  `effort` id included) — an ACP agent that does not advertise
  that select, or advertises values not containing the id,
  rejects the selection at session creation. The one-shot CLI
  fallback delivers it for Claude/Codex bases only. The mock
  records it as session state and declares `low`/`medium`/`high`
  in its (complete) catalog; an undeclared id rejects at
  create/resume and on a live `set_thinking_option`. OpenCode
  serve, Muse, and every other driver reject a non-blank
  `thinkingOptionId` at agent creation and again at session
  creation/resume: `providerOptions.variant` is a proven
  OpenCode field, but nothing in-tree proves its
  model-specific values are the catalog `thinkingOptionId`s,
  so it stays a provider option, not the thinking selection.
  When the selected model's catalog entry declares
  `thinkingOptions`, the id must be one of them (checked at
  creation and switch dispatch); a model the catalog does not
  describe, or one declaring none, passes through to the
  driver. An explicit provider option wins over the
  selection (`providerOptions.effort` over Claude thinking,
  `providerOptions.model_reasoning_effort` over Codex
  thinking, matching the mode-preset override pattern), and
  runtime info reports the effective value actually applied.
  Custom providers inherit their base driver's answer through
  `extends`. A schedule `new-agent` target is not
  provider-checked at schedule creation, so an unsupported
  target fails each run's agent creation with the same error.
- MCP servers (`mcpServers`): each driver delivers only the fields
  its proven wire format carries, and the rest reject at agent
  creation and again at session creation/resume with a key-specific
  error (`mcpServers["<name>"].<field>`), never a silent drop.
  Claude (`--mcp-config` JSON) carries stdio/http/sse, `headers`,
  and `alwaysLoad`. Codex thread `config.mcp_servers` carries stdio
  and http `url` only: nothing in-tree proves a Codex header key, an
  `sse` transport, or `alwaysLoad`, so all three reject. ACP
  `mcpServers` carries stdio/http/sse with `headers` but has no
  `alwaysLoad` field, so `alwaysLoad: true` rejects; http/sse
  additionally require the agent's
  `agentCapabilities.mcpCapabilities.http`/`.sse` advertisement
  in `initialize` (omitted means unsupported, stdio is the
  baseline): pre-spawn, while that is unknown, agent creation
  passes them, and session creation/resume reject an
  unadvertised transport key-specific
  (`mcpServers["<name>"].type`) after `initialize` and before
  `session/new`/`session/load` — once learned, agent creation
  rejects it pre-spawn too. OpenCode
  serve, Pi, Muse, and the non-Claude one-shot fallback have no
  per-session MCP surface wired and reject any configured server
  (`supportsMcpServers: false`); the mock records the config and
  accepts. `alwaysLoad: false` and empty `headers: {}` are the
  delivered default everywhere and pass. Custom providers inherit
  their base driver's format through `extends`. A schedule
  `new-agent` target is not provider-checked at schedule creation,
  so an undeliverable target fails each run's agent creation with
  the same error. The injected core-tools server is stdio with no
  `alwaysLoad`, so injection is unaffected; the operator
  `options.supportsMcpServers: false` opt-out still governs only
  that injection, not operator-configured servers. A stored
  server on the agent record that no longer parses
  (hand-edited or legacy record) fails session
  creation/resume naming the server; it is never dropped
  silently and the agent never runs without it.
- Provider options (`supportsProviderOptions`): only Claude
  (launch argv), Codex (AppServer thread config), and OpenCode
  serve (prompt body / session title) consume the merged
  `providerOptions` record — legacy `featureValues` fold under
  it, provider defaults deep-merge below both — and each
  rejects unknown keys and ill-typed values key-specific
  (`providerOptions.<key>`; the known sets are in
  [custom-providers.md](custom-providers.md)). Every other
  driver (Pi, ACP including `opencode-acp`, mock, Muse/MSP)
  rejects any non-`null` value key-specific at agent creation
  and again at session creation/resume instead of silently
  ignoring the record; absent and empty records pass
  everywhere, and `null`-only records pass non-consuming
  drivers (and consuming drivers for their known keys):
  `null` means "unset" and clears a provider default. The one-shot CLI fallback consumes the Claude/Codex
  sets in full and OpenCode `agent`/`variant`/`title` only:
  serve-only `system`/`tools` reject there. Custom providers
  inherit their base driver's answer through `extends`. A
  schedule `new-agent` target is not provider-checked at
  schedule creation, so an unsupported target fails each run's
  agent creation with the same error.
- Modes (`modeId`): a present mode must be one the driver
  actually runs. The core checks it against the provider catalog
  at agent creation, `set_mode`, provider-switch admission and
  dispatch, and schedule admission; each driver re-checks at
  session create/resume and `set_mode` against its own spec —
  the static mode list for Claude, Codex, OpenCode, Pi (only
  `default`), the one-shot CLI fallback, Muse/MSP, and mock, and
  the advertised `configOptions` values for ACP. An
  unknown id is `invalid_request` (`unknown mode '<id>' for
  provider '<provider>' (known: ...)`), never a silent landing
  on the driver default (Claude no `--permission-mode`, Codex
  `workspace-write`, OpenCode `build`, Pi ignoring the
  selection) while runtime info stamps the requested typo; a
  legacy record carrying a bad mode fails the same way at its
  next session create/resume. A `set_mode` whose catalog fetch
  fails refuses with that fetch error instead of treating the
  failure as an empty catalog that validates nothing, and a
  session replaced (or a record switched to another provider)
  while the catalog fetch or the live apply is in flight is
  never applied to or stamped with the predecessor's selection
  — the call refuses, explicitly as a live/persisted divergence
  when the predecessor session already took the mode. Before
  the first ACP session advertises its mode select, the catalog publishes `modes: []`
  with no `defaultModeId` and `incomplete: true` — including
  with configured models — so a real advertised mode is not
  blocked pre-spawn and no synthetic `default` mode claims a
  complete catalog; the requested mode is then validated
  against the advertised values at session creation — an
  ACP agent that advertises no mode select rejects the
  mode instead of receiving it blind, and the
  `set_config_option` response must report the requested
  mode as current or the selection fails unstamped.
  Runtime and current mode report only what the agent
  advertised (absent when it advertised none), and the
  catalog `defaultModeId` is only the mode select's reported
  current value — an advertised select with no current value
  publishes no default, never its first entry. Three
  `providerOptions` override the mode preset at
  create/resume (Claude `permissionMode`, Codex
  `approval_policy`/`sandbox_mode`, OpenCode `agent`;
  [custom-providers.md](custom-providers.md)). A
  `set_mode` selection one of them would undo rejects as
  `invalid_request` naming the key
  (`providerOptions.<key>`) instead of stamping the
  requested mode and its `isUnattended`: a live session
  checks its stored merged options, and with no live
  session the core checks the merged options the next
  resume carries (provider defaults included) before
  persisting. The current mode, record config, and
  runtime stamp stay unchanged, and a refused OpenCode
  `full-access` auto-replies no pending permission. An
  option equal to the target preset passes as the same
  effective value (`permissionMode: "plan"` allows
  `plan`; `approval_policy: "never"` matches every Codex
  mode while `sandbox_mode` must match its mode;
  `agent: "build"` allows `build` and `full-access`); a
  value no preset equals (Claude `auto`/`dontAsk`, a
  granular `approval_policy`, a custom `agent`) refuses
  every mode, and `null` is unset. The one-shot CLI
  fallback applies the same rule per base. Custom
  providers inherit their base driver's mode list through
  `extends`.
- Models (`model` / `set_model`): clearing the model
  (`model: null` on the set-model RPC) returns the session
  to its catalog/agent default — the same effective model
  create/resume with no model lands on — and runtime info
  stamps that effective model while the persisted config
  stays cleared. Claude respawns with the default in argv,
  Codex/OpenCode carry it on the next `turn/start`/prompt
  body, the one-shot CLI fallback in the next turn's argv,
  and Pi/ACP apply it live through `set_model` /
  `session/set_config_option` when the default is known
  and sendable (Pi needs the `provider/model` shape; ACP
  needs the advertised model select, a declared value,
  and a response reporting it current — the same
  advertised/declared/verified rule as ACP mode and
  thinking selections, at create/resume and on the
  setters). Where no clear shape exists — Pi/ACP with an
  unknown or unsendable default, MSP with no live model
  surface — a live clear refuses explicitly and leaves
  the current model and stamp untouched; clearing when
  already on the default is a no-op. The synthetic
  `<provider>-default` (ACP) and `pi-default` catalog
  entries are clears in this sense, never sent to the
  agent. With no live session, a cleared config applies
  the default at the next create/resume. A requested model
  the driver cannot send fails at create/resume, on
  `set_model`, and at the turn instead of being omitted
  while runtime info stamps it: OpenCode resolves a bare
  id to the serve provider offering it (`/config/providers`,
  fallback `/provider`) and rejects a bare id no serve
  provider offers, a failed lookup, and malformed ids
  (empty, or a `/` with an empty side) — `provider/model`
  and resolvable bare ids pass, and a failed `set_model`
  leaves the current stamp untouched. Pi resolves a bare
  `--model` itself at launch, so create/resume accept bare
  ids; the live `set_model` RPC takes `provider` +
  `modelId` separately with no bare shape, so a live switch
  to a different bare id rejects with create/resume
  guidance (re-selecting the bare model already running,
  and clearing while already on a bare catalog default,
  are no-ops), and malformed ids reject on both paths.
- `muse` is catalog-only (`runnable: false`) until its live proof
  unblocks, so it claims no run capabilities. Custom providers
  inherit their base adapter's flags.

## The contract

`AgentClient` is the provider-level handle: `provider()`,
`capabilities()`, `create_session`, `resume_session`, `fetch_catalog`
(models and modes), `is_available`, `archive_native_session` /
`unarchive_native_session`, and `shutdown`. The two native
archive hooks are best-effort and default to a no-op (no built-in
adapter overrides them yet): `archive_agent` calls
`archive_native_session` after the record is durably archived,
and workspace restore calls `unarchive_native_session` before
unarchiving its stamped agents — in both cases only when the
record carries a persistence handle and the provider client is
still registered. A hook failure is logged, never fatal to the
archive/restore, and re-archiving (or re-restoring) retries the
hook, so an override must be idempotent; the core record stays
the authoritative archive state.

`AgentSession` is one live conversation: `run`, `steer_active_turn`,
`interrupt`, `close`, mode and model selection, pending permissions
and `respond_to_permission`, and `describe_persistence` — the handle
the core stores so the session can be resumed after the runtime is
closed or the daemon restarts. `start_turn` (background turn) has no
wired surface on any built-in driver: the trait default refuses with
`start_turn_unsupported` instead of minting a turn id for a prompt it
dropped, and turns run through `run`.

Rules that hold for every adapter:

- **Stream, don't batch.** Emit timeline events as the provider produces
  them. An adapter that buffers a whole turn makes the agent look hung.
  The core coalesces bursts in the live path through the contract-tested
  kernel coalescer (`agents-activity`, hosted by
  `agents-core::stream_coalescer`): the first chunk after an idle window
  flushes on the leading edge, the rest of a burst collapses into one
  trailing flush per window, and non-timeline or turn-terminal events
  flush buffered chunks first so order is preserved.
- **Queues are bounded.** Transport incoming channels await space
  instead of accumulating while idle, so a flooding child
  backpressures into its stdout pipe and the next turn drains the
  backlog; control-plane requests made while idle drain queued
  incoming first so their response is not stranded behind a flood,
  and turn acceptance is awaited concurrently with incoming
  processing (never by discarding it: deltas, approvals and
  completion may precede the acceptance response). Request
  deadlines remove their pending waiter, so timeouts against a
  wedged child do not leak.
  Turn events go through the bounded `AgentEventSink`: past its
  capacity/queued-byte budget the core aborts the turn with a
  budget error and closes the session rather than buffering a
  turn in daemon memory. Pending permissions are capped per
  session; excess requests are auto-denied where the protocol
  has a deny answer.
- **Interrupt means stop.** `interrupt` cancels the provider-side
  request, not just local waiting. A provider that keeps running after
  the core reports the turn stopped will corrupt the next turn.
  `close` also sets the turn's cancelled flag, and a close that lands
  while a respawn/ensure is still spawning wins over that successor:
  the successor is group-killed before publish (or before the prompt /
  `turn/start` is sent), never published into a closed session.
  Aborting a spawn-readiness future (`initialize`, `get_state`,
  serve health) likewise group-kills the child and its grandchildren;
  leader-only `kill_on_drop` is not a teardown path.
- **Capabilities are honest.** Declare only what the adapter implements
  (steering, permissions, resume, modes). The core gates features on
  capability flags; a flag that overclaims produces broken UI in
  consumers, not a graceful fallback. A mode change must reach the
  provider by a proven wire shape, never a local-only string: OpenCode
  reads the mode per prompt and per permission ask (`full-access`
  auto-replies each ask `once`, never `always`, so switching back to
  `build` surfaces again; a failed auto-reply surfaces instead of
  dropping), Codex respawns its AppServer child and `thread/resume`s
  the same thread with the new `approvalPolicy`/`sandbox` preset
  before the next turn (no `turn/start` sandbox shape is documented,
  so none is invented), and Pi accepts only its `default` mode.
- **Permission responses are honest.** A driver validates
  the full response against its own wire shape before
  consuming the pending request: ACP refuses an unknown or
  opposite-kind `selectedActionId` (never a silent fallback
  or a selection winning over `behavior`) and a deny
  `message` (no outcome shape carries one); Codex and
  OpenCode refuse `selectedActionId`, Codex refuses a deny
  `message` on current `item/*/requestApproval` decisions
  (bare `accept`/`decline`, no message field — legacy
  approvals deliver it as `denied.rejection`), and OpenCode
  delivers it as the serve reply's reject-feedback
  `message`. A refusal leaves the request pending and
  answerable, and the core publishes no `PermissionResolved`
  for it.
- **Steer only into a live turn.** `steer_active_turn` with no turn
  running returns `Ok(false)` without sending anything on the wire
  (OpenCode `prompt_async`, Pi `steer`, mock alike); the caller queues
  the message instead of it running unseen or leaking into the next
  turn. Likewise a native fork is refused mid-turn, and a fork that
  applied but could not restore the parent session (Pi clone
  switch-back failure/cancellation) errors and marks the session dead
  for eviction/resume rather than continuing on the fork.
- **Terminal reasons are outcomes, not decoration.** ACP
  `stopReason: refusal|max_tokens|max_turn_requests` fails the turn
  (`TurnFailed`), only `end_turn` completes and `cancelled` cancels;
  a missing, non-string, or unknown `stopReason` also fails, naming
  the value. Codex `turn/completed` maps `turn.status` the same way:
  only `completed` succeeds, `interrupted` cancels, and `failed` /
  unknown / missing fails naming the value. A Pi `message_end`
  `length` stop fails and an `aborted` stop cancels when we asked
  for the abort, otherwise fails. A Pi `message_end` error is
  cleared by a later successful assistant `message_end` or
  successful auto-retry in the same turn, so a recovered turn does
  not settle failed on the stale error.
- **Process-death errors carry stderr.** A provider child that dies
  at startup or mid-turn (Codex/ACP/MSP/Pi transports, OpenCode
  serve, Claude) appends its bounded, redacted stderr tail to the
  process-ended/startup error; that tail is often the only place
  the auth/CLI cause exists. An OpenCode no-progress abort whose
  upstream detail is a bare `<none>` additionally names any env
  var the serve child is known to be missing (`{env:NAME}`
  template or empty known API-key entry, name only) as the likely
  `Unauthorized` cause.
- **Resume is provider-owned.** The core stores the persistence handle
  and hands it back; restoring the conversation is the adapter's job.
  Only a typed stale handle (`AgentsError::StaleSessionHandle`: the
  session/thread is definitively gone, the handle is empty or for
  another provider, or the provider cannot load it — e.g. an ACP
  agent without `agentCapabilities.loadSession`) falls back to a
  fresh session, and that fallback is logged. Auth, config, and
  transport resume failures propagate: starting fresh would mask
  them and silently drop the conversation.
- **One turn slot, claimed first.** `run` claims the session's turn
  slot (receiver take or an atomic claim) before resetting any
  shared per-turn state (`cancelled`, active ids, part tracking),
  so a concurrent `run` errors without disturbing the turn in
  flight. `is_turn_active` reports that slot, and
  `can_stop_runtime` is false while it is held (pending
  permissions/wakeups may also veto).
- **Client and session capabilities come from one constructor.**
  The two must not drift; where a flag is learned at spawn (ACP
  `loadSession`/fork/`mcpCapabilities.http`, and dynamic modes
  from the session's mode select), the session advertises the
  learned value and the client caches it for `provider.list`.
- **Errors name the provider.** A spawn failure, a missing binary, and
  an auth failure are different errors with different fixes. Keep them
  distinct all the way to the caller.
- **No UI metadata.** Icons, colors, and display grouping belong to UI
  consumers. The catalog carries ids, labels, models, and modes only.

## Adding a provider

1. Prefer an existing transport. An ACP-speaking agent needs only a spec
   entry in `acp.rs` (`builtin_acp_specs`); a CLI with a streamable
   output format may fit `cli.rs`. Write a new module only when the
   protocol is genuinely new.
2. Implement `AgentClient` and `AgentSession` for the adapter. Reuse
   `jsonrpc.rs` for stdio JSON-RPC and `process.rs` for spawning and
   binary resolution instead of hand-rolling either.
3. Register the adapter in `registry.rs`. A new driver lands in
   `builtin_registry()` once it is proven against the real CLI
   (see Testing); the standing exception is a spec-only ACP entry
   in `builtin_acp_specs()`, which registers unproven (Cursor,
   Kimi, Kiro, Trae, Copilot, Antigravity today) and must be
   called out as unproven above until dogfooded.
4. Add the provider to the supported-agents list wherever the repo
   enumerates it, and document any user-facing configuration in
   [custom-providers.md](custom-providers.md).

Plugin-contributed providers are part of the plugin contract in
[plugins.md](plugins.md): a plugin declares providers at
initialize and serves settled status/catalog objects over the
daemon RPCs, and a contributed provider session can be run
through the operator surface (`plugin.provider.session.run`
RPC / `agents plugin provider session-run`). Contributed
providers are not in the built-in registry or agent lifecycle,
so a provider that must run agents as a first-class profile
today still lands as an adapter in this crate.

## Testing

```bash
cargo test -p agents-providers
./target/debug/agents provider ls
./target/debug/agents run --provider <id> "Say hello"
./target/debug/agents run --provider <id> --model <model> --mode <mode> "Say hello"
```

Unit tests cover parsing and protocol mapping against fixtures. They do
not prove the adapter works against the real provider: before a provider
joins `builtin_registry`, run it end to end against the installed,
authenticated CLI — create, prompt, steer, interrupt, resume after
close — and record that evidence in the pull request (see
[qa.md](qa.md)). Never add auth checks to tests; providers handle their
own auth.

## Gotchas

- Provider CLIs change their output formats between versions. Parse
  defensively: unknown fields and unknown event kinds are ignored, never
  fatal, or every provider upgrade breaks running agents.
- A provider process that outlives its session holds the workspace and
  the provider account. `close` and `shutdown` must reap children, on
  error paths too.
- Model and mode ids are provider-owned strings. Do not normalize,
  prefix, or invent them in the core; pass through what the catalog
  reported.
