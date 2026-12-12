# PORTING.md — TypeScript → Rust

> **Historical module map.** This file records how the TS tree mapped
> to Rust during the port. Current status, test counts, and remaining
> work live in `PORTING_STATUS.md`; where the two disagree, that file
> wins.

Fresh snapshot repository (2026-12-12), continuing from the legacy repository's `main` at `4b7f6f172`. Historical PR/issue numbers below refer to the deleted legacy repository unless explicitly marked current. Goal: a headless Rust core that orchestrates
coding agents, with no UI. Source of truth for behaviour: `docs/`
(architecture, data model, agent lifecycle, permissions) and
`MIGRATION_POLICY.md` (binding contract).

## Status (historical, 2026-12-11 phase 2; see PORTING_STATUS.md)

This branch is now **full Rust**: the legacy TypeScript tree (`packages/`,
`plugins/`, `scripts/`, root `package.json`, TS configs) was deleted, the
UI packages were already deleted in phase 1, and 418 verified-unused
files/folders were cleaned (see `CLEANUP.md`). What remains is the Rust
workspace (all crates under root `crates/`, including the kernels), `docs/`, and repo scaffolding — 367 tracked
files after consolidation (was 3,409; 393 tracked files and 36 crates
at the last refresh). `cargo test --workspace` then: **545 passed, 0 failed**
(includes the kernel contract tests, which link on Linux since the napi
gate below).

## Layout decision

- The Rust workspace lives at the repo root: `Cargo.toml` + every crate
  under `crates/` — the `agents-*` product crates (`agents-core`,
  `agents-providers`, `agents-cli`, `agents-store`, `agents-daemon`,
  `agents-mcp`, `agents-plugins`, `agents-host-link`), 27
  `agents-kernel-*` domain crates split from the kernel, and
  `paseo-core-protocol` (now only re-exports + contract tests)
  (per `MIGRATION_POLICY.md`: "Rust code lives in a
  `crates/` directory at the repo root — a Cargo workspace with one
  crate per ported module/domain"). There is no separate `rust/`
  folder or duplicate workspace; the kernel crates were moved here by
  pure path migration (issue #10), crate names unchanged.
- `agents-store` adapts the kernel SQLite backends in
  `crates/paseo-core-protocol` instead of re-implementing them.
- The TypeScript packages are gone. The TS implementation
  remains only in git history (last pre-deletion commit
  `7fae83ff1`); there is no TS runtime left to fall back to.
- The UI packages were deleted (issue #2): `packages/app`,
  `packages/desktop`, `packages/website`,
  `packages/expo-two-way-audio`, `packages/react-native-enriched-markdown`,
  `fastlane/`, `assets/store-screenshots/` (phase 1, 5,247 files), plus
  the plugin UI examples and UI-only docs (phase 2, see `CLEANUP.md`).

## What was ported (Rust)

### `crates/agents-core` — orchestration library

| Rust module | TS source | Status |
| ----------- | --------- | ------ |
| `error.rs` | typed errors (`packages/server/AGENTS.md` fail-explicitly rule) | ported |
| `config.rs` | `PaseoCoreConfig` (`packages/core/src/index.ts`), `config.json` (`docs/data-model.md` §2) | ported |
| `ids.rs` | `prj_`/`wks_` ids, `projectDirNameFromCwd` (`agent-storage.ts`) | ported |
| `agent.rs` | agent record (`docs/data-model.md` §1), `AgentStatus`, `AgentFeature`, `PersistenceHandle` (mode privilege is `agents-kernel-agent`) | ported |
| `provider.rs` | `AgentClient` / `AgentSession` / `AgentStreamEvent` (`agent-sdk-types.ts`) | ported |
| `session.rs` | lifecycle state machine (`docs/agent-lifecycle.md`), run-generation anti-stale-settle token, idle-collection policy | ported |
| `registry.rs` | `agent-storage.ts` — JSON records, atomic write (`daemon-files/src/atomic-file.ts`), tolerant load | ported |
| `events.rs` | `AgentManager.subscribe` → `AgentManagerEvent` (deleted boundary doc; see `docs/architecture.md`) | ported |
| `tasks.rs` | message queue (task graph is `agents-kernel-tasks`) (`agent-messages/`, queue/steer/interrupt, hold-on-stop, max 100) | ported |
| `timeline.rs` | timeline projection + assistant/tool-call merge (`timeline-projection.ts`), fetch paging (stream coalescer is `agents-kernel-activity`) | ported |
| `workspace.rs` | project/workspace registries (`docs/data-model.md` §4–5), git remote parse, branch slug | ported |
| `tools.rs` | tool catalog + policy (`tools/paseo-tools.ts`, `paseo-tool-policy.ts`; daemon permissions are `agents-kernel-host`) | ported |
| `schedule.rs` | schedules (`server/schedule/`, `docs/data-model.md` §3), cron parse/validate/next-run, `everyMs` → cron | ported |
| `orchestrator.rs` | `PaseoCore` facade (`packages/core/src/index.ts`) + `AgentManager` semantics: create/run/stop/resume/archive/detach/delete, queue dispatch, finish-notify parent, restart-recovery repair, rewind (timeline retire) | ported |
| `store.rs` | SQLite opening + JSONL migration wiring (see `agents-store`) + the orchestrator's SQLite write path (issue #7) | ported (phase 2; write path swapped in issue #7) |
| `skills.rs` + `skills_controller.rs` | skill selection, managed-files manifest, sync engine, operations, single-writer controller + filesystem transaction (`server/orchestration-skills/`) | ported (issue #5) |
| `plugins.rs` | plugin manifest validation + legacy boundary types (`server/plugins/`) | ported; runtime is `crates/agents-plugins` (issue #2, decision B) |
| `forge.rs` | forge registry, forge-id parsing, host normalization (`services/`) | ported; GitHub/GitLab/Gitea clients, writes, checkout, facts, and GitHub polling landed after this map was written |

### `crates/agents-providers` — provider adapters

| Rust module | TS source | Status |
| ----------- | --------- | ------ |
| `mock.rs` | `providers/mock-load-test-agent.ts` | ported (scripted replies, interrupt, steer, permissions) |
| `cli.rs` | `providers/` (claude, codex, opencode, pi, copilot, antigravity, muse) | ported at launch-config level; one-shot run for claude (`--print`), codex (`exec`), opencode (`run`) |
| `claude.rs` | Claude `--print --output-format stream-json --verbose [--resume <id>]` | ported (phase 2): stream-json parser, line mapper, session capture → `--resume` |
| `codex.rs` | Codex AppServer (`codex app-server`) | ported (phase 2, core lifecycle): initialize / thread/start / turn/start/steer/interrupt / thread/resume. Not in `builtin_registry` yet — one-shot `codex exec` stays default until proven against the real CLI. Issue #12: handshake (initialize/initialized/thread/start) verified against codex-cli 0.164.0-alpha.9 on the VM, but that CLI is not logged in, so no turn/steer/interrupt/resume proof yet; client fixed to real turn shapes (nested turn id/status, failed turn errors, resume without orphan thread) |
| `opencode.rs` | `opencode serve` REST + SSE | ported (phase 2, core lifecycle): hand-rolled localhost HTTP + SSE client. Not in `builtin_registry` yet — needs a server-management story first |
| `pi.rs` | Pi JSONL RPC (`pi --mode rpc`) | ported (phase 2, core lifecycle): prompt/steer/abort/get_state. Resume plumbing ported (`--session <handle>` + `get_state` liveness); new-session handle capture unproven, so persistence capability stays honestly false pending authenticated proof |
| `msp.rs` | Muse Session Protocol (`muse serve`) | ported (phase 2, core lifecycle): fingerprint handshake, UUIDv7 commandIds, overload retry, view backfill. Live view-item streaming envelope needs verification against a live `muse serve` |
| `acp.rs` | `providers/generic-acp-agent.ts`, `acp-agent.ts` | ported: stdio JSON-RPC, initialize/session/new/session/prompt, session/update mapping, permission requests. Copilot (`copilot --acp`) and Antigravity (`agy acp`) registered as ACP specs |
| `jsonrpc.rs` | shared NDJSON-RPC transport (extracted from `acp.rs`) | ported (phase 2) |
| `process.rs` | `packages/process`, `provider-launch-config.ts` | ported: binary resolution, env, one-shot spawn |

### `crates/agents-cli` — thin headless CLI

| Command | TS equivalent (`packages/cli`) | Status |
| ------- | ------------------------------ | ------ |
| `run` (+ `--detach`, `--agent-id`, `--provider`, `--model`, `--mode`) | `paseo run` | ported (foreground streaming; detached worker via pid file) |
| `create`, `ls`, `logs`, `inspect`, `wait` | `paseo agent …` | ported |
| `stop`, `archive`, `delete` | `paseo agent stop/archive/delete` | ported (stop signals detached worker; in-process interrupt otherwise) |
| `provider ls`, `status` | `paseo provider ls`, `paseo daemon status` | ported |
| `workspace ls/create`, `schedule ls` | `paseo workspace …`, `paseo schedule …` | ported (partial: schedule create/pause/resume via core API, not CLI yet) |
| `daemon start` | `paseo daemon start` | ported (phase 2): spawns the sibling `agents-daemon` binary |

### `crates/agents-store` — SQLite timeline + queue (phase 2)

A thin adapter over the already-ported, contract-tested kernel backends
in `crates/paseo-core-protocol` (`timeline_backend.rs`,
`queue_store.rs`). It does **not** re-implement them: the kernel owns the
SQL, the row shapes and the fold/migration semantics.

| Item | Location |
| ---- | -------- |
| `SqliteStore` — one `paseo.db`, both modules' migrations | `crates/agents-store/src/store.rs` |
| `TimelineStore` trait (append/head/read/fetch/retire/delete/last-message/children) | `crates/agents-store/src/timeline.rs` |
| `MessageQueueStore` trait (enqueue/list/dispatch/promote/withdraw/hold/clear) | `crates/agents-store/src/queue.rs` |
| JSONL → SQLite migration (sequence preserved) | `crates/agents-store/src/migrate.rs` |
| Documented schema SQL + live-schema drift test | `crates/agents-store/src/schema.rs` |
| `StoreError` | `crates/agents-store/src/error.rs` |

Schema (`$PASEO_HOME/paseo.db`, WAL): timeline v2 (`timeline_scopes`,
`timeline_rows`, `timeline_text`, `timeline_source_ranges`,
`timeline_retirements`, `timeline_retired_keys`, 9 indexes), queue v1
(`agent_message_queue_recipients`, `agent_message_queue_items`, max 100
per recipient). Byte-compatible with the TS daemon's `paseo.db`.

Wiring: `crates/agents-core/src/store.rs` (feature `sqlite`, default
on) — `AgentsCore::start` opens `paseo.db` (non-fatal if it fails); a
new home gets the database created at startup; a home with JSONL
timelines gets them imported once. JSONL migration rules: original
`seq` preserved, `next_seq` = max+1, later line with same `seq` wins,
migration replaces the scope, malformed lines rejected with line
numbers.

### `crates/agents-daemon` — WebSocket daemon (phase 2)

| Rust module | TS source | Status |
| ----------- | --------- | ------ |
| `protocol.rs` | `packages/protocol/src/messages.ts` (`hello`, `server_info`), `docs/rpc-namespacing.md` | ported |
| `rpc.rs` | `server/session.ts` (RPC dispatch) | ported |
| `server.rs` | `server/websocket-server.ts` (accept loop, fan-out, shutdown) | ported |
| `main.rs` (`agents-daemon` binary) | `packages/cli` `paseo daemon start` | ported |

Transport: `tokio-tungstenite` 0.26 (RFC 6455, maintained) — chosen over
hand-rolled because it downloads and builds cleanly here; masking,
fragmentation, and control frames are exactly what a maintained
implementation gets right.

Protocol: client sends top-level `hello`; daemon replies with the exact
TS envelope `{type:"session", message:{type:"status",
payload:{status:"server_info", …}}}`. RPCs use dotted namespaces with
`.request` / `.response` (`docs/rpc-namespacing.md`): `agent.list`,
`agent.create` (optional `prompt` → background turn), `agent.run`
(`.response` when the turn settles; stream events flow meanwhile),
`agent.logs` (`afterSeq`/`limit`, max 1000), `agent.stop`,
`agent.archive`, `agent.delete`, `agent.subscribe` /
`agent.unsubscribe` (per-agent, or all when `agentId` is omitted),
`server.info`. RPCs are accepted top-level and wrapped in the TS
`{type:"session", message:{…}}` envelope. Stream fan-out sends
`agent.stream.update`, `agent.update`, `agent.removed`,
`agent.timeline.retired`, `agent.attention`,
`agent.provider_subagent`, `agent.background_work` only to subscribed
connections. Compatibility (`docs/protocol-compatibility.md`): unknown
keys ignored, new fields optional, nothing narrowed/removed/required,
unknown types get `rpc_error` instead of a close. Shutdown on SIGTERM /
SIGINT stops accepting, closes sockets, stops the core.

### `crates/agents-mcp` — MCP server (phase 2)

| Rust module | TS source | Status |
| ----------- | --------- | ------ |
| `lib.rs` (`McpServer`, `ToolExecutor`, `CoreToolExecutor`) | `server/agent/mcp-server.ts` + `tools/paseo-tools.ts` | ported |
| `main.rs` (`agents-mcp` binary, stdio) | MCP SDK stdio transport | ported |

Stdio newline-delimited JSON-RPC 2.0: `initialize` (negotiates
`2025-03-26` / `2025-06-18` / `2024-11-05`), `tools/list`,
`tools/call`, `ping`, `notifications/initialized` (no reply).
`tools/list` exposes the same 13 tools as the TS catalog via
`agents_core::tools::builtin_tool_catalog`. Implemented against the
core: `list_agents`, `create_agent` (+ optional background `prompt`),
`send_agent_message`, `cancel_agent`, `archive_agent`,
`create_workspace`, `list_workspaces`, `schedule_create` (cron),
`schedule_list`, `workspace_status`, `run_script`, `list_hosts`.
Listed but explicitly unimplemented (tool error, not a silent no-op,
UI-consumer concern): `browser_new_tab`, `browser_list_tabs`.

### Kernel convergence (phase 2)

The kernel crate `crates/paseo-core-protocol` unconditionally
compiled its Node-API bindings, whose `napi_*` symbols only exist
inside Node — any Rust test binary linking its rlib failed to link on
Linux (including the kernel's own contract tests). Fixed properly
instead of working around it: `napi` / `napi-derive` are now optional
behind a `napi` cargo feature (default off) in the kernel crate; the
Node addon is built with `cargo build --features napi` (or
`napi build --features napi`). `agents-store/src/napi_stubs.rs` from
the first draft was deleted — no stubs remain. Consequence:
`cargo test --workspace` now runs the kernel contract tests too
(545 tests total then, 0 failed).

### CI (phase 2)

`.github/workflows/rust.yml` (push to `main`, PRs into `main`,
path-filtered to `crates/**`, `Cargo.toml`, `Cargo.lock`): `fmt`
(now gating 35 of 36 crates; only `paseo-core-protocol` is excluded
by policy to keep the contract layout stable), `clippy` (`continue-on-error`, advisory while the
port is young), `test` (`cargo test --workspace --locked`, which
includes the kernel contract tests).
No TypeScript job of any kind. The old `ci.yml` (TS) was deleted with
the TS tree; its `rust-tests` job is superseded because the root
workspace test run now includes the kernel contract tests.

### What was intentionally dropped

Deleted on this branch — 5,247 UI files (phase 1) + 418 verified-unused
files + 2,651 legacy-TS-tree files (phase 2); full inventory in
`CLEANUP.md`:

- UI: `packages/app`, `packages/desktop`, `packages/website`,
  `packages/expo-two-way-audio`,
  `packages/react-native-enriched-markdown`, `fastlane/`,
  `assets/store-screenshots/`, plugin UI examples, UI-only docs.
- Legacy TypeScript runtime: `packages/`, `plugins/`, `scripts/`, root `package.json` /
  `package-lock.json`, `tsconfig*`, `vitest.config.ts`, `knip.json`,
  oxlint/oxfmt configs, `paseo.json`, `flake.nix`/`flake.lock`, Nix
  packaging, `docker/`, `examples/`, `skills/`, remaining patches,
  TS-only docs (`coding-standards`, `release`, `docker`,
  `session-decomposition-plan`), release skills, TS CI workflows.
- Also already excised upstream:
  voice/speech runtime, browser tools, push notifications, bundled web
  UI serving, file-download HTTP route. Wire schemas stay parseable.

Kept as reference (see `CLEANUP.md` "kept, uncertain" resolutions):
`skills/` content is
preserved in git history at `7fae83ff1` as seed data for the skill-sync
port, `CHANGELOG.zh-CN.md` as history.

## What remains as follow-up

| Area | Why not in this PR |
| ---- | ------------------ |
| Relay / hub hosting | Connected hosts landed (registry, link, SSH, multiplexing, finish notifications); relay/hub hosting and origin defaults remain unsettled design decisions. The Rust Docker image landed (Dockerfile + CI build, auth fail-closed) |
| Forge depth | GitHub/GitLab/Gitea clients, writes, checkout, facts, and GitHub batched polling landed. GitLab/Gitea polling batch shape/budget is unsettled in `docs/forge-providers.md`; facts RPCs are the read path |
| Plugin registry install | Runtime landed (decision B: any-language stdio JSON-RPC) with provider/tunnel/worktree/usage contributions, Git install, settings, and notifications. Registry protocol/hosting/trust is unsettled; registry sources stay explicitly unsupported |
| Bundled skills content | Controller/transaction + daemon wiring landed (issue #5). Bundled skill content is operator-supplied via `AGENTS_SKILLS_SOURCE` or `<core-home>/skills-source`; the old Paseo skill texts were not re-shipped (stale product/plugin API references) |
| Interactive provider gaps | Codex background terminals / subagent tracking / history import / rewind; OpenCode permission replies / `session/compact` / server sharing; Pi handle capture/rewind proof; Muse approvals / usage / subagents; Antigravity quirk (agy 1.5.13–1.5.19 frames executor failure as assistant text) is documented, not normalized. New interactive clients are deliberately NOT in `builtin_registry` until proven against the real CLIs |
| Terminal engine / PTY worker | NOT ported, by verdict: it exists to give the UI interactive shells; agents run over pipes, never a PTY; optional even in the TS daemon |

## Behaviour deltas vs the TS daemon (known, intentional)

- **Plugin API break (issue #2, decision B):** plugins are any-language
  processes speaking newline-delimited JSON-RPC 2.0 over stdio
  (`docs/plugins.md`). The TypeScript plugin SDK, esbuild bundling, and
  `index.server.ts` entry points are not supported; TS plugins must be
  rewritten as standalone processes. Manifest id and directory-source
  config carry over.

- Timeline storage is SQLite (`paseo.db`) for new homes, JSONL-imported
  for existing homes; row shape and sequence semantics are identical to
  the TS schema (timeline v2, queues v1). The orchestrator writes raw
  stream entries through the kernel fold and reads through SQLite
  (issue #7); JSONL is only the fallback while `paseo.db` cannot be
  opened, and the migration source.
- `agents run` drives the core in-process; the daemon (`agents-daemon`,
  `agents daemon start`) is a separate process over WebSocket. `stop`
  across processes only works for `--detach` workers (pid file) and
  through the daemon's `agent.stop` RPC.
- Provider `run` for CLI providers is one-shot (a fresh process per
  turn); interactive clients (Codex AppServer, OpenCode server, Pi RPC,
  MSP) exist but are not yet the registry defaults.
- ACP resume sends `session/load` with the persisted session id; on
  error the orchestrator falls back to a fresh session.
- Restart recovery resends the resume prompt to agents left `running`
  by a crash (`agents.resumeOnStartup` default true,
  `agents.resumePrompt` overrides the text).
- `rewind` retires owned timeline rows; the provider-side conversation
  rewind (`revertConversation`) is not yet wired.
- Config keys `features.dictation` / `features.voiceMode` are parsed and
  ignored (voice runtime already excised upstream).
- MCP `browser_*` tools are listed but fail explicitly as a UI-consumer
  concern; `workspace_status` and `run_script` are implemented.
- Daemon auth is required by default (issue #8), a deliberate break
  from the TS daemon's unprotected loopback admission: same-user
  clients use the per-run `local-credential` file (0600), remote
  clients use a paired credential (`daemon.auth.pairing.*`, principal +
  permissions per `docs/permissions.md`) or the daemon password
  (`PASEO_PASSWORD` env, bcrypt cost 12 at rest in `daemon-auth.json`
  0600). Non-loopback binds fail closed without a password or a live
  paired credential; direct WebSocket is plaintext. MCP over stdio
  stays local-process trust and has no network auth.

## How to verify

```bash
cargo build --workspace
cargo test --workspace
./target/debug/agents run "Say hello" --provider mock
./target/debug/agents ls && ./target/debug/agents status
./target/debug/agents daemon start   # WS on 127.0.0.1:6767; hello with the local-credential token
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"x","version":"0"}}}' \
  | ./target/debug/agents-mcp
```

## Issues

- Clean source (UI removal) — legacy repository (deleted; historical number)
- Rust port architecture — legacy repository (deleted; historical number)
- Core orchestration API — legacy repository (deleted; historical number)
- Migration / compatibility — legacy repository (deleted; historical number)
