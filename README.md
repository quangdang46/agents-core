# agents-core

A headless, embeddable agent orchestration core for running and coordinating
coding agents — in Rust. Embed it in-process through `agents-core`, or drive
it with the thin `agents` CLI. Any UI is a consumer of this core, never part
of it, so other people can build any UI or product on top of the core instead
of being limited to one UI.

This is a fresh snapshot repository continuing in its own direction as
a full Rust headless core: the TypeScript implementation and all UI
were removed during the port. See [PORTING.md](PORTING.md) for the
module map, [NOTICE](NOTICE) for Paseo attribution and major changes,
and [LICENSE](LICENSE) for the Apache License 2.0 terms.

## What you get

- **Multi-provider agents** — Claude Code, Codex, GitHub Copilot, OpenCode,
  Pi, Antigravity, and Muse Code behind one agent lifecycle, plus generic
  ACP agents (Cursor, Kimi, Kiro, Trae) and custom providers. Create, run,
  inspect, interrupt, archive agents through a single interface.
- **One lifecycle** — `initializing → idle ⇄ running → error → closed`,
  with archive (soft delete, cascades to managed children), close/resume
  (same agent id, provider session resumed), and idle-runtime collection.
- **Events, not polling** — a broadcast event bus (`agent_state`,
  `agent_stream`, `timeline_retirement`, `provider_subagent`,
  `background_work`, attention) with per-agent subscriptions.
- **Ordered message queues** — one queue per recipient with `queue` /
  `steer` / `interrupt` delivery, Stop holds (never drops) messages,
  max 100 messages, `messageId` dedupe.
- **Workspaces and git worktrees** — projects and workspaces with opaque
  ids, git remote parsing, branch slugs, archive/restore.
- **Schedules** — cron agents (`0 9 * * 1-5`) and legacy rolling intervals.
- **Tools** — a transport-neutral tool catalog (MCP is one adapter) with a
  per-provider tool policy and permission requests/responses.
- **Durable state, same shape as the TS daemon** — agent records are the
  same JSON files (`$HOME/agents/{cwd}/{id}.json`), timelines live in
  SQLite (`paseo.db`, same schema the TS daemon wrote) with existing
  JSONL timelines imported once on first start, so the Rust core reads
  state the TS daemon wrote (and vice versa for records).

## Quick start

```bash
cargo build --workspace
cargo test --workspace

# Run an agent with the mock provider (no CLI needed)
cargo run -p agents-cli -- run "Say hello" --provider mock

# With a real provider CLI installed (e.g. codex, claude)
cargo run -p agents-cli -- run "Fix the failing test" --provider codex
```

Or use the built binary:

```bash
./target/debug/agents run "Fix the failing test" --provider codex
./target/debug/agents ls
./target/debug/agents logs <agent-id>
./target/debug/agents provider ls
./target/debug/agents status
```

State lives in `~/.agents-core` by default (`--home` / `$AGENTS_CORE_HOME`
to override).

### Embedded (in-process)

```rust
use agents_core::{AgentsCore, CoreConfig, AgentSessionConfig};

let core = AgentsCore::new(CoreConfig::new(".agents-core-home"));
core.start().await?;
let agent = core.agents().create(AgentSessionConfig {
    provider: "codex".into(),
    cwd: ".".into(),
    ..Default::default()
}).await?;
let result = core.run_agent(&agent.id, "Say hello").await?;
println!("{}", result.final_text);
core.stop().await?;
```

`CoreConfig` fields: `home` (required), `listen` (kept for compatibility;
embedded mode binds no public listener), `providers`, and the feature gates
`connected_hosts_enabled`, `hub_enabled`, `tunnels_enabled`,
`github_enabled`, `terminals_enabled`.

## Layout

| Path | Role |
| ---- | ---- |
| `crates/agents-core` | Orchestration library: lifecycle, registry, events, tasks, timeline, workspaces, tools, schedules, forge registry, plugin boundary types, skill selection |
| `crates/agents-providers` | Provider adapters: mock, CLI providers, generic ACP, Codex AppServer, OpenCode server, Pi RPC, Muse MSP |
| `crates/agents-cli` | Thin headless CLI (`agents` binary, incl. `agents daemon start`) |
| `crates/agents-store` | SQLite timeline + message-queue store (`paseo.db`, byte-compatible with the old TS daemon) |
| `crates/agents-daemon` | WebSocket daemon: session layer, dotted-namespace RPCs over the core |
| `crates/agents-mcp` | MCP server over the tool catalog (stdio JSON-RPC) |
| `crates/agents-plugins` | Any-language process plugin runtime (stdio JSON-RPC) |
| `crates/agents-host-link` | Connected-host physical link manager below the daemon |
| `crates/agents-kernel-*` | Contract-tested pure kernel domains, one crate per domain |
| `crates/paseo-core-protocol` | Re-export shim over the kernel crates; hosts the kernel contract tests |
| `docs/` | System docs (architecture, data model, lifecycle, boundary) — still the source of truth for behaviour |
| `MIGRATION_POLICY.md` | Binding migration contract (test preservation, Rust port rules) |

The UI packages (`packages/app`, `packages/desktop`, `packages/website`,
`packages/expo-two-way-audio`, `packages/react-native-enriched-markdown`,
`fastlane/`, `assets/store-screenshots/`) were deleted during the port —
5,247 files. UIs live in their own consumer repos now.

## Development

```bash
cargo build --workspace
cargo test --workspace
cargo fmt -p agents-core -p agents-providers -p agents-cli -p agents-store -p agents-daemon -p agents-mcp -p agents-plugins -p agents-host-link -p agents-kernel-activity -p agents-kernel-agent -p agents-kernel-checkout -p agents-kernel-cli -p agents-kernel-collection -p agents-kernel-compat -p agents-kernel-config -p agents-kernel-forge -p agents-kernel-frame -p agents-kernel-fs -p agents-kernel-highlight -p agents-kernel-host -p agents-kernel-hub -p agents-kernel-identity -p agents-kernel-js -p agents-kernel-media -p agents-kernel-provider -p agents-kernel-schedule -p agents-kernel-session -p agents-kernel-tasks -p agents-kernel-terminal -p agents-kernel-text -p agents-kernel-tools -p agents-kernel-workspace -p agents-kernel-git -p agents-kernel-plugin -p agents-kernel-store -- --check  # 35/36 crates; paseo-core-protocol excluded by policy
```

## Status and limits

- The Rust core ports the **core orchestration surface** (lifecycle,
  registry, events, queue, timeline projection, workspaces,
  tools, schedules, provider contract, CLI), plus the WebSocket daemon,
  the MCP server, SQLite timeline/queue storage, and interactive
  provider sessions (Claude resume, Codex AppServer, OpenCode server,
  Pi RPC, Muse MSP). See [PORTING.md](PORTING.md) for the per-module
  status — a full 1:1 port of every TS file is not claimed.
- Timeline storage is SQLite (`paseo.db`) for new and existing homes:
  JSONL timelines are imported once, and the orchestrator writes
  straight to SQLite; JSONL is only a fallback while the
  database cannot be opened.
- The daemon requires auth by default (per-run local credential for same-user clients, paired credentials or a bcrypt password for remote clients; `agents daemon pair|principals|revoke`). It binds loopback by default; non-loopback fails closed without a password or live paired credential, and direct WebSocket is plaintext —
  do not expose it beyond `127.0.0.1`.
- Connected hosts (direct WebSocket and SSH, multiplexed virtual
  sessions), forge clients (GitHub/GitLab/Gitea), and the any-language
  plugin runtime are ported. Relay/hub hosting and plugin registry
  install wait on protocol/hosting decisions the docs do not settle;
  see PORTING_STATUS.md for the exact remaining gaps.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE) for attribution.
