# agents-core

A headless, embeddable agent orchestration core for running and coordinating
coding agents — in Rust. Embed it in-process through `agents-core`, or drive
it with the thin `agents` CLI. Any UI is a consumer of this core, never part
of it, so other people can build any UI or product on top of the core instead
of being limited to one UI.

Maintainer: **quangdang46**. Origin source: **Paseo** — agents-core
is a derivative work that ported Paseo's headless
agent-orchestration core from TypeScript to Rust and split the
original 183-module kernel into 27 domain leaf crates. This is a
fresh snapshot repository continuing in its own direction as a full
Rust headless core: the TypeScript implementation and all UI were
removed during the port. Licensed under Apache License 2.0; see
[PORTING.md](PORTING.md) for the port layout, [NOTICE](NOTICE) for
Paseo attribution and major changes, and [LICENSE](LICENSE) for the
license terms.

## What you get

- **Multi-provider agents** — one agent lifecycle over the providers that
  are wired today (see the provider status table below): mock, Claude Code
  interactive, Codex AppServer, OpenCode serve, Pi RPC, and generic ACP
  agents (GitHub Copilot, Antigravity, Cursor, Kimi, Kiro, Trae). Create, run, inspect,
  interrupt, archive agents through a single interface.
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
  same JSON files (`<core-home>/agents/{sanitized-cwd}/{id}.json`), timelines live in
  SQLite (`agents-core.db`, same schema the TS daemon wrote) with existing
  JSONL timelines imported once on first start, so the Rust core reads
  state the TS daemon wrote (and vice versa for records).

## Quick start

There is no prebuilt release yet: build from source. You need a Rust
toolchain (`.tool-versions` pins 1.100.1; CI runs on Ubuntu — Windows is
not verified) and git.

```bash
git clone https://github.com/quangdang46/agents-core
cd agents-core
cargo build --workspace --locked

# Run an agent with the mock provider (no provider CLI needed)
./target/debug/agents run "Say hello" --provider mock

# With a real provider CLI installed and authenticated (e.g. codex, claude)
./target/debug/agents run "Fix the failing test" --provider codex
./target/debug/agents ls
./target/debug/agents logs <agent-id>
./target/debug/agents provider ls   # "available" = binary on PATH, not auth
./target/debug/agents status
./target/debug/agents --help
```

### Install

There is no prebuilt release and nothing is published to crates.io
yet, so install from a checkout. Install all three binaries
together (`agents`, `agents-daemon`, `agents-mcp`):
`agents daemon start` execs the `agents-daemon` binary sitting
next to `agents`, falling back to `agents-daemon` on `PATH`, so
installing `agents` alone breaks that command unless the daemon
binary is reachable one of those two ways.

```bash
cargo install --path crates/agents-cli --locked     # agents
cargo install --path crates/agents-daemon --locked  # agents-daemon
cargo install --path crates/agents-mcp --locked     # agents-mcp

agents daemon start          # WebSocket daemon, 127.0.0.1:6767
agents-mcp                   # MCP server on stdio (see docs/mcp.md)
# From a build tree instead: ./target/debug/agents daemon start
```

State lives in `~/.agents-core` by default (`--home` / `$AGENTS_CORE_HOME`
to override).

Warning: a bare `agents daemon pair` (no `--permissions`) grants
the full **owner** preset — every permission, including
`access.manage` and `daemon.manage` — to whoever redeems the
code. Pass `--permissions viewer` or `--permissions operator`
(or an explicit list) unless the paired client really needs full
control. See [docs/permissions.md](docs/permissions.md#pairing-grants-and-defaults).

### Provider status

What the provider registry actually wires today. The CLI, daemon,
and MCP server build it with `registry_with_overrides(...)` from
`agents.providers` in `config.json` (built-ins plus custom
providers, display metadata, and config diagnostics);
`builtin_registry()` is the same registry with no overrides:

| Provider | Path today |
| --- | --- |
| `mock` | In-process mock, no CLI needed |
| `claude` | Interactive `claude --print --input-format stream-json` (multi-turn one process, steer/interrupt, `--resume` recall) |
| `codex` | `codex app-server` JSON-RPC (turn/steer/interrupt/resume) |
| `opencode` | `opencode serve` HTTP+SSE, per-spawn password, prompt in body |
| `opencode-acp` | ACP sessions, proven live (`opencode` itself stays on serve) |
| `copilot`, `antigravity`, `cursor`, `kimi`, `kiro`, `trae` | ACP configured from vendor docs, **unproven** until dogfooded |
| `pi` | `pi --mode rpc` JSONL (turn/steer/abort/resume/fork) |
| `muse` | Catalog/availability only; `run` returns `ProviderUnavailable` |

Claude interactive, Codex AppServer, OpenCode serve, and Pi RPC are
the registered drivers (turn/steer/interrupt/resume proven against
real CLIs, 2026-12-13). The Muse MSP client exists in `agents-providers` as
library code but is not in the registry yet: it becomes a default
only after authenticated real-CLI proof. Custom providers
(`agents.providers`, `extends` a built-in or `acp`) are instantiated
by the registry. See [docs/providers.md](docs/providers.md).

### Embedded (in-process)

Depend on the workspace crates by path or git (nothing is published to
crates.io yet), plus a Tokio runtime:

```toml
[dependencies]
agents-core = { git = "https://github.com/quangdang46/agents-core" }
agents-providers = { git = "https://github.com/quangdang46/agents-core" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use agents_core::{AgentsCore, CoreConfig, AgentSessionConfig};

#[tokio::main]
async fn main() -> agents_core::Result<()> {
    let core = AgentsCore::new(CoreConfig::new(".agents-core-home"));
    // The core starts with an empty provider registry. Register the
    // whole registry built from `agents.providers` in the home's
    // `config.json` (built-ins plus custom providers, display
    // metadata, and config diagnostics), the way the CLI, daemon,
    // and MCP server do. Registering clients one by one with
    // `register_provider` drops that metadata.
    let overrides = core.load_daemon_config()?.agents.providers;
    let registry = agents_providers::registry_with_overrides(&overrides);
    core.register_provider_registry(registry).await;
    core.start().await?;
    let agent = core.agents().create(AgentSessionConfig {
        provider: "mock".into(),
        cwd: ".".into(),
        ..Default::default()
    }).await?;
    let result = core.run_agent(&agent.id, "Say hello").await?;
    println!("{}", result.final_text);
    core.stop().await?;
    Ok(())
}
```

`CoreConfig` fields: `home` (required) and `append_system_prompt` are the
ones that take effect. `listen`, `providers`, and the former feature gates
`connected_hosts_enabled`, `hub_enabled`, `tunnels_enabled`,
`github_enabled`, `terminals_enabled` are deprecated no-ops kept for source
compatibility — nothing reads them, and setting them changes nothing
(provider overrides come from `agents.providers` in `config.json`; the
daemon bind from `daemon.listen`/CLI flags).

## Examples

Two runnable examples, both exercised by `scripts/smoke.sh` / CI:

- **Embedded (in-process, Rust)** —
  [`crates/agents-core/examples/embedded.rs`](crates/agents-core/examples/embedded.rs)
  builds a core, registers the provider registry from
  `agents.providers`, runs one mock agent while subscribed to
  its events (`subscribe_agent`), and prints its reply plus the
  stream-event count. No provider CLI or network needed:

  ```bash
  cargo run -p agents-core --example embedded
  # Mock reply to: Say hello
  # stream events: 4
  ```

  With no argument it uses a throwaway home under the system temp
  directory and removes it afterwards; pass a home directory
  (`-- /path/to/home`) to keep the state.

- **Daemon client (WebSocket, Python stdlib only)** —
  [`examples/daemon-client.py`](examples/daemon-client.py) connects
  to a running daemon, authenticates with the per-run
  `local-credential` from the core home, sends one
  `agent.list.request`, and prints the response payload as JSON.
  With `--subscribe <agent-id>` it instead sends
  `agent.subscribe.request` and streams that agent's fan-out
  events, one JSON line per event (`--max-events N` and
  `--timeout` bound the stream). With `--create` it instead
  sends `agent.create.request` (`--provider`, default `mock`;
  `--cwd`, default the current directory) and prints the
  create payload as one JSON line; adding `--prompt TEXT`
  subscribes to the new agent, sends `agent.prompt.request`,
  prints the prompt acknowledgement, then streams the agent's
  fan-out events until the turn's terminal stream event (a
  failed turn exits 1; `--timeout` bounds the whole exchange,
  so give a real provider more than the 10s default). It
  refuses to send that owner-equivalent credential to a
  non-loopback host; remote
  clients pair instead (see the pairing warning above).

  ```bash
  agents daemon start &   # or a scratch --home/--port
  python3 examples/daemon-client.py ws://127.0.0.1:6767 --home ~/.agents-core
  # {"agents": [...], "requestId": "..."}
  python3 examples/daemon-client.py ws://127.0.0.1:6767 --home ~/.agents-core \
      --subscribe <agent-id> --timeout 60
  # {"agentId": "...", "requestId": "...", "subscribed": true}
  # {"payload": {...}, "type": "agent.stream.update"}
  python3 examples/daemon-client.py ws://127.0.0.1:6767 --home ~/.agents-core \
      --create --prompt "Say hello"
  # {"agent": {...}, "requestId": "..."}
  # {"agentId": "...", "requestId": "...", "subscribed": true}
  # {"accepted": true, "agentId": "...", "behavior": "...", "guidance": "...", ...}
  # {"payload": {...}, "type": "agent.stream.update"}  (until turn_completed)
  ```

## Layout

| Path | Role |
| ---- | ---- |
| `crates/agents-core` | Orchestration library: lifecycle, registry, events, tasks, timeline, workspaces, tools, schedules, forge registry, plugin boundary types, skill selection |
| `crates/agents-providers` | Provider adapters: mock, CLI one-shot, generic ACP; Claude interactive stream-json, Codex AppServer, OpenCode serve, and Pi RPC are the registered drivers; the Muse MSP client is library-only |
| `crates/agents-cli` | Thin headless CLI (`agents` binary, incl. `agents daemon start`) |
| `crates/agents-store` | SQLite timeline + message-queue store (`agents-core.db`, byte-compatible with the old TS daemon) |
| `crates/agents-daemon` | WebSocket daemon: session layer, dotted-namespace RPCs over the core |
| `crates/agents-mcp` | MCP server over the tool catalog (stdio JSON-RPC) |
| `crates/agents-plugins` | Any-language process plugin runtime (stdio JSON-RPC) |
| `crates/agents-host-link` | Connected-host physical link manager below the daemon |
| `crates/agents-<domain>` | Contract-tested pure kernel domains, one crate per domain |
| `crates/agents-protocol` | Re-export shim over the kernel crates; hosts the kernel contract tests |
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
cargo fmt -p agents-core -p agents-providers -p agents-cli -p agents-store -p agents-daemon -p agents-mcp -p agents-plugins -p agents-host-link -p agents-activity -p agents-agent-model -p agents-checkout -p agents-cli-format -p agents-collection -p agents-compat -p agents-config -p agents-forge -p agents-frame -p agents-fs -p agents-highlight -p agents-host -p agents-hub -p agents-identity -p agents-js -p agents-media -p agents-provider-model -p agents-schedule -p agents-session -p agents-tasks -p agents-terminal -p agents-text -p agents-tools -p agents-workspace -p agents-git -p agents-plugin-contract -p agents-timeline -- --check  # 35/36 crates; agents-protocol excluded by policy
```

## Status and limits

- The Rust core ports the **core orchestration surface** (lifecycle,
  registry, events, queue, timeline projection, workspaces,
  tools, schedules, provider contract, CLI), plus the WebSocket daemon,
  the MCP server, and SQLite timeline/queue storage. Interactive
  Muse MSP client is ported as library code but not wired as a
  registry default pending authenticated proof; Claude
  interactive, Codex AppServer, OpenCode serve, and Pi RPC
  are wired and proven. See [PORTING.md](PORTING.md) for the port layout and
  deliberate behaviour deltas.
- Timeline storage is SQLite (`agents-core.db`) for new and existing homes:
  JSONL timelines are imported once, and the orchestrator writes
  straight to SQLite; JSONL is only a fallback while the
  database cannot be opened.
- The daemon requires auth by default (per-run local credential for same-user clients, paired credentials or a password for remote clients — the password is bcrypt-hashed when persisted, env-supplied passwords are not persisted; `agents daemon pair|principals|revoke`). It binds loopback by default; non-loopback fails closed without a password or live paired credential, and direct WebSocket is plaintext —
  do not expose it beyond `127.0.0.1`.
- Connected hosts (direct WebSocket and SSH, multiplexed virtual
  sessions), forge clients (GitHub/GitLab/Gitea), and the any-language
  plugin runtime are ported. Relay/hub hosting and plugin registry
  install wait on protocol/hosting decisions the docs do not settle;
  see PORTING_STATUS.md for the exact remaining gaps.

## Documentation

| Doc | Subject |
| --- | --- |
| [docs/product.md](docs/product.md) | What agents-core is and its principles |
| [docs/architecture.md](docs/architecture.md) | Crate map, daemon RPCs, storage |
| [docs/agent-lifecycle.md](docs/agent-lifecycle.md) | Agent states, relationships, archive |
| [docs/data-model.md](docs/data-model.md) | Persisted state, config, SQLite store |
| [docs/timeline-sync.md](docs/timeline-sync.md) | Live stream vs authoritative history |
| [docs/providers.md](docs/providers.md) | Adding a provider |
| [docs/custom-providers.md](docs/custom-providers.md) | Custom provider config contract |
| [docs/forge-providers.md](docs/forge-providers.md) | Git forge clients |
| [docs/plugins.md](docs/plugins.md) | Any-language process plugins |
| [docs/connected-hosts.md](docs/connected-hosts.md) | Host registry, links, routing |
| [docs/permissions.md](docs/permissions.md) | Daemon permissions and principals |
| [docs/hub.md](docs/hub.md) | Hub relationship design |
| [docs/relay-endpoint-security.md](docs/relay-endpoint-security.md) | Relay endpoint security design |
| [docs/protocol-compatibility.md](docs/protocol-compatibility.md) | Protocol vs feature contract |
| [docs/rpc-namespacing.md](docs/rpc-namespacing.md) | RPC naming convention |
| [docs/rpc-index.md](docs/rpc-index.md) | Every daemon `.request` method: permission, host-forwardable, detail doc |
| [docs/cli.md](docs/cli.md) | CLI command paths, daemon routing, `--json` and exit-code matrix |
| [docs/mcp.md](docs/mcp.md) | MCP server: methods, tool table, required args, `serverId` routing |
| [docs/file-observation.md](docs/file-observation.md) | Workspace file watcher |
| [docs/glossary.md](docs/glossary.md) | Core terminology |
| [docs/development.md](docs/development.md) | Build, run, debug |
| [docs/docker.md](docs/docker.md) | Docker image |
| [docs/testing.md](docs/testing.md) | Test workflow |
| [docs/qa.md](docs/qa.md) | QA evidence bar |
| [PORTING_STATUS.md](PORTING_STATUS.md) | Current state, gaps, blockers |
| [PORTING.md](PORTING.md) | TS to Rust layout and deltas |
| [MIGRATION_POLICY.md](MIGRATION_POLICY.md) | Binding migration rules |
| [SECURITY.md](SECURITY.md) | Threat model and auth |

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE) for attribution.
