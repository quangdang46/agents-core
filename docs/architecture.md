# Architecture

agents-core is a headless Rust core for monitoring and controlling local AI
coding agents. There is no UI in this repo. Desktop, mobile, web, and other
clients are consumers that talk to the core over its WebSocket daemon or MCP
server; they live in their own repos.

## System overview

```
provider CLIs / servers          agents-providers          agents-core
(Claude Code, Codex,      ──►    adapters behind    ──►    orchestration:
 Copilot, OpenCode, Pi,          AgentClient /             lifecycle, registry,
 Antigravity, Muse Code,         AgentSession              events, timeline,
 ACP agents, mock)                                         workspaces, tools,
                                                           schedules, tasks
                                                                │
                          ┌─────────────────────────────────────┤
                          ▼                                     ▼
                   agents-store                          agents-daemon (WS)
                   SQLite paseo.db                       agents-mcp (stdio)
                   + JSON records                        agents-cli (`agents`)
```

The core owns agent state. Every surface — CLI, daemon RPCs, MCP tools — is a
thin translation layer over `AgentsCore` in `crates/agents-core`; none of them
owns business logic.

## Crates

| Crate | Owns |
| --- | --- |
| `crates/agents-core` | Orchestration library: agent lifecycle, provider registry, event bus, timeline model, workspaces/projects, tool catalog, schedules, tasks, skills, config, and the plugin/forge boundary types (`plugins.rs`, `forge.rs`) |
| `crates/agents-providers` | Provider adapters: mock, CLI providers, ACP, Codex AppServer, OpenCode server, Pi RPC, Muse MSP. Providers handle their own authentication; the core never manages API keys |
| `crates/agents-store` | SQLite timeline + message-queue store (`paseo.db`). A thin adapter over the kernel backends; it does not re-implement them |
| `crates/agents-daemon` | WebSocket daemon: session layer and dotted-namespace RPCs over the core. Loopback by default (`127.0.0.1:6767`) |
| `crates/agents-mcp` | MCP server over the core tool catalog (stdio JSON-RPC) |
| `crates/agents-plugins` | Any-language process plugin runtime (stdio JSON-RPC) |
| `crates/agents-cli` | Thin headless CLI: `agents run/create/ls/logs/wait/stop/archive/delete/inspect/status`, `agents daemon start`, `agents provider ls`, `agents workspace ls/create`, `agents schedule ls` |
| `crates/paseo-core-protocol` | Contract-tested pure kernels (timeline, queue, coalescer, cron, …). `agents-store` adapts them; it does not re-implement them |

Dependency direction is one way: surfaces depend on `agents-core`,
`agents-providers` implements the core's provider traits, and
`agents-store` adapts the kernel crate for the core. Nothing depends on the
CLI, daemon, or MCP crates.

## WebSocket protocol

The daemon speaks JSON text frames over one WebSocket connection. The hello
handshake and message shapes stay compatible with earlier clients; see
[protocol-compatibility.md](protocol-compatibility.md) for the contract and
[rpc-namespacing.md](rpc-namespacing.md) for naming new RPCs. Wire types live
in `crates/agents-daemon/src/protocol.rs`; dispatch lives in
`crates/agents-daemon/src/rpc.rs` and delegates every operation to the core.

Implemented RPCs are the `agent.*` lifecycle set (`list`, `create`, `run`,
`logs`, `stop`, `archive`, `delete`, `subscribe`/`unsubscribe`) plus
`server.info`, each as a `.request`/`.response` pair. Stream events flow to
subscribers while a turn runs.

## Agent lifecycle

An agent moves `initializing → idle → running → idle`, with `error` for a
failed turn and `closed` for a persisted record with no live provider
runtime. Archive is a soft delete that cascades to managed children; delete
removes the record and its timeline. See
[agent-lifecycle.md](agent-lifecycle.md) for states, relationships, and
archive semantics, and [timeline-sync.md](timeline-sync.md) for how history
is stored and delivered.

## Storage

State lives in the core home (`~/.agents-core` by default, `--home` /
`$AGENTS_CORE_HOME` to override): `config.json`, agent records, project and
workspace registries, `schedules/`, and `paseo.db` (SQLite timeline and
message queues, with legacy JSONL timelines imported on migration). See
[data-model.md](data-model.md).

## Not in this repo

These were part of the earlier TypeScript system and are not ported yet.
Their design docs remain as the contract for the follow-up work, marked with
their status at the top of each file:

- Relay, connected hosts, and Hub transports
  ([relay-endpoint-security.md](relay-endpoint-security.md),
  [connected-hosts.md](connected-hosts.md), [hub.md](hub.md))
- Plugin runtime — manifest validation and the plugin-process RPC boundary
  types are ported (`crates/agents-core/src/plugins.rs`); the compiler,
  supervisor, and session transport are not ([plugins.md](plugins.md))
- Forge clients — the registry is ported
  (`crates/agents-core/src/forge.rs`); the GitHub/GitLab/Gitea clients are
  not ([forge-providers.md](forge-providers.md))
- Terminal sessions and any UI

Daemon authentication/pairing is also not ported yet; do not expose the
daemon beyond loopback until it lands.
