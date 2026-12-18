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
                   SQLite agents-core.db                       agents-mcp (stdio)
                   + JSON records                        agents-cli (`agents`)
```

The core owns agent state. Every surface — CLI ([cli.md](cli.md)), daemon RPCs
([rpc-index.md](rpc-index.md)), MCP tools ([mcp.md](mcp.md)) — is a
thin translation layer over `AgentsCore` in `crates/agents-core`; none of them
owns business logic.

## Crates

| Crate | Owns |
| --- | --- |
| `crates/agents-core` | Orchestration library: agent lifecycle, provider registry, event bus, timeline model, workspaces/projects, tool catalog, schedules, tasks, skills, config, and the plugin/forge boundary types (`plugins.rs`, `forge.rs`) |
| `crates/agents-providers` | Provider adapters: mock, CLI providers, ACP, Codex AppServer, OpenCode server, Pi RPC, Muse MSP. Providers handle their own authentication; the core never manages API keys |
| `crates/agents-store` | SQLite timeline + message-queue store (`agents-core.db`). Owns the SQLite backends; pure projection/merge helpers live in `agents-timeline` |
| `crates/agents-daemon` | WebSocket daemon: session layer and dotted-namespace RPCs over the core. Loopback by default (`127.0.0.1:6767`) |
| `crates/agents-mcp` | MCP server over the core tool catalog (stdio JSON-RPC) |
| `crates/agents-plugins` | Any-language process plugin runtime (stdio JSON-RPC) |
| `crates/agents-host-link` | Connected-host physical link manager below the daemon, shared by daemon RPCs and MCP `serverId` routing |
| `crates/agents-cli` | Thin headless CLI over the core (command table and routing classes: [cli.md](cli.md)) |
| `crates/agents-<domain>` | Contract-tested pure kernel domains, one crate per domain (timeline, host, fs, forge, tasks, schedule, js, tools, plugin-contract, cli-format, hub, provider-model, checkout, terminal, highlight, workspace, git, agent-model, frame, collection, text, activity, session, config, media, identity, compat) |
| `crates/agents-protocol` | Re-export shim over the domain crates (split complete, no modules of its own); hosts the contract tests |

Dependency direction is one way: surfaces depend on `agents-core`,
`agents-providers` implements the core's provider traits, and
`agents-store` adapts the domain crates for the core. Domain leaf crates
depend only on sibling leaves. Nothing depends on the CLI or MCP
crates; the CLI additionally depends on `agents-daemon` (daemon
discovery/auth, host-link manager, WebSocket config for routed
calls).

Embedders configure the core through `CoreConfig`, of which only `home`
and `append_system_prompt` take effect. Its `listen`, `providers`, and
`*_enabled` fields are deprecated no-ops kept for source compatibility
with the TS facade — nothing reads them (provider overrides come from
`agents.providers` in `config.json`, the daemon bind from
`daemon.listen`/CLI flags, and there are no connected-hosts/hub/tunnels/
GitHub/terminals feature gates).

## Core start modes

One process per home is primary: the daemon. Primary start creates and
migrates the home, repairs stale `running` records to `closed`, resumes
interrupted agents, restores and dispatches persisted queues, observes
workspaces, ticks schedules, and collects idle runtimes.

The daemon binary enforces the one-primary rule with the `agents-core.pid`
flock (see [data-model.md](data-model.md)): taken before primary start
and held for the process lifetime, so a second daemon on the same home
exits before recovery or local-credential rotation. The reload-per-op
JSON stores shared with CLI processes (`daemon-auth.json`, `hosts.json`)
take the same flock primitive on a sibling `.lock` file across
reload → mutate → rename, so concurrent writers lose no entries.

Start and stop serialize on one lifecycle lock
(`Stopped → Starting → Started → Stopping` in
`crates/agents-core/src/orchestrator.rs`): a concurrent second start
no-ops instead of duplicating tickers or resume turns, a start issued
during stop waits and then starts, and stop marks `Stopping` before
teardown so new work is refused while sessions close. Background work
spawned by a start carries its epoch and exits after a stop+restart
supersedes it.

Other processes sharing the home start secondary or read-only
(`StartMode` in `crates/agents-core/src/orchestrator.rs`). Secondary loads
the same state and runs explicit operations, but does none of the primary
recovery above. Read-only additionally creates and migrates nothing — a
missing home reads as empty, `agents-core.db` opens read-only — and refuses
every mutation. The CLI maps read commands (`ls`, `logs`, `inspect`,
`wait`, `status`, `provider ls|catalog|doctor`,
`workspace ls|inspect`, `workspace labels ls`,
`schedule ls`) to read-only and other in-process mutations to
secondary; `wait` reloads state per poll. The injected MCP server
starts secondary.

CLI routing has three classes ([cli.md](cli.md#routing) owns the
per-command table). In-process commands run as above with or
without a daemon. Daemon-if-it-holds-home commands route through
the daemon RPCs when a daemon holds the home flock instead of
running a second session in a secondary core: live-agent and
workspace mutations (`run|create|stop|archive|switch|rewind|fork|
delete`, `workspace create|archive|restore`), `workspace status`,
`daemon password set|clear`, `host probe|update`, and the plugin
commands other than `plugin init|validate` and the daemon-required
lifecycle below (`plugin call|ls`, `plugin provider
catalog|session-run|status`, `plugin settings get|set`,
`plugin usage check|reports`, `plugin worktree
create|remove|restore`). Daemon-required commands act on state
only the running daemon owns and error without one: `queue
list|promote|withdraw`, `permission respond`, and the plugin
lifecycle `plugin logs|reload|restart|stop` plus `plugin tunnel
status|open|close`. Routed calls use `features.cliAgentRouting`
with the loopback local credential; the URL resolves from
`--daemon-url`/`AGENTS_DAEMON_URL`, then the trusted
`<home>/daemon-listen.json` discovery file (only while the home
flock is held and its pid matches the pid-file record), then
`daemon.listen`, then `127.0.0.1:6767`. An unreachable daemon
fails closed, never a secondary fallback.

## WebSocket protocol

The daemon speaks JSON text frames over one WebSocket connection. The hello
handshake and message shapes stay compatible with earlier clients; see
[protocol-compatibility.md](protocol-compatibility.md) for the contract and
[rpc-namespacing.md](rpc-namespacing.md) for naming new RPCs, and
[rpc-index.md](rpc-index.md) for the full method index (permission gate and
host-forwardable mark per method). Wire types live
in `crates/agents-daemon/src/protocol.rs`; dispatch lives in
`crates/agents-daemon/src/rpc.rs` and delegates every operation to the core.

Implemented RPCs are dotted `.request`/`.response` pairs across the
`agent.*` lifecycle, queue, timeline, and skills sets, `workspace.*`,
`schedule.*`, `provider.list`, `host.*` connected-host routing, `plugin.*`
runtime and contribution surfaces, `forge.*` GitHub/GitLab/Gitea clients,
`usage.list_reports`, `daemon.auth.*`,
`daemon.config.get`/`daemon.config.update` (redacted config read and sparse
patch through the core config store, classified live / restart-required /
stored-no-consumer; feature `daemonConfig`), and `server.info`.
Every RPC and outbound fan-out is permission-gated; see
[permissions.md](permissions.md). Stream events flow to subscribers while
a turn runs.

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
workspace registries, `schedules/`, `hosts.json`, `daemon-auth.json`, and
`agents-core.db` (SQLite timeline and message queues, with legacy JSONL timelines
imported on migration). The daemon logs to stderr; there is no log file.
See [data-model.md](data-model.md).

## Not in this repo

No UI of any kind: desktop, mobile, and web clients are consumers in
their own repos. Terminal/PTY execution and browser-tab tools are UI
concerns and are deliberately not ported; the pure terminal decision
helpers live in `crates/agents-terminal` for consumers that need
them.

Daemon authentication is required by default: per-run local credential,
paired credentials, and an optional daemon password, with
permission-gated RPCs and fail-closed non-loopback binds. Direct
WebSocket is still plaintext, so prefer loopback or a tunnel; see
[permissions.md](permissions.md) and [SECURITY.md](../SECURITY.md).

Known gaps, tracked in `PORTING_STATUS.md`:

- Relay/hub hosting is not settled in the docs, so no relay transport is
  implemented; connected hosts work over direct WebSocket and SSH
  ([connected-hosts.md](connected-hosts.md),
  [relay-endpoint-security.md](relay-endpoint-security.md)).
- Plugin registry install has no settled registry protocol or hosting;
  directory and git plugin sources work ([plugins.md](plugins.md)).
- Contributed plugin providers are an operator surface; they do not join
  the built-in provider registry or agent lifecycle.
- Interactive providers join the registry defaults only after proof
  against an authenticated real CLI.
- File observation ([file-observation.md](file-observation.md)):
  WorkspaceGit status consumer plus a Linux inotify observer
  (polling degradation elsewhere) pushing
  `workspace.git.status.update`; macOS/Windows inventory,
  canary and the setup-timeout ladder are
  still deferred; health metrics landed loop 9.
