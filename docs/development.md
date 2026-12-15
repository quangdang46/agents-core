# Development

agents-core is a Cargo workspace. There is no TypeScript, no UI, and no
dev server to run: build the crates, run the CLI or daemon against a
scratch home, and run the tests.

## Prerequisites

- The pinned Rust toolchain (`.tool-versions`: 1.100.1; `cargo`, `rustfmt`, `clippy`).
- The provider CLIs you want to exercise (Claude Code, Codex, Copilot,
  OpenCode, Pi, Antigravity, Muse Code), installed and authenticated
  through their own login flows. The core never manages provider API keys.
  The `mock` provider needs nothing and is what tests and demos use.

## Build and run

```bash
cargo build --workspace
./target/debug/agents status
./target/debug/agents run --provider mock "Say hello"
./target/debug/agents ls
./target/debug/agents daemon start          # WebSocket daemon, 127.0.0.1:6767
./target/debug/agents-mcp                   # MCP server on stdio
```

State lives in `~/.agents-core` by default. Pass `--home <dir>` or set
`$AGENTS_CORE_HOME` to use a scratch home so experiments never touch real
agent state:

```bash
./target/debug/agents --home /tmp/agents-dev run --provider mock "Say hello"
./target/debug/agents --home /tmp/agents-dev logs <agent-id>
```

Most commands accept the global `--json` flag for machine-readable
output; foreground `run --json` suppresses the text stream so stdout
is pure JSON, and `schedule pause|resume|delete --json` print the
schedule (or `{scheduleId, deleted: true}`) instead of the text
line. The exception that prints plain text regardless is
`daemon start`; `workspace inspect` always prints pretty JSON.
Errors under `--json` are one JSON document on stdout:
`{"error": "<message>", "code": "<machine code>"}` — never a report
document followed by a second error document. Exit codes scripts
can branch on: `0` success, `1` generic failure, `2`
usage/invalid config, `3` not found, `124` timeout, `130` canceled
turn. The matrix in detail:

- A turn that settles in error is `1` (canceled: `130`) on every
  foreground path: `run`, a dispatched `switch`, and a dispatched
  `queue promote`, local and daemon-routed alike; their `--json`
  results carry `error` plus a machine `code` such as
  `permission_blocked` or `turn_failed` (the daemon switch/promote
  payloads carry `error`/`code`/`canceled` too). A switch/promote
  that is still queued is accepted success (`0`).
- `wait` settling in `error`/`closed` is `1`; its `--json` result
  is `{agentId, status, error, code}` (error/code null when idle).
- Not found is `3`: agent, workspace, project, schedule, host
  remove, daemon revoke of an unknown/already-revoked
  principal/credential, workspace label, queued message, and
  rewind target message — local and routed (the routed wire code
  prefix, e.g. `queue_message_not_found`, maps back to `3`).
- CLI validation is `2`: clap usage errors plus empty
  `switch` prompt/provider, unparseable plugin JSON arguments
  (`plugin call`/`settings set`/`provider session-run`/`worktree`
  requests, routed or local), `daemon pair` permission/kind/ttl
  validation, and `host add --credential-env` naming an
  unset/empty variable.
- `provider doctor <id>` for one bad provider prints its one
  report document and exits `1`; `provider doctor` with no id is
  a survey of all providers and exits `0`, each row carrying its
  own status.
- `stop` on a known idle agent is idempotent success
  (`interrupted: false`); an unknown agent is `3`.
- `plugin usage|provider|worktree` (like `ls|call|settings`) route
  through the daemon when it holds the home — usage reports
  collect the `usage.list_reports` update stream — and fail
  closed if that daemon is unreachable, never spawning a
  duplicate local plugin manager. Without a daemon they run
  against a local manager as before.

The daemon binds loopback by default and authentication is required.
On bind it records the actually-bound address in
`<home>/daemon-listen.json` (removed on shutdown); routed CLI
commands resolve the daemon URL as `--daemon-url`/env, then that
discovery file (trusted only while the home flock is held and its
pid matches the pid-file record), then `daemon.listen` config, then
`127.0.0.1:6767` — so `--port 0` and port overrides are found
without flags.
same-user clients use the per-run `local-credential` file (0600) in the
core home, remote clients use a paired credential or the daemon password
(`--password-env <VAR>`, else `AGENTS_CORE_PASSWORD`, then
legacy `PASEO_PASSWORD`, then `AGENTS_DAEMON_PASSWORD`, then
the persisted bcrypt hash; env-supplied
passwords are not persisted). The daemon binary also takes
`--host`/`--port`/`--home`/`--unsafe-disable-auth`, and `agents-mcp`
takes `--home`/`--provider`/`--caller-agent`; all three binaries answer `--help`/`--version`.
Non-loopback binds fail closed without a password or
a live paired credential, and direct WebSocket is plaintext, so prefer
loopback or a tunnel. Never restart a daemon that is managing live
agents without permission — restarting it kills the agents it owns.

## Tests

```bash
cargo test --workspace          # everything, incl. kernel contract tests
cargo test -p agents-core       # one crate
cargo test -p agents-daemon --test integration
```

See [testing.md](testing.md) for the testing standard and
[qa.md](qa.md) for the evidence bar on pull requests. CI
(`.github/workflows/rust.yml`) runs format checks, the workspace tests,
clippy as an advisory job, and a Docker build
(`.github/workflows/docker.yml`).

Format the crates you touched. The command below is the full CI fmt
gate list (35 crates), so it is safe to run as-is:

```bash
cargo fmt -p agents-core -p agents-providers -p agents-cli -p agents-store -p agents-daemon -p agents-mcp -p agents-plugins -p agents-host-link -p agents-activity -p agents-agent-model -p agents-checkout -p agents-cli-format -p agents-collection -p agents-compat -p agents-config -p agents-forge -p agents-frame -p agents-fs -p agents-highlight -p agents-host -p agents-hub -p agents-identity -p agents-js -p agents-media -p agents-provider-model -p agents-schedule -p agents-session -p agents-tasks -p agents-terminal -p agents-text -p agents-tools -p agents-workspace -p agents-git -p agents-plugin-contract -p agents-timeline
```

CI checks formatting for exactly those 35 of the 36 workspace crates.
Never `cargo fmt --all`: it also
reformats `crates/agents-protocol`, the one crate outside the gate,
whose layout is kept stable for contract diffs.

## Debugging

- The daemon logs to stderr.
- Agent records, registries, and `config.json` are JSON under the core
  home; timelines and message queues are in `agents-core.db` (SQLite).
  `agents logs <agent-id>` prints one agent's timeline.
- `agents inspect <agent-id>` shows one agent in detail;
  `agents provider ls` shows provider availability.
- For protocol work, read [protocol-compatibility.md](protocol-compatibility.md)
  before changing any wire shape, and [rpc-namespacing.md](rpc-namespacing.md)
  before adding an RPC.

## Where things live

See [architecture.md](architecture.md) for the crate map. Provider work
starts in [providers.md](providers.md); user-facing provider configuration
is [custom-providers.md](custom-providers.md).
