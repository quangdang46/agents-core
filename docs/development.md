# Development

agents-core is a Cargo workspace. There is no TypeScript, no UI, and no
dev server to run: build the crates, run the CLI or daemon against a
scratch home, and run the tests.

## Prerequisites

- The pinned Rust toolchain (`.tool-versions`: 1.100.1; `cargo`, `rustfmt`, `clippy`).
- The provider CLIs you want to exercise (Claude Code, Codex, Copilot,
  OpenCode, Pi, Antigravity, Muse Code), installed and authenticated
  through their own login flows (or provider `env`/`envPassThrough`
  config; see [SECURITY.md](../SECURITY.md#agent-authentication)).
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

The CLI contract — command paths, daemon routing classes, the
`--json` shape, and the exit-code matrix (`0` success, `1` generic
failure, `2` usage/invalid config, `3` not found, `124` timeout,
`130` canceled turn, `141` stdout pipe closed by the consumer —
128+SIGPIPE; child-spawning commands ignore SIGPIPE for their
children and surface EPIPE as an error instead) — lives in
[cli.md](cli.md); the MCP tool
table lives in [mcp.md](mcp.md). Plugin `usage|provider|worktree`
(like `ls|call|settings`) route through the daemon when it holds
the home — usage reports collect the `usage.list_reports` update
stream — and fail closed if that daemon is unreachable, never
spawning a duplicate local plugin manager.

The daemon binds loopback by default and authentication is required.
On bind it records the actually-bound address in
`<home>/daemon-listen.json` (removed on shutdown), which routed CLI
commands use for daemon URL resolution (see [cli.md](cli.md)).
Same-user clients use the per-run `local-credential` file (0600) in the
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
[qa.md](qa.md) for the evidence bar on pull requests. CI is four
workflows, all on `ubuntu-latest` (no macOS/Windows job today):
`rust.yml` runs the fmt gate, the workspace tests (plus a
no-`sqlite`-feature core build and examples/smoke), and clippy as an
advisory (`continue-on-error`) job; `docker.yml` builds the image and
smoke-tests its auth/bind behavior; `docs.yml` checks documentation
links; `audit.yml` runs `cargo audit` on a schedule and on push.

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
