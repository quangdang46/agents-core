# Development

agents-core is a Cargo workspace. There is no TypeScript, no UI, and no
dev server to run: build the crates, run the CLI or daemon against a
scratch home, and run the tests.

## Prerequisites

- A stable Rust toolchain (`cargo`, `rustfmt`, `clippy`).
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

Add `--json` to CLI commands for machine-readable output.

The daemon binds loopback by default and authentication is required:
same-user clients use the per-run `local-credential` file (0600) in the
core home, remote clients use a paired credential or the daemon password
(`PASEO_PASSWORD`). Non-loopback binds fail closed without a password or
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
(`.github/workflows/rust.yml`) runs format checks and the workspace tests.

Format only the crates you touched:

```bash
cargo fmt -p agents-core -p agents-providers -p agents-cli -p agents-store -p agents-daemon -p agents-mcp -p agents-plugins -p agents-host-link -p agents-kernel-activity -p agents-kernel-agent -p agents-kernel-checkout -p agents-kernel-cli -p agents-kernel-collection -p agents-kernel-compat -p agents-kernel-config -p agents-kernel-forge -p agents-kernel-frame -p agents-kernel-fs -p agents-kernel-highlight -p agents-kernel-host -p agents-kernel-hub -p agents-kernel-identity -p agents-kernel-js -p agents-kernel-media -p agents-kernel-provider -p agents-kernel-schedule -p agents-kernel-session -p agents-kernel-tasks -p agents-kernel-terminal -p agents-kernel-text -p agents-kernel-tools -p agents-kernel-workspace -p agents-kernel-git -p agents-kernel-plugin -p agents-kernel-store
```

CI checks formatting for 35 of the 36 workspace crates (the list above
plus every `agents-kernel-*` crate). Never `cargo fmt --all`: it also
reformats `crates/paseo-core-protocol`, the one crate outside the gate,
whose layout is kept stable for contract diffs.

## Debugging

- The daemon logs to stderr.
- Agent records, registries, and `config.json` are JSON under the core
  home; timelines and message queues are in `paseo.db` (SQLite).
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
