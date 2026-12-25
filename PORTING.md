# Porting — TypeScript to Rust

Maintainer: quangdang46. Origin source: Paseo. agents-core is a
derivative work under Apache License 2.0 (see LICENSE and NOTICE;
the Paseo copyright and attribution are retained).

How the old Paseo TypeScript tree maps to this Rust workspace, and
the deliberate behaviour deltas. The port removed all UI and the
TypeScript runtime, rewrote the headless core in Rust, and split
the original 183-module kernel into 27 pure domain leaf crates
under root `crates/` (36 crates total), keeping the 412 kernel
contract tests as the compatibility truth throughout. Current status and remaining
work live in `PORTING_STATUS.md`; the binding rules live in
`MIGRATION_POLICY.md`. Condensed 2026-12-13; the per-file map
was dropped because the TS tree no longer exists here.

## Layout

- All Rust lives in root `crates/` (36 crates: 8 runtime +
  27 domain leaves + the `agents-protocol` shim). Runtime
  crates: `agents-core` (orchestration), `agents-providers`,
  `agents-cli`, `agents-store` (SQLite `agents-core.db`),
  `agents-daemon` (WebSocket RPC), `agents-mcp`,
  `agents-host-link`, `agents-plugins`.
- The 27 domain leaves are pure crates split out of the
  original 183-module kernel, named `agents-<domain>`
  (collisions: `agents-cli-format`, `agents-timeline`,
  `agents-plugin-contract`, `agents-provider-model`,
  `agents-agent-model`). `agents-protocol` remains as a
  re-export shim hosting the 412 kernel contract tests — the
  compatibility truth for the port. A divergence from a contract
  test is a bug in the port, not in the test.
- Deleted, not ported: all UI packages (app, desktop, website,
  Expo/Electron), the TypeScript runtime, TS plugin examples,
  release tooling, and upstream changelog history. Terminal/PTY
  execution and browser-tab tools are UI concerns and stay out;
  their pure decision helpers live in leaf crates.

## Deliberate behaviour deltas

- Plugin API breaks from the TS SDK: plugins are any-language
  processes over stdio JSON-RPC (decision B, issue #2). See
  `docs/plugins.md`.
- Daemon auth is required by default (the TS daemon trusted
  loopback). Same-user clients use the per-run
  `local-credential` file; remote clients pair or use the
  daemon password. `--unsafe-disable-auth` is loopback-only.
- Interactive clients are the registry defaults where proven
  real (Claude stream-json, Codex AppServer, OpenCode serve,
  Pi RPC); one-shot paths remain unregistered fallbacks, and
  the Muse MSP client stays library-only pending
  authenticated proof (issue #1).
- ACP `session/load` falls back to a fresh session when resume
  is unavailable; restart recovery resends the resume prompt.
- Voice/speech config parses and is ignored; MCP `browser_*`
  tools were dropped with the UI — they are not listed, and
  calling one returns the unknown-tool error; stopping an
  agent from another process works only via detach/daemon
  paths.
- Bundled skills content is operator-supplied
  (`AGENTS_SKILLS_SOURCE`); old Paseo skill texts are not
  re-shipped.

## Follow-up

See `PORTING_STATUS.md` for open issues (#1 providers proof,
#3 relay/hub, #4 converge) and the blocker list. Nothing in
this file overrides it.
