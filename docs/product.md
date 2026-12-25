# Product

agents-core is a headless Rust core for running, monitoring, and
controlling coding agents. It has no UI of its own: any desktop,
mobile, web, or command-line experience is a consumer built on
top of this core, talking to it over the WebSocket daemon, the
MCP server, or the Rust library directly.

It derives from Paseo (Apache-2.0; see `../LICENSE` and
`../NOTICE`) and continues in its own direction as a clean,
full-Rust core that other people can build any product on.

## Principles

- **Agents are the focus.** The central workflow is giving an
  agent a task, understanding what it is doing, providing
  direction, and reviewing the result. A feature earns its place
  by improving that workflow; familiarity alone does not make
  it a requirement.
- **Low floor, high ceiling.** With a supported coding agent
  installed and authenticated, you can run an agent from the
  CLI without configuring a VPN or knowing plugins exist. The
  same core also serves a home server, an automated workflow,
  or a custom client: the daemon runs independently of any
  client, and multiple clients can share one daemon.
- **Ownership.** Self-hosted on your machines, with your
  environment, files, and credentials. Provider choice stays
  open through built-in and custom providers; plugin providers
  are an operator surface, not agent lifecycle. No telemetry,
  tracking, or forced account. Apache-2.0 licensed: inspect it,
  modify it, build on it.
- **Lean core.** Every addition has a lasting cost in
  interface, testing, and maintenance. Prefer a small number
  of well-shaped capabilities and reusable extension points
  over specialized built-in workflows. Some built-in
  capabilities may later make more sense as plugins; any such
  move preserves a coherent default experience.
- **Extensibility.** Plugins are any-language processes over
  stdio JSON-RPC ([plugins.md](plugins.md)). Someone who needs
  a different provider or a custom command can build and share
  it independently, on their own schedule. Dashboards,
  automation services, and alternative clients build on the
  same daemon/library/MCP surfaces without becoming features
  of the core.

## Boundaries

- No UI, terminal/PTY execution, or browser-tab tools in this
  repo; those are consumer concerns.
- The daemon protocol stays backward-compatible; features gate
  on `server_info.features.*`. See
  [protocol-compatibility.md](protocol-compatibility.md).
- Relay/hub hosting is designed
  ([relay-endpoint-security.md](relay-endpoint-security.md),
  [hub.md](hub.md)) but not settled; connected hosts work
  today over direct and SSH links
  ([connected-hosts.md](connected-hosts.md)).

See [architecture.md](architecture.md) for the system design,
`../PORTING_STATUS.md` for current state and remaining gaps,
and [Contributing](../CONTRIBUTING.md) to participate.
