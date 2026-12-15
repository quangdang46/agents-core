# CLAUDE.md / AGENTS.md

`AGENTS.md` is a symlink to this file: one canonical copy for
Claude Code (`CLAUDE.md`) and other coding agents (`AGENTS.md`).
Edit this file, not the symlink.

agents-core is a headless Rust core for monitoring and controlling local AI coding agents. There is no UI in this repo — any UI is a consumer of this core, never part of it.

**Wired providers today:** mock, Claude Code interactive stream-json, Codex AppServer, OpenCode serve, Pi RPC, ACP (Copilot, Antigravity, Cursor, Kimi, Kiro, Trae, OpenCode as `opencode-acp`; `opencode` stays on serve). Muse is catalog-only; the Muse MSP client is library-only pending authenticated proof (issue #1).

## Repository map

This is a Cargo workspace at the repo root (`Cargo.toml`, `crates/`):

- `crates/agents-core` — Orchestration library: agent lifecycle, registry, events, tasks, timeline, workspaces, tools, schedules
- `crates/agents-providers` — Provider adapters: mock, CLI providers, ACP, Codex AppServer, OpenCode server, Pi RPC, Muse MSP
- `crates/agents-cli` — Thin headless CLI: `agents run/create/ls/logs/wait/stop/archive/switch/queue list|withdraw|promote/rewind/fork/delete/inspect/status`, `agents daemon start|pair|principals|revoke`, `agents provider ls|catalog|doctor`, `agents workspace ls|create|archive|restore|inspect|pin|unpin|labels`, `agents schedule ls|create|update|pause|resume|delete`, `agents host ls|add|probe|remove`, `agents plugin ls|call|settings|usage|provider|worktree|logs|restart|stop|tunnel|validate|init`, `agents skills status|select|reconcile|uninstall|import-legacy`, `agents forge github|gitlab|gitea pr view|facts|merge|checkout|poll / issue create|close` (full table: docs/cli.md)
- `crates/agents-store` — SQLite timeline + message-queue store (`agents-core.db`, legacy `paseo.db` migrated on open)
- `crates/agents-daemon` — WebSocket daemon: session layer, dotted-namespace RPCs over the core
- `crates/agents-mcp` — MCP server over the tool catalog (stdio JSON-RPC)
- `crates/agents-host-link` — connected-host physical link manager below the daemon, shared by daemon RPCs and MCP `serverId` routing (issue #3)
- `crates/agents-plugins` — any-language process plugin runtime (stdio JSON-RPC, issue #2)
- `crates/agents-timeline` — pure timeline projection/merge helpers incl. source row, no SQLite (split from the kernel, issue #4)
- `crates/agents-host` — connected-host/relay kernel helpers (split from the kernel, issue #4)
- `crates/agents-fs` — atomic writes and path derivation (split from the kernel, issue #4); `agents-core` uses its atomic-write implementation directly
- `crates/agents-forge` — git remote parsing, branch slugs, forge web hosts (split from the kernel, issue #4)
- `crates/agents-tasks` — task graph, background work, workflow machine (split from the kernel, issue #4)
- `crates/agents-schedule` — cadence conversion, cron expression parsing, next-run computation (split from the kernel, issue #4)
- `crates/agents-js` — JS text/Date semantics leaf (only `serde_json`) (split from the kernel, issue #4)
- `crates/agents-tools` — agent labels, tool policy/config, name normalization, presentation sections (split from the kernel, issue #4)
- `crates/agents-plugin-contract` — plugin registry/frame/source kernel helpers (split from the kernel, issue #4)
- `crates/agents-cli-format` — CLI dispatch/formatting/row kernel helpers (split from the kernel, issue #4)
- `crates/agents-hub` — hub failure/origin/problem/run-input kernel helpers (split from the kernel, issue #4)
- `crates/agents-provider-model` — provider history/model/options/snapshot/usage kernel helpers (split from the kernel, issue #4)
- `crates/agents-checkout` — change-request checkout, checkout error/git/status kernel helpers (split from the kernel, issue #4)
- `crates/agents-terminal` — terminal capture/input/palette/profiles/replay/serializer kernel helpers (split from the kernel, issue #4)
- `crates/agents-highlight` — highlight colors/parsers/themes kernel helpers (split from the kernel, issue #4)
- `crates/agents-workspace` — workspace/worktree/sha256 kernel helpers (split from the kernel, issue #4)
- `crates/agents-git` — git metadata/process/quoted-path/rev-parse kernel helpers (split from the kernel, issue #4)
- `crates/agents-agent-model` — agent archive/attention/configuration/message/metrics/title/create-agent/lifecycle kernel helpers (split from the kernel, issue #4)
- `crates/agents-frame` — binary frame demux, diff batches/frame, file-transfer frame kernel helpers (split from the kernel, issue #4)
- `crates/agents-collection` — collection query/reducer, versioned collection, pager/cursor, fetch page, record patch, shallow equal kernel helpers (split from the kernel, issue #4)
- `crates/agents-text` — base64/display/duration/error/JS-scanner/JSON/scan/text-match/YAML kernel helpers (split from the kernel, issue #4)
- `crates/agents-activity` — ACP tool-call detail, activity curator, stream coalescer, timeline content, hook activity, handoff context, tool-call parser kernel helpers (split from the kernel, issue #4)
- `crates/agents-session` — client message id, finish notification, message defaults, notification preferences, prompt attachments, retry/report/sequence/admission/subscription/system-prompt kernel helpers (split from the kernel, issue #4)
- `crates/agents-config` — config environment, hook settings, launch wrap, listen, npm source, option controls, pairing format, physical socket, runtime MCP config, server path, skill selection kernel helpers (split from the kernel, issue #4)
- `crates/agents-media` — audio utils, image dimensions, legacy usage icons, usage presentation kernel helpers (split from the kernel, issue #4)
- `crates/agents-identity` — project key, repository directory, resolve workspace id kernel helpers (split from the kernel, issue #4)
- `crates/agents-compat` — legacy rewind epoch, send-while-running stuck test utils, temp GitHub repo, test-utils platform kernel helpers (split from the kernel, issue #4)
- `crates/agents-protocol` — Re-export shim over the split domain crates (issue #4 complete: no modules of its own left); hosts the kernel contract tests

## Docs

`docs/` is the source of truth for system-level and process-level knowledge. **"The docs", "check the docs", or "check the X docs" always mean this directory — not the web.** Look here before fetching anything online; the docs capture gotchas and conventions you cannot derive from the code or external sources.

At the start of non-trivial work, list `docs/` and skim anything relevant to the task.

| Doc                                                                  | What's in it                                                                                                                   |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| [docs/product.md](docs/product.md)                                   | What agents-core is, who it's for, where it's going                                                                                  |
| [docs/architecture.md](docs/architecture.md)                         | Crate map, daemon RPCs, storage, what is not ported                                                |
| [docs/agent-lifecycle.md](docs/agent-lifecycle.md)                   | Agent states, parent/child relationships, archive semantics, tabs vs archive, subagents track                                  |
| [docs/data-model.md](docs/data-model.md)                             | Persisted state: agent records, config, SQLite timeline/queue                                                         |
| [docs/glossary.md](docs/glossary.md)                                 | Authoritative core terminology, no synonyms                                                                         |
| [docs/providers.md](docs/providers.md)                               | Adding a new agent provider end-to-end                                                                                         |
| [docs/forge-providers.md](docs/forge-providers.md)                   | Adding a git forge: registry/manifest, drop-in checklist, self-host/GHES, the two facts tiers                                  |
| [docs/custom-providers.md](docs/custom-providers.md)                 | Custom provider config: Z.AI, Alibaba/Qwen, ACP agents, profiles, custom binaries                                              |
| [docs/plugins.md](docs/plugins.md)                                   | Any-language process plugins: manifest, directory source config, stdio JSON-RPC protocol, permissions                                  |
| [docs/relay-endpoint-security.md](docs/relay-endpoint-security.md)   | Relay E2EE modes: Noise NK mapping, record framing, negotiation, the `requireProtectedSecurity` flag, close codes              |
| [docs/development.md](docs/development.md)                           | Cargo build/run/test, scratch home, scoped cargo fmt                                                     |
| [docs/docker.md](docs/docker.md) | Headless Docker image, /data volume, daemon auth in containers |
| [docs/rpc-namespacing.md](docs/rpc-namespacing.md)                   | WebSocket RPC naming convention — dotted namespaces and `.request`/`.response` pairs                                           |
| [docs/rpc-index.md](docs/rpc-index.md)                               | Every daemon `.request` method: permission gate, host-forwardable mark, detail doc; drift-tested against dispatch            |
| [docs/cli.md](docs/cli.md) | CLI command paths (drift-tested against clap), daemon routing classes, `--json` shape, exit-code matrix |
| [docs/mcp.md](docs/mcp.md) | MCP stdio server: methods, error codes, tool table with required args + `serverId` marks (drift-tested against `list_tools`) |
| [docs/protocol-compatibility.md](docs/protocol-compatibility.md)     | Why app/daemon versions drift, protocol vs feature contract, capability gating, COMPAT tagging                                 |
| [docs/connected-hosts.md](docs/connected-hosts.md)                   | Daemon-owned host registrations, routed SDK scopes, identity and authority boundaries                                          |
| [docs/permissions.md](docs/permissions.md)                           | Semantic daemon permissions, principals, credentials, pairing invitations, and Hub authority                                   |
| [docs/hub.md](docs/hub.md) | Hub relationship design contract (not ported yet); local slices: workspace title, typed service principals |
| [docs/timeline-sync.md](docs/timeline-sync.md)                       | Owned agent history, rewind retirements, live stream vs authoritative fetch, paged catch-up, client replica                    |
| [docs/file-observation.md](docs/file-observation.md)                 | Recursive watcher ownership, Linux constraints, teardown invariants, and Parcel comparison                                     |
| [docs/testing.md](docs/testing.md)                                   | TDD workflow, determinism, real dependencies over mocks, test organization                                                     |
| [docs/qa.md](docs/qa.md)                                             | QA evidence bar per surface: library, CLI, daemon, MCP                                      |
| [SECURITY.md](SECURITY.md)                                           | Relay threat model, E2E encryption, DNS rebinding, agent auth                                                                  |

### Writing docs

- **Integrate, don't append.** Find the doc that owns the subject and rewrite the part that is now wrong. The standard failure is finishing a task and adding a paragraph to the bottom of the closest-looking doc; ten tasks later the doc is a pile of paragraphs in discovery order. `docs/custom-providers.md` is what that looks like.
- **Don't document logic.** Prose that restates code drifts from the code and loses. Write down what the code can't tell you: why something is shaped the way it is, the gotcha that cost an afternoon, conventions nothing enforces, constraints that span packages or versions. If a reader could get it in two minutes by opening the file, cut it.
- **One fact, one doc.** Every other mention is a link. If you are about to write the same paragraph in two docs, one of them is a link.
- **One subject per doc.** If the subject doesn't fit in a sentence, split the doc. A section per provider, vendor, or platform is a table plus one worked example.
- **Delete.** Obsolete sections go. Prefer a `crates/agents-core/src/orchestrator.rs:120` reference over a pasted block.
- **New doc?** Add a row to the table above and link it from the docs that should send readers there.
- Code-level facts belong in comments next to the code, not here.

### Doc voice

Plain and short. Second person. State the rule, then the reason when the reason isn't obvious. Match the doc you're editing.

Do not:

- Write a sentence to land a point. "It's not X, it's Y", "That's not a Z, that's a W", and every other setup-and-punchline shape.
- Add a clause that only asserts importance: "and that matters", "which is what keeps it working", "this is critical".
- Use "honest", "robust", "seamless", "powerful", "simply", "just", "delightful".
- Restate something you already said, in different words, for emphasis.
- Hedge with "generally", "typically", or "you may want to" when the answer is "do this".
- Clear your throat: "It's worth noting that", "In order to", "This section covers".

## Quick start

```bash
cargo build --workspace              # Build all Rust crates
cargo test --workspace               # Run all Rust tests (incl. kernel contract tests)
cargo test -p agents-core            # Tests for one crate only
cargo fmt -p agents-core -p agents-providers -p agents-cli -p agents-store -p agents-daemon -p agents-mcp -p agents-plugins -p agents-host-link -p agents-activity -p agents-agent-model -p agents-checkout -p agents-cli-format -p agents-collection -p agents-compat -p agents-config -p agents-forge -p agents-frame -p agents-fs -p agents-highlight -p agents-host -p agents-hub -p agents-identity -p agents-js -p agents-media -p agents-provider-model -p agents-schedule -p agents-session -p agents-tasks -p agents-terminal -p agents-text -p agents-tools -p agents-workspace -p agents-git -p agents-plugin-contract -p agents-timeline   # Scoped fmt; do not reformat crates/agents-protocol in a move/layout change
cargo clean            # Clean target/ regularly; never commit target/ (check `git status` before push)
./target/debug/agents ls              # List agents
./target/debug/agents daemon start    # Start the WebSocket daemon (port 6767)
./target/debug/agents-mcp             # MCP server on stdio
```

State lives in `~/.agents-core` by default (`--home` / `$AGENTS_CORE_HOME` to override). Auth is required by default: same-user clients use the per-run `local-credential` file (0600) in the core home; remote clients use a paired credential or the daemon password (`AGENTS_CORE_PASSWORD` env, legacy `PASEO_PASSWORD` alias; persisted passwords are bcrypt-hashed, env-supplied ones are not persisted). The daemon binds `127.0.0.1:6767` by default; non-loopback binds fail closed unless a password or a live paired credential exists, and direct WebSocket is plaintext — prefer loopback or a tunnel/relay. `--unsafe-disable-auth` is loopback-only. Pair/revoke with `agents daemon pair|principals|revoke`.

See [PORTING.md](PORTING.md) for the port layout and behaviour deltas and [docs/development.md](docs/development.md) for setup and debugging.

## Release branches

Merge normal PRs into `main`. Each release builds from `origin/main` or a release tag.

## Critical rules

- **NEVER restart the main agents daemon on port 6767 without permission** — it manages all running agents. If you're an agent, restarting it kills your own process.
- **NEVER assume a timeout means the service needs restarting** — timeouts can be transient.
- **NEVER add auth checks to tests** — agent providers handle their own auth.
- **Never re-run a test suite that another agent already ran and reported green** — trust the result. For full suite verification, push to CI and check GitHub Actions instead.
- Add tests to existing suites and reuse their CI jobs instead of creating feature-specific ones.
- **Run `cargo fmt` (scoped to the crates you touched) and `cargo test --workspace` before committing.** Do not manually fix formatting — let the formatter handle it. Clean `target/` regularly (`cargo clean` after build/test cycles and before push); never commit `target/` or any build output — check `git status` before every push. All Rust crates live in root `crates/` (MIGRATION_POLICY.md); do not recreate a separate `rust/` folder.
- **The protocol stays backward-compatible. Features don't have to.** Read [docs/protocol-compatibility.md](docs/protocol-compatibility.md) before touching the wire protocol. The short version:
  - **Protocol contract (always):** an old client parses messages from a new daemon, and a new daemon parses messages from an old client. New fields are optional; never narrow, never remove, never require. Wire schemas stay pure — no `.transform()`, `.catch()`, or `.preprocess()`.
  - **Feature contract (per-feature):** gate the capability once on `server_info.features.*`, then run the feature or tell the user to update the host. No fallback paths, no defensive branches.
  - **Every shim is tagged.** `// COMPAT(name): added in vX, remove after <date>` at the site that has to be deleted. `rg "COMPAT\("` is the cleanup backlog; untagged back-compat is permanent by accident.
  - **New RPCs use dotted namespaces with direction suffixes.** Follow [docs/rpc-namespacing.md](docs/rpc-namespacing.md): `domain.provider.operation.request` pairs with `domain.provider.operation.response`. Existing flat RPC names will migrate over time; don't add new ones.

## No UI in this repo

There is no app, desktop, web, or mobile UI here — the Expo/Electron/website
code was deleted (see PORTING.md). Do not add UI code, platform gates,
or DOM/native APIs to this repo. UI consumers live in their own repos and
talk to this core over the WebSocket daemon or MCP server.

## Debugging

The daemon logs to stderr. Agent state lives in the core home
(`~/.agents-core` by default): records at
`agents/<sanitized-cwd>/<id>.json`, timelines in `agents-core.db` (SQLite;
`timeline/<id>.jsonl` is legacy/fallback only).
`./target/debug/agents logs <agent-id>` prints one agent's timeline.
