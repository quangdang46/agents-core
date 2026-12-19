# Glossary

Authoritative terminology for the core. Don't invent synonyms; use what's
here. UI labels belong to UI consumers and are not defined in this repo.

- **Project** — A stable, exact selected-root record. Its host-local
  `projectId` is an opaque `prj_<16 hex>` value. Its persisted `projectKey`
  is an opaque equivalence key that may group the logical project across
  hosts. A normalized Git remote is the current key producer, but consumers
  must not parse or rederive it. Git facts can update mutable kind and
  grouping metadata but never the ID, root, or default display name.
  Forbidden: "Repo", "Repository" as the product term.
- **Workspace** — One concrete `cwd` on one daemon, with git state; belongs
  to exactly one project. Its `id` is opaque workspace identity; its `cwd`
  is the filesystem directory. Don't confuse with **Branch** (one branch
  can back many workspaces via worktrees). Forbidden: "Folder", "Directory"
  as the product term.
- **Workspace kind** — `"directory" | "local_checkout" | "worktree"`. The
  git-derived, persisted property of a workspace, used across its lifetime
  (archive safety, grouping). Derived from the cwd's git reality, not
  stored from a user choice. Don't confuse with **Isolation** (the
  create-time intent).
- **Isolation** — Create-time choice for a new workspace: work in the
  project's own directory, cut a dedicated git worktree, or work in a git
  worktree already on disk. A transient setup input, not a workspace
  property. On the wire there is no `source` object: it is the
  `workspace.create.request` `kind` field (`"worktree" | "directory" |
  "localCheckout"`, absent meaning `localCheckout`; `local_checkout` is
  also accepted), with `worktreeSlug`/`action`/`refName` for a native
  worktree. The persisted result is the **Workspace kind** above.
- **Archive workspace** — Removes one workspace from active use and
  archives everything it owns. The daemon leaves ordinary directories
  intact and removes a core-owned worktree only when no active workspace
  still references it.
- **Agent** / **Agent session** — One managed coding-agent conversation:
  a provider, a workspace, a timeline, and a lifecycle state
  (`initializing`, `idle`, `running`, `error`, `closed`). Forbidden:
  "Task", "Job", "Run" for the agent itself (a run is one turn).
- **Subagent** — An agent with a parent agent. agents-core subagents are full
  managed agents; provider-managed children are tracked inside the
  parent's timeline. See [agent-lifecycle.md](agent-lifecycle.md).
- **Daemon** — The local core server process (`crates/agents-daemon`);
  identified by `serverId`. Serves the WebSocket protocol on loopback by
  default.
- **Host** — A client-side connection profile pointing at a daemon. A
  consumer concept; the core itself is one daemon with one home.
- **Core home** — The state directory (`~/.agents-core` by default,
  `--home` / `$AGENTS_CORE_HOME`): `config.json`, agent records,
  registries, `schedules/`, `agents-core.db`. See [data-model.md](data-model.md).
- **Provider** — An adapter that runs one kind of coding agent behind the
  core's `AgentClient`/`AgentSession` traits (`crates/agents-providers`).
  Providers handle their own authentication.
- **Profile** — A named provider configuration that extends a built-in
  provider or ACP with its own command, environment, and models. See
  [custom-providers.md](custom-providers.md).
- **Model** — A provider-offered model id, selected per agent. The core
  passes it through; the provider owns the catalog.
- **Mode** — A provider-offered session mode (for example a permission or
  planning mode), selected per agent and owned by the provider.
- **Timeline** — One agent's ordered history: prompts, assistant text,
  tool calls, and system rows, stored in `agents-core.db`. See
  [timeline-sync.md](timeline-sync.md).
- **Steer** — Sending a message into a running turn instead of queueing
  it for the next one.
- **Fork** — Creating a new agent that continues from an existing agent's
  conversation at its current context (not a chosen earlier point:
  that is **rewind**, which cuts the source conversation back).
  Native provider fork only — a provider without one refuses
  typed (`fork_unsupported`), there is no handoff-seed fallback,
  a running source refuses until its turn settles, and the fork
  is not stamped as a subagent of the source.
- **Attachment** — A file or image supplied with a prompt.
  Not supported by this host today: a non-empty
  `images`/`attachments` field is refused with
  `attachments_unsupported` (no upload or storage).
- **Schedule** — A persisted cron-like trigger that starts or messages an
  agent. A **heartbeat** is a schedule that messages an existing agent.
- **Workspace script** — A named entry in the workspace's own
  `package.json` `scripts`, run on demand via `workspace.script.run`
  (CLI `workspace run-script`, MCP `run_script`) under a 120s bound;
  the core declares no setup/run/teardown lifecycle of its own. There
  is no supervised **Service** concept in this core: nothing starts,
  restarts, or health-checks a long-running workspace process (the
  `worktrees.servicePorts` config is only a port-allocation policy).
- **Forge** — A git hosting service integration (GitHub, GitLab, Gitea,
  Forgejo, Codeberg). The registry and the GitHub/GitLab/Gitea clients
  are ported. See [forge-providers.md](forge-providers.md).
- **Change request** — The forge-neutral term for a pull request (GitHub)
  or merge request (GitLab). **MR** is GitLab's abbreviation; prefer
  "change request" in forge-neutral code and docs.
- **Worktree** — A git worktree: an additional checkout of a repository
  on its own branch. One branch can back many workspaces via worktrees.
- **Branch off / Check out** — Create a new branch from a starting ref /
  switch a checkout to an existing branch or ref.
- **Repository / Remote** — Git terms, used only when talking about git
  itself. The product term for a selected root is **Project**.
- **Plugin** — An extension that contributes behavior through the
  any-language process plugin runtime (`crates/agents-plugins`, stdio
  JSON-RPC). See [plugins.md](plugins.md).
- **Hook** — A plugin lifecycle handler for one of the three
  daemon-emitted events — `agent.state`, `agent.removed`,
  `agent.attention` — declared by name in the plugin's
  `initialize` result. There is no `before`/`after` position and
  no wait/blocking choice: delivery is decoupled from client
  fan-out (bounded queue, drops rather than blocks), needs the
  `workspace.read` grant, and any other hook name fails plugin
  startup. See [plugins.md](plugins.md).
- **Usage source** / **Usage report** — A plugin-registered source of
  provider usage data, and one settled report from it. **Check usage**
  is the action that refreshes a report.
- **Relay** — The untrusted transport that carries a daemon session
  between a client and a daemon that cannot reach each other directly.
  Not ported yet; see [relay-endpoint-security.md](relay-endpoint-security.md).
- **Hub** — The hosted service a daemon can register with for remote
  access and organization-scoped authority. Not ported yet; see
  [hub.md](hub.md).
