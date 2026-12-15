# Plugins

A plugin is any executable. The daemon spawns the manifest `command`
argv directly — no shell, no Node — and speaks newline-delimited
JSON-RPC 2.0 over its stdio, the same framing as ACP and the MCP stdio
server. Write plugins in Python, Rust, Go, shell, or anything that can
read and write lines.

This is decision B from issue #2. The old TypeScript plugin API
(`index.server.ts`, the `@getpaseo/plugin` SDK, esbuild bundling) is
deliberately incompatible and is not supported. A TypeScript plugin
must be rewritten as a standalone process; the manifest id and the
directory-source config shape carry over.

Plugins are trusted local code running as the daemon user. The
permission model below limits what a plugin can ask the daemon to do;
it does not sandbox the process. Only install plugins you would run
yourself.

Runnable examples live in
[`plugin-examples/`](../plugin-examples/README.md): echo,
an annotated Python reference (reader thread, host calls from
tools and hooks, settings), webhook notify, auto-check,
git tools, usage quota, provider template, worktree manager,
and a POSIX sh plugin. Start from the reference example for a
real plugin.

## Install a directory source

Plugins are off until enabled. In `$AGENTS_CORE_HOME/config.json`:

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "echo-python": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/echo-python",
      "enabled": true,
      "permissions": ["workspace.read"]
    }
  }
}
```

`path` may be relative to the core home. `permissions` is the
operator grant; the effective grant is its intersection with the
manifest's requested permissions. Omitting `permissions` grants
everything the manifest requests. Restart the daemon to pick up config
changes. A plugin that fails to start never blocks the daemon, and it
does not vanish either: it stays in `plugin.list` / `agents plugin ls`
as a `failed` entry with `lastError`, and `plugin.logs` carries the
failure line.

A `git` source clones the plugin on start:

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "echo-python": {
      "source": "git",
      "url": "https://example.com/echo-python.git",
      "ref": "v1.2.0",
      "subdir": "plugins/echo-python",
      "enabled": true,
      "permissions": ["workspace.read"]
    }
  }
}
```

The checkout lives at `$AGENTS_CORE_HOME/plugin-installs/<id>`.
`ref` pins a branch, tag, or commit; omitting it tracks the remote
default branch, fetched and checked out on each start. `subdir`
names the plugin directory inside the repository. Git runs as argv
with terminal prompts disabled; URLs with embedded credentials are
rejected. An install whose origin URL no longer matches config, or
with local modifications, fails to start instead of being reset —
remove the install directory to reinstall. Registry sources are not
implemented; unknown `source` values are rejected at startup with a
log line.

Scaffold and validate without the daemon (neither needs
`pluginsEnabled` nor starts a plugin process):

```bash
agents plugin init ./my-plugin      # manifest + plugin.py + README
agents plugin validate ./my-plugin  # manifest check + config snippet
```

Check the setup without the daemon:

```bash
agents plugin ls
agents plugin call echo-python echo '{"hello":"world"}'
```

When a daemon holds the home,
`plugin ls|call|settings|usage|provider|worktree|logs|restart|stop`
route through that daemon's plugin manager — the CLI never spawns a
second copy of your plugins beside it, and an unreachable daemon is
a clear error, not a local fallback (usage reports collect the
`usage.list_reports` update stream). Without a daemon, `ls|call|settings`
start a local manager for the one command.

Without a daemon, `ls|call|settings|usage|provider|worktree`
start the configured plugins in a local manager inside the CLI
process. That manager serves `host.settings.get/set` but has no
daemon host, so `host.agent.list`, `host.daemon.info`, and
`host.notification.send` fail there with `-32601`; hooks only
fire under the daemon. `agents plugin logs|restart|stop|tunnel`
always talk to the running daemon.

## Manifest

`agents-plugin.json` in the plugin directory:

```json
{
  "id": "echo-python",
  "name": "Echo (Python)",
  "description": "What it does.",
  "command": ["python3", "plugin.py"],
  "permissions": ["workspace.read"],
  "env": { "MY_PLUGIN_MODE": "fast" }
}
```

- `id`: lowercase, starts with a letter, then letters/digits/dashes,
  at most 64 chars.
- `command`: argv array, spawned directly, at most 64 entries of at
  most 4 KiB each. A program containing `/` resolves relative to the
  plugin directory; a bare name uses `PATH`. Arguments are never
  shell-interpolated.
- `permissions`: subset of the daemon permissions in
  [permissions.md](permissions.md). Unknown names fail validation.
- `env`: extra environment, at most 64 entries; keys match
  `[A-Za-z_][A-Za-z0-9_]*` (at most 128 chars, no
  case-insensitive duplicates), values at most 8 KiB each and
  64 KiB in total. Denied keys fail validation, case-insensitively:
  - secret-bearing names, matched per `_`-separated token
    (`API_KEY`, `DB_PASS`, `CLIENT_SECRET`, `OAUTH2_CALLBACK`;
    `MONKEY`, `TOKENIZER`, and `AUTHOR_NAME` pass) — put secrets
    in settings, not the manifest;
  - the host-reserved `AGENTS_` and `PASEO_` prefixes;
  - host-environment overrides: `PATH`, `HOME`, `TMPDIR` and kin,
    plus `XDG_*`;
  - loader, interpreter, shell, and TLS-trust redirection:
    `LD_*`, `DYLD_*`, `NODE_OPTIONS`, `PYTHONPATH`, `BASH_ENV`,
    `SSL_CERT_FILE`, and similar (benign flags such as
    `PYTHONUNBUFFERED`, `NODE_ENV`, and `RUST_LOG` pass);
  - `GIT_*` and forge-CLI redirection (`GH_HOST`, `GH_CONFIG_DIR`).
  The daemon also strips its own secrets (`AGENTS_CORE_PASSWORD`,
  tokens) from the child environment and sets `AGENTS_PLUGIN_ID`,
  `AGENTS_PLUGIN_DIRECTORY`, and `AGENTS_CORE_HOME`.
- `icon`, `media`, `requirements`, `build` keep their old validation
  rules; `build` is not executed by this runtime.

## Protocol

One JSON-RPC 2.0 message per line on stdin/stdout. Log to stderr; the
daemon keeps the last 200 stderr lines per plugin (`plugin.logs`).
Malformed stdout lines are counted, logged, and ignored.

Host → plugin:

| Method | Params | Result |
| --- | --- | --- |
| `initialize` | `protocolVersion`, `pluginId`, `pluginDirectory`, `capabilities`, `permissions` (granted), `settings` | see below |
| `plugin.tool.call` | `name`, `arguments` | tool result, any JSON |
| `plugin.hook.invoke` | `name`, `payload` | any JSON |
| `plugin.usage.check` | `sourceId` | one settled usage report object |
| `plugin.tunnel.status` | `providerId` | one settled status object |
| `plugin.tunnel.open` | `providerId`, `exposureId`, `target` | one settled exposure object |
| `plugin.tunnel.close` | `providerId`, `exposureId` | one settled object |
| `plugin.worktree.create` | `request` | one settled object |
| `plugin.worktree.remove` | `request` | one settled object |
| `plugin.worktree.restore` | `request` | one settled object |
| `plugin.provider.status` | `providerId` | one settled status object |
| `plugin.provider.catalog` | `providerId` | one settled catalog object |
| `plugin.provider.session.run` | `providerId`, `sessionId`, `request` | one settled session object |
| `plugin.ping` | `{}` | any JSON |
| `shutdown` (notification) | `{}` | exit; process group killed after 2s |

`initialize` result:

```json
{
  "protocolVersion": 1,
  "capabilities": ["tools", "hooks"],
  "tools": [{
    "name": "echo",
    "description": "Return the arguments unchanged.",
    "inputSchema": { "type": "object" },
    "requiredPermissions": ["workspace.read"]
  }],
  "hooks": ["agent.state"]
}
```

A `protocolVersion` above the host's fails startup. Declarations
are parsed strictly: an absent collection means none, but a
present-but-invalid one fails startup — nothing is dropped,
defaulted, deduplicated, or truncated. That covers
`capabilities`, `tools`, `hooks`, `usageSources`,
`tunnelProviders`, `providers`, and `worktreeManager` (whose
`null` stays the explicit "none"):

- Collections must be arrays of objects (name lists for
  `capabilities`/`hooks`); unknown fields on a declaration
  object and explicit `null` field values fail — omit optional
  fields instead.
- Caps: 128 tools, 64 hooks, 64 capabilities, 32 usage sources,
  32 tunnel providers, 32 providers, 1 MiB total serialized
  declarations, 64 KiB per tool `inputSchema`.
- Tool names, hook names, capabilities, and contribution ids
  are unique within their collection, 1–128 chars of
  `[A-Za-z0-9._-]` starting alphanumeric. `description` and
  `label`/`name` display text cap at 1024 chars (labels must
  not be empty). `docsUrl` must be an `https` URL with a host,
  no embedded credentials, at most 2048 chars.
- Every `requiredPermissions` entry must be a known daemon
  permission, listed once, and a subset of the permissions the
  manifest requested. The operator grant may still attenuate
  below the manifest; calls then fail per the checks below.

A plugin may also contribute usage sources in the `initialize`
result: `"usageSources": [{"id": "quota", "name": "Quota",
"requiredPermissions": ["daemon.read"]}]`. Checking a source
sends `plugin.usage.check` with `{sourceId}`; the plugin returns one
settled report object (any JSON object, e.g. `usedPercent`,
`resetsAt`), and the host stamps `pluginId`/`sourceId` on it. The
calling session and the plugin grant must both hold the source's
`requiredPermissions`. Daemon RPCs: `plugin.usage.check.request`
(`daemon.read`, one report) and `usage.list_reports.request`
(`daemon.read`, one `usage.list_reports.update` per settled report
across all plugins, then a terminal response; a failing
source yields an error entry and does not stop the others).
Listing respawns a crashed/failed plugin for its last-known
sources — authorization against those declarations runs first,
so an unauthorized caller triggers no spawn — and skips a
stopped plugin instead of resurrecting it.

A plugin may also contribute tunnel providers in the
`initialize` result: `"tunnelProviders": [{"id": "edge",
"label": "Edge", "requiredPermissions": ["daemon.read"]}]`.
Status sends `plugin.tunnel.status` with `{providerId}`.
Opening sends `plugin.tunnel.open` with
`{providerId, exposureId, target}`,
where the host mints `exposureId` and validates `target` as
`{id, host, port}` (non-empty strings, port 1..=65535, optional
`label`/`slug` pass through and must be non-empty strings when
present; `agents plugin tunnel open --label/--slug` sets them);
the plugin returns one settled object, for example
`{status: "ready", url: "https://…"}` (see
`plugin-examples/tunnel-ssh` for a working provider).
Closing sends `plugin.tunnel.close` with
`{providerId, exposureId}`. Results must be objects; the host
stamps `pluginId`/`providerId` (and `exposureId` on open/close).
The calling session and the plugin grant must both hold the
provider's `requiredPermissions`. Daemon RPCs:
`plugin.tunnel.status.request` (`daemon.read`),
`plugin.tunnel.open.request` and `plugin.tunnel.close.request`
(`daemon.manage`, because an exposure publishes a local target).

A plugin may also contribute a worktree manager in the
`initialize` result: `"worktreeManager": {"hasRemove": true,
"hasRestore": false, "requiredPermissions":
["workspace.write"]}`. Create is always available; remove and
restore are explicit errors unless the matching capability was
advertised. Calls send `plugin.worktree.create` (or
`.remove` / `.restore`) with `{request}`, where `request`
follows the kernel create-input shape (`{cwd, action,
worktreeSlug?, refName?}`; remove/restore take `worktreeRoot`
or `cwd`). The host validates a non-empty path before calling
and stamps `pluginId` on the settled object result. Caller and
plugin grants must both hold `requiredPermissions`. Daemon
RPCs `plugin.worktree.create.request`,
`plugin.worktree.remove.request`, and
`plugin.worktree.restore.request` are `daemon.manage`.
Workspace creation routes through a manager on request:
`workspace.create.request` with `kind: "worktree"` and
`worktreeManagerPluginId` (plus optional `worktreeRequest`
object, or top-level `worktreeSlug`/`refName`) requires
`daemon.manage` on top of `workspace.write`, calls the
manager first, and creates the workspace record at the
settled `worktreeRoot`/`cwd`/`path` with that path as
`worktreeRoot` and the plugin id in workspace metadata. A
manager failure, or a result with no path, creates no
workspace. Without the field, workspace creation is the
plain record path.

A plugin may also contribute agent providers in the
`initialize` result: `"providers": [{"id": "acme", "label":
"Acme", "hasStatus": true, "hasCatalog": true, "hasSession": true,
"requiredPermissions": ["daemon.read"]}]`. Status sends
`plugin.provider.status` with `{providerId}`; catalog sends
`plugin.provider.catalog` and returns one settled object whose
`models`/`modes`, when present, are arrays of provider-owned
ids passed through unchanged. Calls are explicit errors unless
the matching `hasStatus`/`hasCatalog` capability was
advertised. The host stamps `pluginId`/`providerId`. Caller and
plugin grants must both hold `requiredPermissions`. Daemon
RPCs: `plugin.provider.status.request` and
`plugin.provider.catalog.request` (both `daemon.read`).

With `"hasSession": true` a provider also runs one settled
session: `plugin.provider.session.run` sends `{providerId,
sessionId, request}` where the host mints `sessionId` and
`request` is `{prompt, cwd?, model?, mode?}` (`prompt`
required, the rest non-empty strings when present). The plugin
returns one settled object, for example `{status: "completed",
text: "…"}`; `status`/`text`, when present, must be strings.
The host stamps `pluginId`/`providerId`/`sessionId`. Daemon RPC
`plugin.provider.session.run.request` is `daemon.manage` plus
the provider permissions. This is an operator surface: a session
run creates no agent record, and contributed providers do not
join the built-in provider registry or agent lifecycle.

Plugin → host requests (permission in parentheses):

| Method | Permission | Result |
| --- | --- | --- |
| `host.daemon.info` | `daemon.read` | `serverId`, `version`, `protocolVersion` |
| `host.agent.list` | `workspace.read` | `agents` (same shape as `agent.list`) |
| `host.notification.send` | `daemon.manage` | `{status, notificationId?, delivered?}` |
| `host.settings.get` | `daemon.read` | `{settings}` — the plugin's own settings object |
| `host.settings.set` | `daemon.manage` | `{settings}` — replaces the whole object |

`host.notification.send` takes `{title, body?, level?, dedupeKey?}`
(`level`: `info` | `warning` | `error`). The headless core has no OS
notification surface: dispatch fans a `plugin.notification` frame
out to admitted sessions holding `daemon.read` for UI consumers to
render. A repeated `dedupeKey` from the same plugin inside 60s
returns `status: "deduplicated"`; more than 30 sends per minute
returns `status: "rate_limited"`; otherwise `status: "sent"` with
the delivered session count.

An ungranted host method returns error `-32003`; an unknown method
returns `-32601`. Plugins may send `plugin.log` / `plugin.event`
notifications; they land in the plugin log buffer.

Settings are one JSON object per plugin, persisted at
`$AGENTS_CORE_HOME/plugin-settings/<plugin-id>.json` (atomic write,
mode 0600, 64 KiB cap). A plugin only ever reaches its own file.
The current settings arrive in the `initialize` params as
`settings`. An operator may seed initial settings with a
`settings` object in the plugin's `config.json` entry; the seed is
written once on first start, and a stored object is never
overwritten by config afterwards. Operators read/replace settings
over the daemon RPCs below; a replace takes effect on the plugin's
next `host.settings.get` and next initialize.

## Permissions

Checks, all attenuation-only:

1. The plugin's effective grant is manifest ∩ operator config.
2. A tool call requires the calling session to hold every
   `requiredPermissions` entry of the tool, and the plugin to have
   been granted them.
3. A plugin → host request requires the matching permission in the
   plugin's effective grant.
4. Lifecycle hook delivery requires `workspace.read` in the
   plugin's effective grant. Declaring hooks without that grant is
   allowed at startup, but the hooks are never invoked.

Daemon RPCs (feature flag `server_info.features.pluginRuntime`):

| RPC | Permission |
| --- | --- |
| `plugin.list.request` | `daemon.read` |
| `plugin.logs.request` | `daemon.read` |
| `plugin.tool.call.request` | `daemon.manage` + tool permissions |
| `plugin.restart.request` | `daemon.manage` |
| `plugin.settings.get.request` | `daemon.manage` |
| `plugin.settings.set.request` | `daemon.manage` |
| `plugin.usage.check.request` | `daemon.read` + source permissions |
| `usage.list_reports.request` | `daemon.read` + source permissions |
| `plugin.tunnel.status.request` | `daemon.read` + provider permissions |
| `plugin.tunnel.open.request` | `daemon.manage` + provider permissions |
| `plugin.tunnel.close.request` | `daemon.manage` + provider permissions |
| `plugin.worktree.create.request` | `daemon.manage` + manager permissions |
| `plugin.worktree.remove.request` | `daemon.manage` + manager permissions |
| `plugin.worktree.restore.request` | `daemon.manage` + manager permissions |
| `plugin.provider.status.request` | `daemon.read` + provider permissions |
| `plugin.provider.catalog.request` | `daemon.read` + provider permissions |
| `plugin.provider.session.run.request` | `daemon.manage` + provider permissions |

## Lifecycle

- `initialize` times out after 10s; tool/hook requests after 30s. A
  timeout fails that request; the process keeps running.
- If the process exits, pending requests fail and status becomes
  `crashed`. The next authorized tool/usage/tunnel/provider/
  worktree call respawns it (auto-restart), or call
  `plugin.restart.request`. Lifecycle transitions are serialized
  per plugin, so concurrent callers share one respawn and a
  duplicate start is refused; each spawn is a new generation, and
  output from a previous generation (for example a grandchild
  still holding the old stdout pipe) is dropped instead of
  resolving requests or calling host methods for its successor.
  Authorization is checked against the last-known declarations
  before a respawn, so an unauthorized or unknown-target call
  does not trigger one; the new generation's declarations are
  re-checked after initialize. Auto-restart is budgeted: at most
  5 respawns per minute, with backoff (200ms doubling to 5s)
  between later attempts, after which calls fail fast until the
  window passes or an explicit restart resets the budget.
  `restartCount` is reported in `plugin.list`.
- A failed start keeps its registration. Spawn, `initialize`, and
  settings-seed failures keep the validated manifest, so
  `plugin.restart.request` respawns the plugin. Source-resolution
  and manifest failures have no manifest to spawn from: restart
  returns the stored load error until the source/manifest is fixed
  and the daemon reloads the plugin. `plugin.logs` and
  `plugin.restart.request` answer for failed entries instead of
  reporting them not found.
- Daemon shutdown stops plugins in parallel and wins races with
  respawn/restart: nothing auto-restarts afterwards, and a restart
  issued during shutdown is refused (one issued after shutdown
  completes still works). Pending requests fail at
  once, the `shutdown` write is deadline-bounded, the leader gets
  a 2s grace, then its whole process group is killed — including
  grandchildren, and including when the leader exits on `shutdown`
  but left children behind. An oversize stdout line (over the
  100 MiB cap) group-kills the plugin the same way. Plugins run in
  their own process group so the kill cannot reach the daemon's.
- Hooks fire from core events, only for plugins holding the
  `workspace.read` grant. Payloads:

  | Hook | Payload |
  | --- | --- |
  | `agent.state` | `{agentId, status, title, cwd, workspaceId, provider, archived}` |
  | `agent.removed` | `{agentId}` (agent already gone) |
  | `agent.attention` | same enriched fields plus `reason` — `Finished`, `Error`, `Permission`, or `""` when attention is acknowledged |

  Enrichment is additive: `agentId` (and `reason`) keep their
  original meaning, `status` is the lowercase wire status
  (`initializing|idle|running|error|closed`), and fields are
  present only when a snapshot exists. There is still no diff
  (no from/to transition); diff against your own stored state,
  or enrich further through `host.agent.list`. Calling back
  into the host from a hook (or tool) while other host requests
  arrive needs a reader thread plus pending-id correlation —
  see `plugin-examples/reference-python`. Delivery is decoupled
  from client event fan-out: events queue on a bounded worker
  (64 jobs, `try_send`); a full queue drops the hook event and
  logs it rather than blocking fan-out. Plugins are invoked
  concurrently within one event, and one plugin's hook failure
  or slowness does not affect other plugins or client delivery.
- Plugin tools are operator-only: `plugin.tool.call.request`
  or `agents plugin call`. Agents do not call plugin tools.

## Not implemented yet

Registry install: no registry protocol or hosting is settled
in these docs, so no registry source is implemented; use a
directory or git source. Usage-source, tunnel-provider,
worktree-manager, and provider status/catalog/session-run
contributions landed (see above). These were TypeScript
SDK surfaces. Each needs its own design on top of this protocol; do
not fake them in a plugin.
