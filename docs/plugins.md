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
an SSH tunnel provider, and a POSIX sh plugin. Start from the
reference example for a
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
manifest's requested permissions. **Omitting `permissions` grants
everything the manifest requests** — including permissions a future
manifest version adds. Pin the list (the `validate` snippet does)
unless grant-all is intended; `"permissions": []` grants nothing.
With the daemon running, run `agents plugin reload <id>` to pick
up config changes for one plugin (it re-reads config, manifest,
and grants, and can start a newly added entry), or restart the
daemon; reload needs the daemon, so without one the edited
config applies on the next daemon start. A plugin that fails to start never blocks the daemon, and it
does not vanish either: it stays in `plugin.list` / `agents plugin ls`
as a `failed` entry with `lastError`, and `plugin.logs` carries the
failure line. At daemon start, configured plugins start
concurrently (bounded) while the daemon already accepts
connections and stays responsive to shutdown; a connection's
RPC dispatch waits until startup settles, so `plugin.list`
never transiently omits a configured plugin that is still
starting. Shutdown during startup aborts the pending starts
instead of waiting out a slow source resolution.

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
Resolution runs on every start (daemon start, or a local-manager CLI
command): a missing checkout is cloned, an existing one is fetched
(`fetch --tags --prune origin`), then the target is checked out
detached. `ref` pins a branch, tag, or commit; a name that is both a
branch and a tag resolves to the branch (`origin/<ref>` is tried
first), and only a name with no remote branch falls through to the
tag/commit. Omitting `ref` tracks the remote default branch
(`origin/HEAD`). A `ref` may contain only letters, digits, `.`, `_`,
`-`, and `/`, must not be empty, start with `-`, or contain `..`.
`subdir` names the plugin directory inside the repository (relative,
no `..`).

Accepted URLs: `https://`, `ssh://`, and `file://`, scp-like
`user@host:path`, and local paths (`/…`, `./…`, `../…`).
`http://` and `git://` are plaintext and unauthenticated, so they
are accepted only for loopback hosts (`localhost`, `127.0.0.0/8`,
`::1`) for local development; a remote plugin must arrive over an
authenticated transport, since its code runs as the daemon user. Embedded credentials are rejected in every scheme: any
userinfo in an http(s) URL, and a password in the userinfo of any
other scheme or scp-like form (`ssh://git@host` is fine,
`ssh://git:password@host` is not). Use the operator's git credential
helper or SSH keys instead. Git runs as argv with terminal prompts
disabled, each git command with a 300s timeout (per command, not per
resolution). An install whose origin URL no longer matches config, or
with local modifications, fails to start instead of being reset —
remove the install directory to reinstall. An existing checkout whose
local `.git/config` sets a redirect or execute-on-fetch/checkout key
(`url.*.insteadOf`, `core.sshCommand`, `credential.*.helper`,
`filter.*.clean`/`smudge`/`process`, `merge.*.driver`,
`diff.*.textconv`/`command`, `include.path`, and kin) is refused
before any fetch or checkout runs it; your global git config is not
inspected. The same refusal covers fetch-shape and partial-clone
keys — `remote.*.mirror`/`prune`/`tagOpt`,
`submodule.*.fetchRecurseSubmodules`, `extensions.partialClone`,
`remote.*.promisor`/`partialCloneFilter`, and the http/https
transport keys (`proxySSL*`, `sslCRLFile`, `pinnedPubkey`, bare and
per-URL) — and a `remote.*.fetch` refspec other than the canonical
one a plain clone writes (`+refs/heads/*:refs/remotes/<name>/*`),
which is the one value an existing checkout may keep. Git error
output in start failures is credential-redacted and length-bounded. Registry sources are not implemented; unknown
`source` values are rejected at startup with a log line.

Scaffold and validate without the daemon (neither needs
`pluginsEnabled` nor starts a plugin process):

```bash
agents plugin init ./my-plugin                 # manifest + plugin.py + README
agents plugin init ./my-plugin --id my-id      # id defaults to the directory name
agents plugin init ./my-plugin --force         # overwrite the three scaffold files
agents plugin validate ./my-plugin             # manifest check + config snippet
agents plugin ls
agents plugin call echo-python echo '{"hello":"world"}'
```

`init` refuses to overwrite any of its three scaffold files
(`agents-plugin.json`, `plugin.py`, `README.md`) unless `--force`;
`--force` overwrites those three and leaves other files alone. The
scaffold is a starting point with one echo tool and one hook; it has
no `plugin.ping` handler, because the host never sends one (below).

`validate` is a static check, not proof the plugin starts. It parses
the manifest (1 MiB cap, below), requires a non-empty `command`,
checks that a `/`-containing program exists in the directory and is
executable, that relative script arguments exist, and warns about a
legacy manifest name, both manifest names present, unknown top-level
keys, and missing icon/media assets. It does not spawn the plugin,
run `initialize`, check that a bare program name resolves on `PATH`,
check interpreter dependencies, validate the declarations the plugin
would return, or compare the manifest id against your config entry.
A green validate plus a failing start is normal; `plugin.logs`
carries the start failure.

Routing follows the classes in [cli.md](cli.md): when a daemon
holds the home, plugin commands route through that daemon's
plugin manager — the CLI never spawns a second copy of your
plugins beside it, and an unreachable daemon is a clear error,
not a local fallback (usage reports collect the
`usage.list_reports` update stream). Without a daemon, the
commands cli.md marks daemon-if-it-holds-home start the
configured plugins in a local manager inside the CLI process.
That manager serves `host.settings.get/set` but has no daemon
host, so `host.agent.list`, `host.daemon.info`, and
`host.notification.send` fail there with `-32601`; hooks only
fire under the daemon. Commands cli.md marks daemon-required
(including reload) always talk to the running daemon and fail
without one.

## Manifest

`agents-plugin.json` in the plugin directory. The legacy name
`paseo-plugin.json` is still accepted when the new name is absent;
when both exist the new name wins and the legacy file is ignored
(`validate` warns). The manifest file is read with a 1 MiB cap.
Unknown top-level keys are ignored (`validate` warns about them);
unknown keys inside `requirements` are rejected, because that object
is strict. Duplicate `permissions` entries are deduplicated silently;
duplicate `env` keys differing only by case are rejected.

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
  case-insensitive duplicates), values at most 8 KiB each, and keys
  plus values together at most 64 KiB. Denied keys fail validation, case-insensitively:
  - secret-bearing names, matched per `_`-separated token
    (`API_KEY`, `DB_PASS`, `CLIENT_SECRET`, `OAUTH2_CALLBACK`;
    `MONKEY`, `TOKENIZER`, and `AUTHOR_NAME` pass) — put secrets
    in settings, not the manifest;
  - the host-reserved `AGENTS_` and `PASEO_` prefixes;
  - host-environment overrides: `PATH`, `HOME`, `TMPDIR` and kin,
    plus `XDG_*`;
  - loader, interpreter, shell, and TLS-trust redirection:
    `LD_*`, `DYLD_*`, `NODE_OPTIONS`, `PYTHONPATH`, `BASH_ENV`,
    `LUA_INIT`/`LUA_INIT_*`, `SSL_CERT_FILE`, `OPENSSL_ENGINES`,
    `GCONV_PATH`, and similar (benign flags such as
    `PYTHONUNBUFFERED`, `NODE_ENV`, and `RUST_LOG` pass);
  - `GIT_*` and forge-CLI redirection (`GH_HOST`, `GH_CONFIG_DIR`);
  - proxy egress (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`,
    `FTP_PROXY`, `NO_PROXY`), credential-agent and tool
    config/home redirection (`SSH_AUTH_SOCK`, `DOCKER_HOST`,
    `KUBECONFIG`, `GNUPGHOME`, `AWS_CONFIG_FILE`), and helper
    programs other tools execute (`BROWSER`, `EDITOR`,
    `LESSOPEN`).
  The child environment is built from scratch (`env_clear`), not
  inherited: only `PATH` (sanitized to absolute entries), `HOME`,
  `LANG`, `LC_ALL`, `TMPDIR`, and `USER` pass through from the
  daemon's environment, and only when set there. Manifest `env` is
  applied next (it may set `LANG`/`LC_ALL`; the other allowlisted
  names are denied keys above), then the host sets
  `AGENTS_PLUGIN_ID` and `AGENTS_PLUGIN_DIRECTORY`, and
  `AGENTS_CORE_HOME` when the manager has a core home (the daemon and
  local-manager CLI do; an embedder without a home does not). Daemon
  secrets never reach the child because nothing else is inherited.
- `requirements`: strict object (`agents-core`, legacy alias `paseo`,
  `app`); values are trimmed, non-empty, at most 256 bytes, unknown
  keys rejected. The declared ranges are not enforced against this
  build's version.
- `icon`, `media`, `build` keep their old validation rules; `build`
  is not executed by this runtime.

## Protocol

One JSON-RPC 2.0 message per line on stdin/stdout. Log to stderr.
The per-plugin log buffer (`plugin.logs`) is shared by stderr lines,
`plugin.log`/`plugin.event` notifications, malformed-line notes, and
host lifecycle lines, and is capped three ways: the last 200 lines,
64 KiB per line (longer lines are truncated; an over-long stderr
line becomes a truncation marker), and 4 MiB total, oldest dropped
first. Malformed stdout lines (blank lines included) are counted,
logged, and ignored. Plugin-originated log lines — stderr,
blank/malformed stdout, `plugin.log`/`plugin.event` — share the
host-callback token bucket (burst 20, refill 10/second, below):
past the burst they are suppressed and coalesced into a count the
next admitted line carries, so a stderr or blank-line flood
cannot churn the buffer or the reader. Host lifecycle lines are
never suppressed.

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
| `shutdown` (notification) | `{}` | exit; process group killed after 2s |

`plugin.ping` is reserved and is not sent by the host today. The
shipped examples and the `init` scaffold have no handler for it,
so it answers `-32601` like any unknown method. A handler for it
in an existing plugin is harmless dead code; it is not a health
check, and no liveness signal should be built on it.

Every settled contribution result is capped at 1 MiB serialized,
host stamps (`pluginId`, `sourceId`, `providerId`, `exposureId`,
`sessionId`) included: tool, hook, usage report, tunnel
status/open/close, worktree create/remove/restore, and provider
status/catalog/session results past the cap fail with `-32000`
and are not returned to the caller. Before that check runs, the
response clone handed to the requesting surface is charged its
retained size against the shared parse budget, so pending
requests cannot accumulate uncharged oversize results; a clone
that does not fit fails the request with `-32000` and is never
made. Hook results retained by a
direct dispatch also share a 4 MiB aggregate retained-size
budget (charged per result as invocations complete, in
completion order, node-dense results charged by retained size
rather than serialized length): a result that no longer fits
fails with `-32000` in its slot instead of growing the
dispatch past the budget. Queued lifecycle delivery retains no
hook results, so that budget never drops a delivery.

`initialize` result:

```json
{
  "protocolVersion": 1,
  "capabilities": ["tools", "hooks"],
  "tools": [{
    "name": "send-message",
    "description": "Send a message.",
    "inputSchema": {
      "type": "object",
      "properties": { "message": { "type": "string" } },
      "required": ["message"],
      "additionalProperties": false
    },
    "requiredPermissions": ["workspace.read"]
  }],
  "hooks": ["agent.state"]
}
```

`protocolVersion` is required and must be exactly the integer `1`.
A missing field, a wrong-typed value (`"1"`, `1.0`, `null`, negative),
and an unsupported integer (`0`, `2`, …) fail startup with distinct
messages, so malformed results and version skew read differently. Declarations
are parsed strictly: an absent collection means none, but a
present-but-invalid one fails startup — nothing is dropped,
defaulted, deduplicated, or truncated. That covers
`capabilities`, `tools`, `hooks`, `usageSources`,
`tunnelProviders`, `providers`, and `worktreeManager` (whose
`null` stays the explicit "none"). Unknown top-level keys
fail startup too, so a typo'd collection name (`toolz`)
cannot silently declare nothing. The only top-level keys
are `protocolVersion` and the seven declaration fields:

- Collections must be arrays of objects (name lists for
  `capabilities`/`hooks`); unknown fields on a declaration
  object and explicit `null` field values fail — omit optional
  fields instead.
- Caps: 128 tools, 64 hooks, 64 capabilities, 32 usage sources,
  32 tunnel providers, 32 providers, 1 MiB total serialized
  declarations, 64 KiB per tool `inputSchema`.
- Hook names must be ones the daemon emits: `agent.state`,
  `agent.removed`, `agent.attention` (payloads under
  Lifecycle). Any other name, such as `agent.created`,
  fails startup instead of registering a hook that never
  fires.
- `capabilities` names must be known — `tools`, `hooks`,
  `usage`, `tunnel`, `worktree`, `provider`, one per
  declaration collection (`usageSources`, `tunnelProviders`,
  `worktreeManager`, `providers` for the last four) — and
  the declared set must exactly match the non-empty
  collections. A capability with no collection behind it, a
  collection with no capability naming it, and an unknown
  capability all fail startup. Absent `capabilities` is the
  empty set, so a plugin declaring anything must name it;
  empty collections need no capability.
- A tool `inputSchema`, when present, must be a JSON object
  with `"type": "object"`: tool arguments are an object, and
  consumers (MCP clients) require an object schema. A
  string/array schema, a missing `type`, or another `type`
  fails startup; omit `inputSchema` for an undeclared schema.
  The host enforces a minimal subset at call time, before
  the call reaches the plugin: every `required` key must be
  present, unknown argument keys are rejected when
  `additionalProperties` is `false`, and top-level
  `properties` `type`s are checked (`string`, `integer`,
  `number`, `boolean`, `object`, `array`, `null`, or an
  array of those). A rejection is `-32602` naming the tool
  and the argument. The enforced keywords must be
  well-formed at startup — `required` an array of unique
  non-empty strings, `properties` an object of schema
  objects with known `type`s, `additionalProperties` a
  boolean, and no `required` key that
  `additionalProperties: false` would forbid — or startup
  fails instead of the keyword being silently unenforced.
  Other JSON Schema keywords are not host-enforced; richer
  validation stays the plugin's job. Tool arguments are capped
  at 256 KiB serialized (`-32602` past it, before any respawn)
  and the tool result at 1 MiB serialized (`-32000` past it; the
  result is not returned). A tool with no schema
  accepts any argument object within the cap. The shipped
  examples declare `additionalProperties: false` and reject unknown argument
  keys plugin-side too, except the echo tools, whose
  arguments are the payload returned unchanged.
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
Listing checks sources with bounded concurrency (8 at a
time) under one 60s total deadline; a source still
unfinished at the deadline yields a deadline error entry
in its ordered slot. A source whose report is over the
1 MiB result cap is likewise an error entry and does not
stop the others. Retained reports also share a 4 MiB
aggregate retained-size budget (charged per report as
checks complete, in completion order): a report that no
longer fits becomes an error entry in its slot instead
of growing the listing past the budget, so a listing
never accumulates one near-cap report per source across
every plugin. Listing respawns a crashed/failed
plugin for its last-known sources — authorization against those declarations runs first,
so an unauthorized caller triggers no spawn — and skips a
stopped plugin instead of resurrecting it.

A plugin may also contribute tunnel providers in the
`initialize` result: `"tunnelProviders": [{"id": "edge",
"label": "Edge", "requiredPermissions": ["daemon.read"]}]`.
Status sends `plugin.tunnel.status` with `{providerId}`.
Opening sends `plugin.tunnel.open` with
`{providerId, exposureId, target}`,
where the host mints `exposureId` and validates `target` as
`{id, host, port}` (non-empty bounded strings — `id` 256 bytes,
`host` a hostname/IP literal of at most 253 bytes, port
1..=65535, optional `label`/`slug` bounded non-empty strings
when present; `agents plugin tunnel open --label/--slug` sets
them). No other target fields pass through: an extra field is
`invalid_request`, never forwarded to the plugin;
the plugin returns one settled object, for example
`{status: "ready", url: "https://…"}` (see
`plugin-examples/tunnel-ssh` for a working provider).
Closing sends `plugin.tunnel.close` with
`{providerId, exposureId}`. Results must be objects; the host
stamps `pluginId`/`providerId` (and `exposureId` on open/close).
At most 64 exposures may be open across all plugins; an opening
exposure reserves its slot before the plugin is asked and
releases it if the open fails or the caller cancels it. An
open whose settled result is over the 1 MiB cap fails the
same way: the exposure is not handed out and the host sends
the plugin a detached close for it. A close whose result is
over the cap also fails, but the exposure still settles as
closed — the plugin did close it. Stopping, restarting, or
reloading a plugin (and daemon shutdown) forgets its
exposures: ids from the previous generation are no longer
closable.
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
workspace. A top-level `cwd`/`worktreeSlug`/`refName` conflicting with
the nested `worktreeRequest` value, or a blank slug/ref in
either place, is `invalid_request` (equal duplicates pass).
Validation runs before side effects: the fields,
a supplied `projectId` (which must exist), and the manager
itself are checked before any project is find-or-created or
worktree cut, so a refused creation leaves neither behind;
if the record write still fails after the manager settled,
the host best-effort removes the worktree (`hasRemove`
managers) and reports a failed rollback. Without the field,
workspace creation is the plain record path.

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
text: "…"}`; `status`/`text`, when present, must be strings. The
session request is capped at 256 KiB serialized (`-32602` past it,
before any respawn) and the settled result at 1 MiB serialized
(`-32000` past it; the result is not returned).
The host stamps `pluginId`/`providerId`/`sessionId`. Daemon RPC
`plugin.provider.session.run.request` is `daemon.manage` plus
the provider permissions. This is an operator surface: a session
run creates no agent record, and contributed providers do not
join the built-in provider registry or agent lifecycle.

Plugin → host requests (permission in parentheses):

| Method | Permission | Result |
| --- | --- | --- |
| `host.daemon.info` | `daemon.read` | `serverId`, `version`, `protocolVersion` |
| `host.agent.list` | `workspace.read` | `agents` (same shape as `agent.list`); params `{includeArchived?: boolean}` (default `false`; a present non-boolean is `-32602`; background agents are never included; the serialized response is capped at a 64 MiB byte budget — rows are charged as they are built and the listing stops at the bound with a `-32000` `resource_limit` error, never a partial list) |
| `host.notification.send` | `daemon.manage` | `{status, notificationId?, delivered?}` |
| `host.settings.get` | `daemon.read` | `{settings}` — the plugin's own settings object |
| `host.settings.set` | `daemon.manage` | `{settings}` — replaces the whole object |

`host.notification.send` takes `{title, body?, level?, dedupeKey?}`
(`level`: `info` | `warning` | `error`; `title` at most 256 bytes,
`body` at most 4096 bytes, `dedupeKey` at most 256 bytes — oversized
fields are `-32602`). The optional fields default only when absent
or `null` (`body: ""`, `level: "info"`, no dedupe); a present
wrong-typed value is `-32602`, never a silent default. The headless
core has no OS notification surface: dispatch fans a
`plugin.notification` frame out to admitted sessions holding
`daemon.read` for UI consumers to render. A repeated `dedupeKey`
from the same plugin inside 60s returns `status: "deduplicated"`;
more than 30 sends per minute returns `status: "rate_limited"`;
otherwise `status: "sent"` with the delivered session count. The
send commits against the issuing plugin generation: if that
generation stops, crashes, or is replaced while dispatch is
queued, the call fails without consuming the dedupe key or a rate
slot and nothing is fanned out, so a successor generation can
re-send the same notification.

An ungranted host method returns error `-32003`; an unknown method
returns `-32601`. Host callbacks are rate-limited per plugin
(token bucket: burst 20, refill 10/second, not reset by respawn
or reload); excess callbacks return `-32000` with a
`rate_limited` message and never reach the host, so a callback
flood cannot queue ahead of the plugin's own tool responses.
In-flight host-callback tasks are also capped (32 per plugin);
the bucket is charged in the stdout reader before any task
spawns, and excess replies are written with a short bound —
dropped and counted if the plugin's stdin is wedged, rather
than stalling the reader behind it.
Plugins may send `plugin.log` / `plugin.event`
notifications; they land in the plugin log buffer.

Settings are one JSON object per plugin, persisted at
`$AGENTS_CORE_HOME/plugin-settings/<plugin-id>.json` (atomic write,
mode 0600). A plugin only ever reaches its own file. The write cap is
64 KiB of pretty-printed JSON, so whitespace counts: an object whose
compact form fits can still be refused. The read cap is the generic
4 MiB state-file cap, so a hand-edited file between 64 KiB and 4 MiB
reads back but cannot be rewritten through `host.settings.set` or the
operator RPC until it shrinks under the write cap. A corrupt,
non-object, or over-read-cap file surfaces the same way everywhere:
`initialize` fails the start (visible `failed` entry),
`host.settings.get` and the operator settings read error, and nothing
silently falls back to the config seed or `{}`. An operator settings
replace repairs the file without reading it; restart then initializes
with the repaired object.
The current settings arrive in the `initialize` params as
`settings`. An operator may seed initial settings with a
`settings` object in the plugin's `config.json` entry; the seed is
written once on first start, and a stored object is never
overwritten by config afterwards. Operators read/replace settings
over the daemon RPCs below; a replace takes effect on the plugin's
next `host.settings.get` and next initialize.

The host stores settings opaquely; key validation is the
plugin's job. The shipped examples that read settings
(auto-check, git-tools, provider-template, tunnel-ssh,
usage-quota, webhook-notify, worktree-git) fail closed on an
unknown settings key at use time (`-32602`, naming the key
and the known set), the same way they reject wrong-typed
values: a typo such as `allowedRoot` for `allowedRoots` must
not silently fall back to a default or an unrestricted
allowlist. Fix the object with `agents plugin settings set`;
the next call re-reads it. The exemptions are deliberate:
reference-python stores arbitrary keys (its `settings-set`
tool is the feature), and echo-python / notify-shell read no
settings at all.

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

Daemon RPCs (feature flag `server_info.features.pluginRuntime`).
The flag means this daemon implements the `plugin.*` RPC surface; it
is advertised whether or not `pluginsEnabled` is set and whether or
not any plugin is configured or running. With plugins disabled the
list is empty, not an error — check `plugin.list`, not the flag, for
what is actually running. The CLI gives the same shape without a
daemon: `plugin ls` / `plugin usage reports` are empty success
(exit `0`), and any command/RPC naming a plugin while
`pluginsEnabled: false` (or reloading a disabled entry) is the
typed `plugins_disabled` error (CLI exit `2`), never
`plugin_not_found` on one path and a config error on the other.

| RPC | Permission |
| --- | --- |
| `plugin.list.request` | `daemon.read` |
| `plugin.logs.request` | `daemon.read` |
| `plugin.tool.call.request` | `daemon.manage` + tool permissions |
| `plugin.restart.request` | `daemon.manage` |
| `plugin.reload.request` | `daemon.manage` |
| `plugin.stop.request` | `daemon.manage` |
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

- `initialize` times out after 10s; tool/hook, usage check,
  tunnel status/open/close, and provider status/catalog
  requests after 30s; provider session runs and
  worktree create/remove/restore after 540s (they settle when a
  turn or filesystem/git work does; with a respawn and both
  write stages the worst case is 590s, inside the CLI's 600s
  routed deadline below); each stdin write stage (lock, then
  write+flush) after 10s. A
  timeout fails that request; the process keeps running. On the
  daemon wire a plugin deadline is the typed `timeout` error code
  (never `plugin_error`), and the CLI exits `124` for it local and
  daemon-routed alike. A routed call that may respawn a crashed
  plugin and then issue a request can legitimately take up to 80s
  at these deadlines (initialize write+answer, then request
  write+answer), so the CLI's routed plugin response deadline is
  90s for those calls (600s for provider-session/worktree, 40s
  for list/logs/settings/stop) — shorter would report a CLI
  timeout, outcome unknown, while the daemon is still inside the
  plugin's budget.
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
  and `plugin.reload.request` reloads the plugin. `plugin.logs` and
  `plugin.restart.request` answer for failed entries instead of
  reporting them not found. Cancelling a start, restart, or reload
  while `initialize` is in flight group-kills that generation and
  settles the entry `failed` with the cancellation in `lastError`;
  no live uninitialized process is left behind, and restart can
  respawn it.
- Daemon shutdown stops plugins in parallel and wins races with
  respawn/restart/reload: nothing auto-restarts afterwards, and a
  restart or reload issued during shutdown is refused (one issued
  after shutdown completes still works). Cancelling the shutdown
  itself does not wedge the manager: a start or restart issued
  afterwards still works. A reload already in
  flight when shutdown begins aborts instead of registering or
  spawning a generation the shutdown never saw, so nothing is
  resurrected or left running unregistered. Pending requests fail at
  once, the `shutdown` write is deadline-bounded, the leader gets
  a 2s grace, then its whole process group is killed — including
  grandchildren, and including when the leader exits on `shutdown`
  but left children behind. An oversize stdout line (over the
  100 MiB cap) group-kills the plugin the same way, as does a
  stdout line whose estimated parse expansion does not fit the
  shared parse budget (see [rpc-index.md](rpc-index.md)) —
  pending requests fail instead of hanging on a dropped
  response. Plugins run in
  their own process group so the kill cannot reach the daemon's.
- Hooks fire from core events, only for plugins holding the
  `workspace.read` grant. Payloads:

  | Hook | Payload |
  | --- | --- |
  | `agent.state` | `{agentId, status, title, cwd, workspaceId, provider, archived}` (`title`/`workspaceId` may be `null`) |
  | `agent.removed` | `{agentId}` (agent already gone) |
  | `agent.attention` | same enriched fields plus `reason` — `Finished`, `Error`, `Permission`, or `""` when attention is acknowledged |

  Enrichment is additive: `agentId` (and `reason`) keep their
  original meaning, `status` is the lowercase wire status
  (`initializing|idle|running|error|closed`), and the enriched
  fields are present only when a snapshot exists. When they are
  present, `title` and `workspaceId` are nullable (`null` for an
  untitled agent or one with no workspace); `cwd`/`provider` are
  strings and `archived` is a boolean. There is still no diff
  (no from/to transition); diff against your own stored state,
  or enrich further through `host.agent.list`. Calling back
  into the host from a hook (or tool) while other host requests
  arrive needs a reader thread plus pending-id correlation —
  see `plugin-examples/reference-python`. Delivery is decoupled
  from client event fan-out: events queue on a bounded worker
  (64 jobs and 4 MiB of retained payload, `try_send`); a full
  queue drops the hook event rather than blocking fan-out.
  Each queued event is stamped with the current hook epoch,
  which advances whenever a plugin generation starts
  (start, restart, reload, auto-respawn) or shutdown begins;
  the worker drops a stale-stamped event instead of
  delivering it to a generation that did not exist when the
  event was queued, so an event queued before a restart
  never reaches the new generation. Drops (full queue, byte
  budget, stale epoch, no runtime, shutting down) are logged
  coalesced — the first and every 1000th, with the running
  total. Dispatch during or after
  daemon shutdown refuses instead of respawning the hook worker
  past the shutdown; it works again once a plugin next starts
  or restarts. Within one event at most 8 plugins are invoked
  at a time and the rest queue, so a hook may start after
  earlier plugins answer; one plugin's hook failure does not
  affect other plugins or client delivery.
- `plugin.reload.request` (`agents plugin reload <id>`,
  `daemon.manage`) reloads one plugin: the daemon re-reads
  config.json, refuses a missing/disabled entry, a typo'd
  entry, or `pluginsEnabled: false`, re-resolves the source
  (git fetch/checkout off the executor), re-reads the
  manifest, recomputes the grant, and replaces the
  registration preserving logs and restart count. A broken
  new manifest/source leaves the running generation alone
  and returns the error. After the resolve the daemon
  re-reads config.json again and requires the entry to be
  unchanged and still enabled: disabling the plugin,
  narrowing its grant, or changing its source/settings
  while a git resolve is in flight refuses the reload
  instead of spawning from the stale entry, so retry after
  editing config mid-reload. Resolves are capped (2 per
  session, 8 daemon-wide, `resource_limit` past either),
  and disconnecting or losing `daemon.manage` mid-resolve
  cancels the git work instead of leaving it detached or
  completing the replace under revoked authority.
  Concurrent reloads of one plugin
  serialize per plugin — the second replaces the first's
  registration — and the insert only ever replaces the exact
  registration the reload shut down, so a racing start or
  reload is never overwritten into an orphan process. A stop
  or restart queued behind a reload re-resolves the id onto
  the replacement registration instead of acting on the
  replaced one, so it stops or respawns the current plugin;
  if the registration keeps changing past a bounded number
  of re-resolutions it fails with a retry error instead.
  `plugin.restart.request` by
  contrast respawns the already-loaded manifest/grants,
  behind the same authority epoch: losing `daemon.manage`
  while a restart queues or its fresh generation
  initializes refuses it (`permission_denied`) — before the
  old generation stops it keeps running untouched, after
  that the plugin is left stopped instead of completing
  the respawn under revoked authority.
- `plugin.stop.request` stops one plugin terminally: no auto-respawn
  until an explicit `plugin.restart.request` revives it. Stop is
  idempotent and daemon-backed from the CLI (`agents plugin stop`).
  It runs behind the same authority epoch as restart/reload: losing
  `daemon.manage` (or disconnecting) while the stop queues on the
  plugin's lifecycle lock refuses it (`permission_denied`) with the
  generation still running untouched; once the stop claims, it runs
  to completion detached, so a later disconnect cannot strand the
  plugin terminal yet still running with a live child.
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
