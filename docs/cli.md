# CLI

`agents` is the thin headless CLI over the core
(`crates/agents-cli`). Global flags work on every command:
`--home <dir>` (or `$AGENTS_CORE_HOME`, else legacy
`$PASEO_HOME`, default `~/.agents-core`; the same resolution
in the CLI, daemon, and MCP binaries — a blank
`AGENTS_CORE_HOME` falls back to a usable `PASEO_HOME` and
is otherwise a usage error, and a `~/...` value from any
source is rejected rather than creating a literal `~`
directory; home values are paths, so a non-UTF-8 home is
honored byte-for-byte, while a non-UTF-8 daemon password
variable is an error rather than reading as unset),
`--json`, and `--daemon-url <ws-url>` (or `$AGENTS_DAEMON_URL`,
loopback only — the local credential it uses is owner-equivalent).
Human (non-`--json`) output escapes control characters —
including ESC, CR, and bidi overrides — in every stored or
remote field (title, label, prompt, cwd, plugin/host/provider
fields, errors), shown as visible `\x1b`-style escapes so a
hostile field cannot inject terminal sequences or forge rows;
body text keeps its newlines. `--json` output is unchanged.
No command starts the core primary: reads load read-only, mutations
load secondary, so the CLI never repairs, resumes, or dispatches
against a running daemon (see
[architecture.md](architecture.md#core-start-modes)).

## Routing

Three routing classes:

- **in-process** — runs in this process against the home (read-only
  or secondary). Works with or without a daemon.
- **daemon if it holds home** — when a daemon holds the home flock,
  the command routes through that daemon's RPCs
  (`features.cliAgentRouting`, loopback local credential) instead
  of running a second session in a secondary core; an unreachable
  daemon fails closed, never a secondary fallback. Without a
  daemon it runs in-process.
- **daemon required** — acts on state only the running daemon owns
  (live queue, plugin manager); without `agents daemon start` it
  errors.

Routed commands resolve the daemon URL as `--daemon-url`/env, then
the `<home>/daemon-listen.json` discovery file (trusted only while
the home flock is held and its pid matches the pid-file record),
then `daemon.listen` config, then `127.0.0.1:6767` — so `--port 0`
and port overrides are found without flags. An explicit
`--daemon-url`/`$AGENTS_DAEMON_URL` value is validated at startup
for every command: blank, non-`ws://`, non-loopback, userinfo, or
a malformed port is `invalid_config` (exit `2`), including on
local commands that never contact a daemon. Bare/group help
is the exception, answered before that validation: `agents
forge` and `agents forge <name>` print forge help and exit
`0` even with an invalid `$AGENTS_DAEMON_URL`, like the
bare/group commands clap answers at parse time. A discovered or
config-derived URL is handled distinctly: a non-loopback
`daemon.listen` is a legitimate bind, so it resolves as-is and is
refused only when a daemon call would send the loopback-only
local credential to it (exit `1`); an unparseable `daemon.listen`
is `invalid_config` naming the config, never a silent fallback
to the default address.

The command table is kept honest by a drift test in
`crates/agents-cli/src/main.rs`: it walks the clap command tree
and fails if the table's command paths diverge, rejects
routing cells outside the three classes above, and compares
every routing cell against the `EXPECTED_ROUTING` table beside
the dispatch in `run`. Which class a command belongs to is
maintained by hand against the `routed()` call sites — update
`EXPECTED_ROUTING` and this table in the same change that
moves a command between classes.
`agents forge <github|gitlab|gitea> pr|issue ...` takes the forge
as a positional, so its paths below omit it; see
[forge-providers.md](forge-providers.md) for the forge matrix.
The table lists canonical names: every `ls` also answers to
`list` (and `queue list` to `ls`), and every `delete` also
answers to `remove` (and every `remove` to `delete`) — visible
aliases, shown in `--help`, with no behavior difference.
`agents completion <bash|elvish|fish|powershell|zsh>` prints a
shell completion script generated from the clap tree (aliases
included) to stdout; it is static — it reads no home and
contacts no daemon, so a bad `$AGENTS_CORE_HOME` or
`$AGENTS_DAEMON_URL` does not break it, and `--json` does not
apply. Redirect it where your shell loads completions, e.g.
```bash
agents completion bash > \
  ~/.local/share/bash-completion/completions/agents
```
Top-level and group `--help` end with an `Examples:` block.

<!-- cli-commands:begin -->
| Command | Routing |
| --- | --- |
| `archive` | daemon if it holds home |
| `attention acknowledge` | daemon if it holds home |
| `completion` | in-process |
| `create` | daemon if it holds home |
| `daemon config get` | daemon if it holds home |
| `daemon config update` | daemon if it holds home |
| `daemon pair` | in-process |
| `daemon password clear` | daemon if it holds home |
| `daemon password set` | daemon if it holds home |
| `daemon principals` | in-process |
| `daemon revoke` | in-process |
| `daemon start` | in-process |
| `daemon stop` | in-process |
| `delete` | daemon if it holds home |
| `detach` | daemon if it holds home |
| `forge issue close` | in-process |
| `forge issue create` | in-process |
| `forge pr checkout` | in-process |
| `forge pr facts` | in-process |
| `forge pr merge` | in-process |
| `forge pr poll` | in-process |
| `forge pr view` | in-process |
| `fork` | daemon if it holds home |
| `host add` | daemon if it holds home |
| `host ls` | in-process |
| `host probe` | daemon if it holds home |
| `host remove` | daemon if it holds home |
| `host update` | daemon if it holds home |
| `inspect` | in-process |
| `logs` | daemon if it holds home |
| `ls` | in-process |
| `metadata` | daemon if it holds home |
| `mode` | daemon if it holds home |
| `model` | daemon if it holds home |
| `permission respond` | daemon required |
| `plugin call` | daemon if it holds home |
| `plugin init` | in-process |
| `plugin logs` | daemon required |
| `plugin ls` | daemon if it holds home |
| `plugin provider catalog` | daemon if it holds home |
| `plugin provider session-run` | daemon if it holds home |
| `plugin provider status` | daemon if it holds home |
| `plugin reload` | daemon required |
| `plugin restart` | daemon required |
| `plugin settings get` | daemon if it holds home |
| `plugin settings set` | daemon if it holds home |
| `plugin stop` | daemon required |
| `plugin tunnel close` | daemon required |
| `plugin tunnel open` | daemon required |
| `plugin tunnel status` | daemon required |
| `plugin usage check` | daemon if it holds home |
| `plugin usage reports` | daemon if it holds home |
| `plugin validate` | in-process |
| `plugin worktree create` | daemon if it holds home |
| `plugin worktree remove` | daemon if it holds home |
| `plugin worktree restore` | daemon if it holds home |
| `provider catalog` | in-process |
| `provider doctor` | in-process |
| `provider ls` | in-process |
| `queue list` | daemon required |
| `queue promote` | daemon required |
| `queue withdraw` | daemon required |
| `rewind` | daemon if it holds home |
| `run` | daemon if it holds home |
| `schedule create` | in-process |
| `schedule delete` | in-process |
| `schedule ls` | in-process |
| `schedule pause` | in-process |
| `schedule resume` | in-process |
| `schedule update` | in-process |
| `skills import-legacy` | in-process |
| `skills reconcile` | in-process |
| `skills select` | in-process |
| `skills status` | in-process |
| `skills uninstall` | in-process |
| `status` | in-process |
| `stop` | daemon if it holds home |
| `switch` | daemon if it holds home |
| `wait` | in-process |
| `workspace archive` | daemon if it holds home |
| `workspace create` | daemon if it holds home |
| `workspace inspect` | in-process |
| `workspace labels create` | daemon if it holds home |
| `workspace labels delete` | daemon if it holds home |
| `workspace labels ls` | in-process |
| `workspace labels set` | daemon if it holds home |
| `workspace labels update` | daemon if it holds home |
| `workspace ls` | in-process |
| `workspace metadata` | daemon if it holds home |
| `workspace pin` | daemon if it holds home |
| `workspace restore` | daemon if it holds home |
| `workspace run-script` | daemon if it holds home |
| `workspace status` | daemon if it holds home |
| `workspace title` | daemon if it holds home |
| `workspace unpin` | daemon if it holds home |
<!-- cli-commands:end -->

## Create/run flags

`create` and `run` (new agent) accept these creation fields,
with the same meaning as the daemon `agent.create` RPC and
MCP `create_agent` fields of the same name, on the local and
daemon-routed paths alike: `--provider`, `--cwd`, `--model`,
`--mode`,
`--thinking`, `--title`, `--workspace-id`, `--background`,
`--auto-archive` (archive after the first terminal turn),
`--notify-on-finish` / `--no-notify-on-finish` (daemon
`notifyOnFinish`; default on, persists on the agent — with
`run --agent-id` they apply to the existing agent like a
prompt follow-up, local and routed alike),
`--system-prompt` (Claude/OpenCode drivers only; other
providers reject it at creation, exit `2` — see the
capability matrix in [providers.md](providers.md)),
`--provider-options '<json object>'`,
`--feature-values '<json object>'` (legacy feature values,
folded under `--provider-options`; explicit options win),
and `--mcp-servers '<json object>'` (MCP server configs for
the new agent). `create` also accepts `--idempotency-key <key>`
(1..=256 bytes; a retry with the same key and arguments returns
the same agent, local and routed alike). `--background` marks a background agent,
hidden from default listings; it is not `--detach` (which
only backgrounds the `run` process/turn). `run --agent-id`
conflicts with every new-agent flag except the notify pair
above. The JSON-object flags
and a blank `--workspace-id` are validated before routing:
exit `2`, no agent created, whichever path would have run.
A blank `--model` or `--thinking` is likewise exit `2`
(`invalid_config`) on create/run and on `switch` settings,
local and routed alike; omit the flag for the provider
default. `run --agent-id <id> --detach` refuses an unknown
agent (exit `3`, `agent_not_found`) or an archived one
(exit `1`, `agent_archived`) before spawning the detached
worker, so it never reports detached success for a worker
that cannot run. Daemon-routed `--detach` relays the
`agent.prompt` admission receipt (`messageId`/`status`/
`behavior`/`guidance`, guidance printed in human mode;
see agent-lifecycle.md); the local detached worker has no
admission receipt and reports only `agentId`/`pid`/`detached`.

Background agents and workspaces are excluded from `ls` /
`workspace ls` by default; `ls --background` and
`workspace ls --background` include them. Archived agents and
workspaces are excluded by default; `ls --all` and
`workspace ls --all` include them (daemon `includeArchived`
parity). `workspace create` accepts `--background`,
`--project-id <id>` (existing project; omission opens the
project rooted at the path), and `--idempotency-key <key>`
(1..=256 bytes; a retry with the same key and arguments
returns the same workspace, a different payload conflicts),
local and routed alike. `--kind localCheckout` is the
RPC/MCP spelling alias of `local_checkout`, and
`--action checkout-branch` is the RPC/MCP alias of
`checkout` (with `--kind worktree --slug --ref-name`).

`host ls --json` prints `{hosts, selfServerId}` (daemon
`host.list` parity; `selfServerId` is this home's server
identity, additive beside `hosts`); human `host ls` is
unchanged. `skills status|select|reconcile|uninstall|
import-legacy` run in-process against the same controller
as the daemon `agent.skills.*` RPCs, with the skills source
at `$AGENTS_SKILLS_SOURCE` or `<home>/skills-source`; the
`skills.lock` flock serializes them against a daemon
reconcile on the same home.

`logs` is the CLI spelling of daemon `agent.logs` / MCP
`agent_logs`, routed through the daemon when it holds the home
and read in-process otherwise, with the same fetch either way.
`logs --after-seq <seq>` pages forward and
`logs --before-seq <seq>` pages backward (the two conflict);
`--after-seq` must be at least `1`:
`--after-seq 0` is a usage error (exit `2`), never the tail
page — omit both flags for the most recent rows. `--direction tail|after|before` spells the
fetch direction out (inferred from the paging flags when
omitted; `tail` takes no cursor, `after`/`before` require one),
`--cursor '{"seq":42,"epoch":"…","retirementCount":1}'` pages
from a cursor a previous page reported (`seq` required,
integer `>= 0`; unknown fields refuse), and
`--epoch <epoch>` / `--retirement-count <n>` attach the same
cursor fields to `--after-seq`/`--before-seq`. A cursor whose
epoch or retirement count no longer matches (a rewind since
the page it came from) answers a reset tail page instead of
pre-rewind rows. `--whole-turns` extends the page to
whole-turn boundaries and may return more than `--limit` rows.
Malformed cursor/direction combinations (and an agent id
over 256 bytes, the RPC bound) are usage errors (exit `2`)
before routing, identical local and routed; an
unknown agent is `agent_not_found` (exit `3`) on both paths.

`logs --json` prints the full `agent.logs` wire payload as one
object — `agentId`, `items`, `rows`, `retirements`, `epoch`,
`direction`, `reset`, `staleCursor`, `gap`, `window`
(`minSeq`/`maxSeq`/`nextSeq`), `hasOlder`, `hasNewer`,
`startSeq`, `endSeq`, `retirementCount` — the MCP
`agent_logs` key set, identical local and routed. This
replaces the previous bare `items` array: read rows from
`.items` (or the projected `.rows`), and build the next
`--cursor` from `epoch`/`retirementCount` plus `endSeq`. Fields a page omits (the JSONL fallback has no
`epoch`/`retirementCount`) print as `null`, the reset/gap/
has-older/has-newer booleans as `false`. Human output prints
the `items` rows, preceded by a `(cursor reset: …)` line when
the page reset.

Two RPC fields have no CLI flag, deliberately. Plugin-managed
worktree creation is RPC-only: `workspace create` takes no
worktree-manager plugin id or request object, so a workspace
whose worktree a plugin cuts is created through the daemon
`workspace.create.request` RPC with `kind: "worktree"` and
`worktreeManagerPluginId` (plus optional `worktreeRequest`;
`daemon.manage` on top of `workspace.write`, see
[plugins.md](plugins.md)). The CLI's native worktree
(`--kind worktree --slug`) and the direct `plugin worktree
create|remove|restore` calls (which create no workspace record)
are the CLI surfaces. Likewise `run` — new agent, `--agent-id`,
and `--detach` alike — sends neither `activeTurnBehavior` nor a
client `messageId`: there is no CLI flag for the queue/steer/
interrupt choice or a stable prompt id, so the daemon default
applies and the message id is core-generated. Send
`agent.prompt.request` over the daemon RPC for either field
(`switch --behavior` and `queue promote --behavior` are the
CLI's behavior flags, for those operations only).
Likewise `permission respond` takes no `--updated-input` /
`--interrupt` flag: those response fields are daemon-RPC-only
(`agent.permission.respond.request`), and the core refuses
meaningful values until a driver consumes them (see
agent-lifecycle.md).

Human `plugin ls` prints the lowercase status spelling
(`running`/`stopped`/`crashed`/`failed`) on the local and
daemon-routed paths alike.
Schedule and plugin state is reported as stored, never
hardcoded: human `schedule create|pause|resume` prints the
schedule's real status (`active`/`paused`/`completed` — a
`--max-runs 0` create and pausing/resuming a completed
schedule all read `completed`). An empty `schedule update`
(no field flags) is refused (`invalid_config`, exit `2`; the
core refuses the same no-op for daemon RPC and MCP, so no
surface reports a change that never happened). With
`pluginsEnabled: false`, `plugin ls` and `plugin usage
reports` are empty success (exit `0`, `{"plugins": []}` /
`{"reports": []}` under `--json`) whether or not a daemon
holds the home, and a command naming a plugin is
`plugins_disabled` (exit `2`) on both paths — the same code
`plugin reload` gives for a disabled entry. `forge github pr
poll --targets` takes 1..=50 entries (duplicates included,
the one cap core/RPC/CLI share): an all-empty list
(`--targets ",,,"`) or more than 50 is `invalid_config`
(exit `2`) before any forge CLI spawns, matching the RPC's
`invalid_request` (see [forge-providers.md](forge-providers.md)).

## Agent/workspace settings and daemon config

`mode <agent-id> <mode-id>`, `model <agent-id>
<model-id>|--clear`, `metadata <agent-id> '<json object>'`,
`detach <agent-id>`, `attention acknowledge <agent-id>`,
`workspace title <workspace-id> <title>|--clear`,
`workspace metadata <workspace-id> '<json object>'`,
`workspace pin|unpin <workspace-id>`, and the label mutations
`workspace labels create|update|delete|set` are the
CLI forms of the daemon `agent.mode.set` / `agent.model.set`
/ `agent.metadata.update` / `agent.detach` /
`agent.attention.acknowledge` / `workspace.title.set` /
`workspace.metadata.update` / `workspace.pin.set` /
`workspace.labels.create|update|delete|set` RPCs. All route
through the daemon when it holds the home — a live session applies
mode/model there, and the daemon publishes the state change
— and run in a secondary core otherwise. `--json` prints
the RPC payload on both paths: `{"agent": …}` (the one
`agent_wire_json` projection) for the agent commands,
`{"workspace": …}` (the redacted workspace wire view) for
the workspace title/metadata ones. Pin/unpin, `labels set`,
and the label catalog mutations keep their established bare
shapes on both paths — the bare workspace object, the bare
`{name, color}` label — unwrapping the RPC
`{workspace}` / `{label, labels}` payloads when routed.
`workspace labels ls` stays an in-process read of the shared
catalog. Human output is one line naming the
change. `detach` removes a subagent's parent/open-tab
labels (it keeps its cwd/workspace and behaves like a root
agent); it is not `run --detach`. `attention acknowledge`
clears `requiresAttention`. Metadata replaces the
plugin-owned object wholesale (`{}` clears it; the core
never reads a key) and must be a JSON object within 64 KiB
serialized, the daemon bound. For `model` and `workspace
title`, exactly one of the value or `--clear` is required:
omitting both, or a blank value, is `invalid_config` (exit
`2`) before routing, never a silent clear — the same
refusal the RPCs give a blank/missing field. A mode outside
the provider catalog is refused, not persisted. Unknown
agent/workspace ids are exit `3`
(`agent_not_found`/`workspace_not_found`) on both paths;
other failures keep the daemon handler's per-operation code
(`agent_lifecycle_failed`, `agent_metadata_update_failed`,
`workspace_title_set_failed`,
`workspace_metadata_update_failed`, `workspace_pin_set_failed`,
`workspace_labels_create|update|delete|set_failed`) at exit
`1`, local and routed alike; label not-found/invalid keep
their typed codes and exits (`workspace_label_not_found` `3`,
`workspace_label_invalid` `2`) on both paths, and
`labels set` over 1024 names is `invalid_config` (exit `2`)
before routing, matching the daemon cap.

`workspace run-script <workspace-id> <script>` runs a named
`package.json` script in the workspace (daemon
`workspace.script.run`, `workspace.write` only; MCP
`run_script` parity): routed through the daemon when it holds
the home, otherwise run in a read-only core (the script
mutates workspace files, never core state). The script name
must exist in the manifest before anything executes; the run
is bounded at 120s with capped stdout/stderr. Human mode
prints the script's stdout (sanitized) and its stderr on
stderr; `--json` prints `{workspaceId, script, command,
exitCode, success, stdout, stderr}` on both paths. A non-zero
script exit prints the same output and exits `1` (the
script's own code stays in `exitCode`); an unknown workspace
is exit `3` (`workspace_not_found`) and an unknown or blank
script is exit `2` (`invalid_config`), local and routed
alike.

`daemon config get` and `daemon config update '<json
patch>'` are `daemon.config.get` / `daemon.config.update`.
Both route through the daemon when it holds the home: only
its launch snapshot knows which stored paths still require
a restart, and a patch touching `agents.providers` reloads
the live registry there. Without a daemon they read/patch
`config.json` directly (no core start, so a config whose
typed parse fails stays readable and repairable); the
launch snapshot is then the file as read, so `get` reports
nothing restart-required and a providers patch reports its
paths restart-required for the next start. `get` prints
`{config, restartRequired, storedNoConsumer}` — the stored
config with secrets redacted — as a JSON document with or
without `--json`. `update` takes a sparse patch object:
only named fields are written, `null` removes a key, lists
replace whole, known fields are validated before anything
is written, and `daemon.auth` is not patchable (see
`daemon password`). `--json` prints `{config, applied,
restartRequired, storedNoConsumer}`; human output lists the
three path classes. A non-object or unparseable patch is
`invalid_config` (exit `2`) before routing; an invalid
patch field is the same code on both paths, and other
failures keep `daemon_config_get_failed` /
`daemon_config_update_failed` at exit `1`.

## Provider `ls` / `catalog` / `doctor` shapes

All three are in-process (see Routing) and read the configured
registry, so custom providers and broken-config diagnostics
appear alongside the built-ins.

- `provider ls --json` prints an array of rows, one per listing
  id (registered providers plus diagnostic-only entries), each
  exactly `{provider, label, description, order, available,
  runnable, error}`: `label`/`description`/`order`/`error` are
  `null` when absent (`error` carries the broken-config
  diagnostic), `available` is binary presence, and `runnable`
  is `false` for catalog-only bases (muse, incl. customs
  extending it) and diagnostic entries even when `available`
  is true. Human output is one `id  status` line per row
  (`available`, `unavailable (binary not installed)`,
  `catalog-only`, or `error: ...`).
- `provider catalog <id> --json` prints one catalog entry
  object (not an array): `{provider, available, runnable,
  models, modes}` always, plus `label`, `description`,
  `order`, `defaultModeId`, `incomplete`, `error`, and
  `capabilities` only when present (absent means unknown,
  never unsupported — diagnostic entries omit `capabilities`).
  `models[]` entries carry `provider`, `id`, and `label`, with
  optional `aliases`, `isSelectable`, `description`,
  `isDefault`, `contextWindowMaxTokens`, `thinkingOptions`,
  `defaultThinkingOptionId`, and `legacy`; `modes[]` entries
  carry `id` and `label`, with optional `description`, `icon`,
  `colorTier`, and `isUnattended` (absent means the mode's
  unattended semantics are unknown, see
  [providers.md](providers.md)). An unknown id is the
  `provider_unavailable` error document (exit `1`); an entry
  carrying `error` prints its one report document and exits
  `1` (see Exit codes).
- `provider doctor [<id>] --json` prints an array of rows even
  for a single id, each exactly `{provider, status, version,
  binary, missingEnv, auth, error}`: `version` is the first
  `--version` line or `null` (a probe that succeeds
  with empty output reports `null`, never `""`), `binary` is
  the resolved binary name or `null` (built-ins resolve from the provider specs —
  ACP spec wins, so `antigravity` is `agy`; a config override
  `command` wins over the spec, and a custom provider resolves
  through its `extends` chain; the built-in `mock`/`muse` are never probed
  and report `binary: null`), `missingEnv` lists declared
  `envPassThrough` variables that will not reach the child,
  `auth` is always `"not checked"`, and `error` is the
  diagnostic and/or missing-env explanation or `null`.
  `status` is one of `ok`, `missing-env`, `missing`,
  `unknown-binary`, `broken-config`, `not-registered`,
  `disabled`, `catalog-only`, or `broken (...)` with the probe
  failure in parentheses (`broken (exit 1)` for a nonzero
  probe exit, `broken (signal 9)` for a signal death). Exit
  behavior is under Exit codes.

## `--json`

`--json` prints one machine-readable JSON document on stdout
instead of human text. Foreground `run --json` suppresses the text
stream so stdout is pure JSON, and `schedule pause|resume|delete
--json` print the schedule (or `{scheduleId, deleted: true}`)
instead of the text line. `list`/`ls` and `remove`/`delete`
are visible aliases (see Routing; the table lists canonical
names). Exceptions: `daemon start` and `completion <shell>`
print plain text regardless, `workspace inspect` and
`daemon config get` always print pretty JSON, and
help/version output (`--help`,
`--version`, bare/group commands) is plain text exiting `0` even
with `--json`. Forge commands print their JSON payload with or
without `--json`, and so do the plugin payload commands:
`plugin call`, `plugin settings get|set`,
`plugin usage check|reports`,
`plugin provider status|catalog|session-run`,
`plugin worktree create|remove|restore`, and
`plugin tunnel status|open|close`, local and routed alike
(`plugin ls|logs|restart|reload|stop` and
`plugin validate|init` have human text without the flag).

`status --json` prints `{home, agents, running, providers,
daemon: {running, listen}}` with `home` always a string: a
non-UTF-8 home (a valid path, honored byte-for-byte) renders
in its lossy replacement-character spelling, like human
output. `daemon.running` is the home flock a daemon holds;
`daemon.listen` is its bound address (`"127.0.0.1:6767"`) from
the discovery record, trusted only while the flock is held
and the discovery pid matches the pid-file record — a stale
record from a crashed daemon reports `running: false,
listen: null`, and a held flock whose record does not verify
reports `running: true, listen: null` rather than claiming an
address. Human `status` ends with the same fact as a
`daemon:` line (`running (<listen>)`, `running (listen
unknown)`, or `not running`). On non-Unix there is no flock,
so `daemon` reports not-running (the platform limitation
routing shares).

`daemon stop` (Unix) stops the daemon holding this home: it
SIGTERMs the pid only after identity verifies — flock held,
every present pid record agreeing with the discovery pid,
discovery `serverId` matching this home's identity (the
`AGENTS_CORE_SERVER_ID`/`PASEO_SERVER_ID` override or the
`server-id` file), and on Linux the pid holding a home pid
lock while running `agents-daemon`. An unverified holder is
refused (exit `1`, nothing signalled); re-verification runs
immediately before the signal. Success waits for the flock
to release (30s bound) and prints `{stopped: true, running:
false, pid, listen}` under `--json`; no daemon is a reported
no-op (`{stopped: false, running: false, pid: null, listen:
null}`, exit `0`).
Routed and local `--json` shapes match: agent documents
(`create`/`archive`/`fork`/`ls`/`inspect`) are the one core projection
(`agent_wire_json`) on both paths — local output previously
printed the raw persisted record, so its keys changed to the
daemon shape (a published-contract shape change; secret-named
values are now redacted locally too). The daemon's transport
`requestId` never appears in CLI output, `delete` prints
`{agentId}` on both paths, and routed `plugin call`/`settings
get|set`/`tunnel status|open|close` unwrap to the same value
the local manager prints (no `result`/`settings` wrapper).

JSON output never prints stored secret values: secret-named
fields and `env`/`headers` values are redacted to `[redacted]`
(keys stay visible) in `--json` documents and in the JSON
payloads some commands print without the flag (plugin
settings/call results, `workspace inspect`). The deliberate
exceptions are values the operator explicitly asked to mint:
the `daemon pair` code and an issued credential token print
once, as requested.

Errors under `--json` are one JSON document on stdout:
`{"error": "<message>", "code": "<machine code>"}` — never a report
document followed by a second error document. Two deliberate
report-document exceptions: `host remove` of an unknown host
prints its report (`{"removed": false, ...}`) and exits `3`,
and `daemon revoke` of an unknown/already-revoked
principal/credential prints `{"revoked": false, "kind": ...,
"id": ...}` and exits `3` — the report is the one output
document, with no second error document. Clap usage errors
follow the same rule when `--json` appears before any `--`
terminator: one JSON document with `code: "usage"`, exit `2`,
nothing on stderr (a `--json` after `--` is positional data,
not the flag). Without `--json` the error goes to stderr as
`agents: error: <message>`. Branch on `code` and the exit code,
not on the message text.

## Exit codes

| Exit | Meaning |
| --- | --- |
| `0` | success (including bare/group commands printing help) |
| `1` | generic failure |
| `2` | usage / invalid config |
| `3` | not found |
| `124` | timeout (GNU `timeout` convention) |
| `130` | canceled turn (128+SIGINT convention) |
| `141` | stdout pipe closed by the consumer (128+SIGPIPE convention) |

The code/exit taxonomy is defined once in
`agents_core::AgentsError::wire_code` / `cli_exit_code` and
consumed by the CLI, daemon RPC, and MCP surfaces. One
documented alias: the canonical wire code for invalid
config/request is `invalid_request` (daemon/MCP); the CLI
`--json` surface reports it as `invalid_config`, local and
daemon-routed alike. Provider failures keep distinct codes
(`provider_error`, `provider_unavailable`,
`stale_session_handle`), all exit `1`. A routed daemon error
keeps its per-operation fallback code (`agent_create_failed`,
`plugin_error`, `unknown_rpc`, …) in the CLI `--json` `code`
at exit `1`, parsed only from the daemon-error position (the
flattened `code: message` or the routing wrapper) and bounded
to a short lowercase snake_case token; a code merely mentioned
in prose is not preserved. The daemon's documented
auth/admission/channel codes (docs/rpc-index.md) are preserved
the same way at the exit the local path gives that outcome:
`managed_by_env`, `invalid_password`,
`current_password_required`, `invalid_permission`,
`invalid_label`, `invalid_external_subject`,
`invalid_channel`, `invalid_json`, `invalid_hello`, and
`attachments_unsupported` exit `2` (so routed
`daemon password set|clear` against an env-managed password
exits `2` with code `managed_by_env`, matching the local
`invalid_config` refusal), bare `not_found` exits `3`, and
`incorrect_password`, `invalid_credential`,
`invitation_expired`, `invitation_used`, `unauthorized`,
`password_required`, `credential_required`, `throttled`,
`rate_limited`, `channel_limit`, `too_many_invitations`,
`too_many_principals`, and `password_changed` exit `1`.
Local plugin and forge failures carry the routed codes too:
`plugin_error` / `forge_error` at exit `1` (typed refusals
keep their code: `plugin_not_found` `3`, `plugins_disabled`
`2`, `permission_denied`
`1`, a plugin deadline `timeout` `124`, invalid-params and
forge trust-gate `invalid_config` `2`), never the generic
`error`. A plugin that never answers — on a fresh start, on
a respawn, or on the request itself — is `timeout`/exit
`124` local and daemon-routed alike, never
`plugin_error`/exit `1`. Local daemon-auth failures
(`daemon pair`/`principals`/`revoke`/`password set|clear`)
likewise keep their auth machine code at the routed exit:
`invalid_permission`/`invalid_label`/
`invalid_external_subject`/`invalid_password` exit `2`,
`not_found` `3`, and `too_many_invitations`/
`too_many_principals`/`password_changed`/`auth_store_error`
`1` — with the one documented exception above, the local
env-managed password refusal (`invalid_config`, exit `2`).

The matrix in detail:

- A turn that settles in error is `1` (canceled: `130`) on every
  foreground path: `run`, a dispatched `switch`, and a dispatched
  `queue promote`, local and daemon-routed alike; their `--json`
  results carry `error` plus a machine `code` — one of
  `turn_failed` (generic, including a session that never
  opens), `permission_blocked`, `turn_aborted` (the turn was
  dropped before it settled), or
  `turn_event_budget_exceeded` (the queued event/byte budget
  was exceeded and the event stream truncated); the daemon
  switch/promote payloads carry `error`/`code`/`canceled`
  too, and `wait` reports the same settled code. A switch/promote
  that is still queued is accepted success (`0`). A session that
  never opens (bad model, missing provider binary) settles the
  same way: the agent lands in `error` with `code: "turn_failed"`,
  never stranded in `initializing`.
- `wait` settling in `error`/`closed` is `1`; its `--json` result
  is `{agentId, status, error, code}` (error/code null when idle).
  `wait` past `--timeout-secs` is `124`. `--timeout-secs` defaults
  to 60, accepts 0 (check once), and caps at 31622400 (366 days);
  larger values are a usage error (`2`), never an overflow. A
  daemon-routed call that exceeds its response deadline (connect,
  hello, or response wait) is the same taxonomy: exit `124`,
  `--json` `code: "timeout"`, never generic `1`/`error`. A
  response timeout means the request was already sent and the
  daemon may still complete it — the outcome is unknown, so
  check state before retrying a mutation. Frames the
  one-shot client does not consume (wrong `requestId`,
  unknown type, pre-`server_info` noise, Binary/Ping/Pong)
  charge a cumulative budget across the hello and response
  waits (10,000 frames / 64 MiB at parse-charged bytes);
  past it the call errors (exit `1`) instead of skipping a
  flood until the deadline. Routed plugin
  calls that may respawn a plugin and then wait for its
  answer get a 90s response deadline (above the plugin
  manager's 80s respawn-plus-request worst case;
  provider-session/worktree calls keep 600s, list/logs/
  settings/stop keep 40s), so the daemon's own plugin
  `timeout` — not a premature CLI deadline — settles them.
- Not found is `3` with the entity code (`agent_not_found`,
  `workspace_not_found`, `project_not_found`,
  `schedule_not_found`, `host_not_found`, `plugin_not_found`,
  `workspace_label_not_found`, `queue_message_not_found`,
  `message_not_found`, `permission_request_not_found`,
  `unknown_branch`): agent
  archive/delete, `permission respond`, and every other
  agent command (mode/model/metadata/detach/attention
  included), workspace archive/restore/inspect/title/metadata/
  pin/unpin and `workspace labels set` naming an unknown
  workspace,
  schedule
  pause/resume/delete/update, host probe/update/remove,
  plugin commands naming an unknown plugin, daemon revoke of
  an unknown/already-revoked principal/credential, workspace
  label, queued message, rewind target message, and native
  worktree creation naming an unknown base/existing branch —
  local and routed alike (the daemon keeps the typed wire code
  instead of a per-operation `*_failed` code, and the routed
  prefix maps back to `3`). Native worktree creation checking
  out a branch another worktree already holds is the conflict
  `branch_already_checked_out`, exit `1` local and routed
  alike, like `agent_already_exists`.
- CLI validation is `2`: clap usage errors (`code: "usage"`
  under `--json`), an invalid explicit
  `--daemon-url`/`$AGENTS_DAEMON_URL` (blank, non-`ws://`,
  non-loopback, userinfo, malformed port — on every command,
  local included, except bare/group help including bare
  `forge`; see Routing), plus empty
  `switch` prompt/provider, unparseable or invalid-params
  (`-32602`, e.g. non-object tool arguments) plugin JSON
  arguments (`plugin call`/`settings set`/`provider
  session-run`/`worktree` requests, routed or local),
  unparseable `create`/`run`
  `--provider-options`/`--feature-values`/`--mcp-servers` JSON
  or a blank `--workspace-id` (validated before routing, no
  agent created), `daemon pair` permission/kind/ttl/label/external-subject
  validation, `plugin validate`/`init` manifest/id errors,
  a named plugin while plugins are disabled
  (`plugins_disabled`; `plugin ls` itself is empty success),
  forge repo/host/number trust-gate refusals and poll
  empty/over-50 targets,
  `host add --credential-env` naming an unset/empty variable,
  `workspace create --action` without `--kind worktree` and
  `--slug` (local and routed; the daemon rejects a bare
  `action` the same way), a blank `mode` id, `model` /
  `workspace title` with neither a value nor `--clear` or
  with a blank value, an unparseable/non-object/over-64-KiB
  agent/workspace `metadata` object, and an
  unparseable/non-object `daemon config update` patch or
  an invalid patch field (all validated before routing
  where the shape is the CLI's to check), a blank/tilde
  `--home` or home env
  value, and a corrupt `server-id` / invalid
  `AGENTS_CORE_SERVER_ID` on the local `host probe` path
  and on `host ls --json` (fail closed, never an empty or
  fabricated identity). A relative
  `worktrees.root` in config.json resolves against the core
  home; blank/tilde roots are invalid config.
- Daemon startup (`agents daemon start`, which execs
  `agents-daemon` on Unix, so its exit is the daemon's) uses
  the same matrix by typed failure, never by `io` error kind:
  a corrupt `server-id` / invalid `AGENTS_CORE_SERVER_ID`,
  invalid config, and a bind-policy refusal (non-loopback
  without auth or without anything a remote client could
  authenticate with) exit `2`; an unwritable home, an OS bind
  failure (including `EACCES` on a privileged port and
  address-in-use), and other startup/serve I/O failures exit
  `1`. The policy refusal and an OS `EACCES` are both
  `PermissionDenied` as `io` kinds, so the daemon carries
  them as distinct typed errors
  (`agents_daemon::DaemonStartupError`).
- `provider doctor <id>` for one bad provider prints its one
  report document and exits `1`; `provider catalog <id>` whose
  entry carries an `error` (broken config, failed/timed-out
  catalog refresh) does the same — one report document, exit
  `1`, no second error document — while a catalog-only entry
  (muse) or an incomplete entry with no error exits `0`.
  `provider doctor` with no id is
  a survey of all providers and exits `0`, each row carrying its
  own status. A declared `envPassThrough` variable that will
  not reach the provider child (unset/empty, invalid name, or a
  refused daemon secret, with no explicit `env` entry winning)
  is reported in the row's `missingEnv` and makes the status
  `missing-env`, never `ok`; auth itself is not checked.
- `skills select` / `skills reconcile` whose plan removes
  skills, run without `--confirm`, print the snapshot plan
  (`requiresConfirmation: true` under `--json`, the one output
  document, nothing on stderr) and exit `1`; nothing changes.
  Re-running with `--confirm` applies the removals and exits
  `0`. A plan with no removals exits `0` without `--confirm`.
- `stop` on a known idle agent is idempotent success
  (`interrupted: false`); an unknown agent is `3` — including
  when a stale detached-worker pid file names it (the file is
  reclaimed, but it is not proof the agent exists). Every
  `stop --json` success has the same shape,
  `{agentId, interrupted, stalePidFile, pid}`: routed,
  in-process, and signalled-worker paths report
  `stalePidFile: false` (`pid` is the signalled worker pid,
  else `null`); a stale pid file for a known agent reports
  `interrupted: false, stalePidFile: true, pid: null`.
- Child-spawning commands (`run`, `create`, `switch`, `fork`,
  `rewind`, `mode`, `model`, `forge`, `workspace`, `host`,
  `provider`, `plugin`, `daemon`) ignore SIGPIPE: a provider/plugin/git/
  forge/ssh child that dies mid-write is an EPIPE error
  document (exit `1` under `--json`), never exit `141`.
  Read-only commands keep the default disposition, so
  `agents ls | head` dies quietly. The CLI's own stdout is
  the one `141` case: when the stdout consumer closes the
  pipe (`agents plugin ls | head`), every command exits
  `141` (128+SIGPIPE) -- by signal on the read-only path,
  explicitly on the child-spawning path -- never a
  `println!` broken-pipe panic (`101`) and never a silent
  `0` with truncated output. Any other stdout write failure
  (e.g. `/dev/full`) is `agents: error: writing to stdout:
  ...` on stderr, exit `1`.
