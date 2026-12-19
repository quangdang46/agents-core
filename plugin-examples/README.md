# Plugin examples

Runnable examples for the any-language process plugin runtime
([docs/plugins.md](../docs/plugins.md)). Each directory is a
complete plugin: a `agents-plugin.json` manifest, one source file
(Python standard library only, or POSIX sh), and a README with
the config snippet, settings, a try-it with expected output,
troubleshooting, and security notes. Copy a directory, change
the `id`, and it is yours.

| Example | Shows | Start here if you want to… |
| --- | --- | --- |
| [echo-python](echo-python/) | Smallest tool + hook, single-threaded | check the runtime works |
| [reference-python](reference-python/) | Reader thread + pending host-call correlation, host calls from tools and hooks, settings read/merge/write, hook enrichment | write a real plugin — copy this skeleton |
| [webhook-notify](webhook-notify/) | Hooks → HTTP POST, event filter, enrichment | notify Slack/Discord/your server |
| [auto-check](auto-check/) | Run a check command when an agent goes idle | gate on tests/lint after a turn |
| [git-tools](git-tools/) | Read-only git queries as operator tools | expose repo state to operators/UIs |
| [usage-quota](usage-quota/) | Contributed usage source, persisted counters | report a quota in usage lists |
| [provider-template](provider-template/) | Contributed provider: status/catalog/settled session | wrap an external model API |
| [worktree-git](worktree-git/) | Worktree manager on `git worktree` | own workspace creation |
| [tunnel-ssh](tunnel-ssh/) | Tunnel provider: local TCP forward, or `ssh -N -L` when configured | publish/reach a TCP target |
| [notify-shell](notify-shell/) | POSIX sh, no jq, sequential host call | prove any language works |

> **Docker image:** every example except `notify-shell` runs under
> `python3`, which the stock agents-core image does not contain
> (see [docs/docker.md](../docs/docker.md)). In a container they
> fail to start until you use a derived image with `python3`
> installed and the plugin copied in; on a host with `python3` on
> `PATH` they run as written.

## Enable one

Plugins are off until enabled in `$AGENTS_CORE_HOME/config.json`
(default home `~/.agents-core`). Every example README carries
its own snippet; the shape is:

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

`permissions` in config is the operator grant; the effective
grant is its intersection with the manifest's requested
permissions. A `settings` object in the config entry seeds the
plugin's settings on first start only. With the daemon running, run
`agents plugin reload <id>` to pick up config changes (or
restart the daemon); reload needs the daemon, so without one
the edited config applies on the next daemon start.

## CLI vs daemon

Routing follows the classes in
[docs/cli.md](../docs/cli.md): when a daemon holds the home,
plugin commands route through that daemon's plugin manager;
the CLI never spawns a second copy beside it, and an
unreachable daemon is an error, not a local fallback. Without
a daemon, the commands cli.md marks daemon-if-it-holds-home
start the configured plugins in a local manager inside the
CLI process. That manager serves `host.settings.get/set` but
has no daemon host, so `host.agent.list`, `host.daemon.info`,
and `host.notification.send` fail there with `-32601` ("host
services unavailable"). Hooks only fire under the daemon.
Commands cli.md marks daemon-required (including reload)
always talk to the running daemon and fail without one;
`stop` is terminal until an explicit `restart`.
Each README's try-it says which surface it uses.

## Limits that apply to every example

- Hook payloads: `agent.state`/`agent.attention` carry
  `{agentId, status, title, cwd, workspaceId, provider,
  archived}` (`title`/`workspaceId` may be `null`; attention adds `reason`: `Finished`, `Error`,
  `Permission`, or `""` when acknowledged); `agent.removed`
  carries only `{agentId}`. There is no from/to diff — diff
  against your own stored state.
- Plugin tools are operator-only: the daemon RPC
  `plugin.tool.call.request` (`daemon.manage` plus the tool's
  permissions) or `agents plugin call`. Agents do not call
  plugin tools.
- Contributed providers are not part of the agent lifecycle:
  no agent record, no streaming, one settled session object.
- Plugins are trusted local code running as the daemon user.
  Permissions limit what a plugin can ask the daemon to do;
  they do not sandbox the process.
- Host requests time out by kind: `initialize` after 10s;
  tool/hook, usage check, tunnel, and provider status/catalog
  after 30s; provider session runs and worktree
  create/remove/restore after 540s. Listing usage reports
  across all sources has one 60s total deadline (a source
  still unfinished then yields an error entry), so a usage
  check that fits its own 30s can still miss the list. Keep
  handlers inside the deadline for their kind.

## Tests

`crates/agents-plugins/tests/plugin_examples.rs` loads every
example through the real `PluginManager` (with a stub host),
exercises its tools/hooks/contributions, and checks each
manifest id matches its directory. Run:

```bash
cargo test -p agents-plugins --test plugin_examples
```
