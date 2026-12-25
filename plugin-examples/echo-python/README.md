# Echo plugin (Python)

The smallest example: one `echo` tool and an `agent.state` hook
that logs to stderr. Single-threaded, no host calls. When you
need to call back into the host (`host.agent.list`, settings,
notifications) from a tool or hook, start from
[../reference-python](../reference-python/) instead — its reader
thread and pending-id correlation are the part this file
deliberately leaves out.

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only, no build step.

## Config

In `$AGENTS_CORE_HOME/config.json`:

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

`workspace.read` is what hook delivery requires; without the
grant the plugin starts but its hook is never invoked.

With the daemon running, run `agents plugin reload echo-python`
after editing config; reload needs the daemon.

## Settings

None. This plugin ignores settings.

## Try it

```bash
agents plugin ls
agents plugin call echo-python echo '{"hello":"world"}'
```

Expected output of the call (the CLI pretty-prints JSON):

```json
{"echo": {"hello": "world"}}
```

Under the daemon, every agent state change logs one
`hook agent.state: {'agentId': '…', 'status': '…', …}` line
to the plugin log (`agents plugin logs echo-python`). The
payload is enriched — `{agentId, status, title, cwd,
workspaceId, provider, archived}`, fields present when a
snapshot exists — but there is no from/to diff.

## Troubleshooting

- `plugins are disabled`: set `pluginsEnabled: true` in
  `config.json`.
- Plugin missing from `agents plugin ls`: check the `path`
  points at this directory (the one containing
  `agents-plugin.json`) and that `python3` is on `PATH`. Start
  failures are printed to stderr by the CLI and logged by the
  daemon; a failed plugin never blocks the daemon.
- No hook lines under the daemon: the operator grant must
  include `workspace.read`, and hooks only fire under the
  daemon, not under `agents plugin call`.

## Security

Trusted local code as the daemon user; permissions do not
sandbox it. This example only echoes its arguments and logs
hook payloads.
