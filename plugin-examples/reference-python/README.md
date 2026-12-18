# Reference plugin (Python)

The annotated skeleton to copy for a real plugin. It shows the
parts every non-trivial plugin needs:

- a **reader thread** that owns stdin and a **pending map** that
  correlates plugin → host requests with their replies, so tools
  and hooks can `host_call()` while other host requests arrive;
- one worker thread per host request, one lock around stdout;
- settings from `initialize`, refreshed with
  `host.settings.get`, merged and persisted with
  `host.settings.set` (which replaces the whole object);
- hook enrichment: `agent.state`/`agent.attention` payloads
  already carry `{agentId, status, title, cwd, workspaceId,
  provider, archived}` (attention adds `reason`;
  `agent.removed` carries only `{agentId}`), and
  `host.agent.list` supplies the fuller agent shape when a
  hook needs more than the payload;
- JSON-RPC errors with codes (`-32601` unknown, `-32602` bad
  params, host errors passed through, e.g. `-32003` permission
  denied).

Tools: `echo`, `daemon-info`, `list-agents`, `notify`,
`settings-get`, `settings-set`. Hooks: `agent.state`,
`agent.removed`, `agent.attention` (logged; optionally notified).

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only.

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "reference-python": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/reference-python",
      "enabled": true,
      "permissions": ["workspace.read", "daemon.read", "daemon.manage"],
      "settings": { "notifyOnAttention": true }
    }
  }
}
```

With the daemon running, run `agents plugin reload <id>` after
editing config (or restart the daemon); reload needs the daemon,
so without one the edited config applies on the next daemon start. The `settings` seed is
written once on first start; later config edits do not overwrite
stored settings.

## Settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `notifyOnAttention` | bool | `false` | Send a `host.notification.send` frame on `agent.attention` (deduplicated per agent for 60s). |

Any other keys are stored untouched; `settings-set` merges into
them. This example is exempt from the unknown-settings-key
rejection the other settings-reading examples apply, because
arbitrary stored keys are the feature being demonstrated.
Settings persist at
`$AGENTS_CORE_HOME/plugin-settings/reference-python.json`
(mode 0600, 64 KiB cap).

## Try it

Local CLI manager (settings work; daemon host calls do not):

```bash
agents plugin call reference-python echo '{"hello":"world"}'
# {"echo": {"hello": "world"}}

agents plugin call reference-python settings-set '{"values":{"theme":"dark"}}'
agents plugin settings get reference-python
# {"notifyOnAttention": true, "theme": "dark"}   (seed + merge)
```

Under the daemon, `daemon-info`, `list-agents`, and `notify`
tools work through `plugin.tool.call.request`, and hooks log
one enriched summary line each (`agents plugin logs
reference-python`). `agents plugin call` routes through the
daemon when it holds the home, so those tools work via the CLI
then; only a no-daemon local CLI manager returns `-32601`
"host services unavailable". That is expected, not a bug in the
plugin.

## Limits

- Tools are operator-only; agents never call them.
- Hook payloads have no finish state and no diff. For
  `agent.removed` enrichment finds nothing; the agent is gone.
- `agent.attention` reason is `Finished`, `Error`,
  `Permission`, or `""` (acknowledged/cleared).
- Handlers must finish inside the host timeouts (10s
  initialize, 30s tool/hook). `host_call` here times out at 10s.

## Troubleshooting

- Tool fails with `-32003`: the operator grant in config does
  not include the permission the tool/host method needs. The
  effective grant is manifest ∩ config.
- Settings seed not applied: a stored settings file already
  exists. Edit with `agents plugin settings set` or remove
  `$AGENTS_CORE_HOME/plugin-settings/reference-python.json`.
- Nothing in logs: hooks need the `workspace.read` grant and
  only fire under the daemon.

## Security

Trusted local code as the daemon user; permissions limit daemon
requests, they do not sandbox the process. `notify` can fan a
frame out to every admitted `daemon.read` session — grant
`daemon.manage` only to plugins you trust to do that. Do not
put secrets in manifest `env` (secret-bearing keys are
rejected) or in settings you would not keep in a 0600 file.
