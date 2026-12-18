# Auto-check

Runs an operator-configured check command (tests, lint, type
check) when an agent goes idle, logs the result, and optionally
sends a `host.notification.send` frame on failure. Tools:
`run-check` (run now in a directory) and `last-result`.

There is no "agent finished" hook and no diff payload. The
signal is `agent.state`, whose payload already carries
`{agentId, status, title, cwd, workspaceId, provider,
archived}` (fields present when a snapshot exists); this
plugin still enriches through `host.agent.list` for the
activity stamp it deduplicates on, and the check runs when
the listed status is in `triggerStatuses` (default
`["idle"]`). Idle means the agent is not running — it is not proof a turn finished cleanly, and
it can also mean the agent is waiting on you. `agent.state`
fires on every state write, so runs are deduplicated per agent
on its activity stamp: one idle period, one check.

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only.

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "auto-check": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/auto-check",
      "enabled": true,
      "permissions": ["workspace.read", "workspace.write", "daemon.read", "daemon.manage"],
      "settings": {
        "command": ["cargo", "test", "--quiet"],
        "allowedRoots": ["/home/you/projects"],
        "triggerStatuses": ["idle"],
        "timeoutSeconds": 20,
        "notifyOnFailure": true
      }
    }
  }
}
```

With the daemon running, run `agents plugin reload <id>` after
editing config (or restart the daemon); reload needs the daemon,
so without one the edited config applies on the next daemon start. The settings seed
applies on first start only; afterwards use
`agents plugin settings set auto-check '{…}'`.

## Settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `command` | string[] | — (required) | Check argv, spawned directly, never through a shell. |
| `allowedRoots` | string[] | — (required) | The check only runs in directories under one of these roots. |
| `triggerStatuses` | string[] | `["idle"]` | Agent statuses that trigger a run (`initializing`, `idle`, `running`, `error`, `closed`). |
| `timeoutSeconds` | number | `20` | Kill the check after this long, clamped to 1–25s (host hook timeout is 30s). |
| `notifyOnFailure` | bool | `true` | Notify via `host.notification.send` when the check fails. Needs `daemon.manage`. |

Unknown settings keys fail closed (`-32602`, naming the key and the known set) instead of being ignored, so a typo cannot silently fall back to a default.

## Try it

```bash
agents plugin call auto-check run-check '{"cwd":"/home/you/projects/my-repo"}'
```

Expected output shape:

```json
{
  "agentId": null,
  "cwd": "/home/you/projects/my-repo",
  "command": ["cargo", "test", "--quiet"],
  "exitCode": 0,
  "passed": true,
  "timedOut": false,
  "durationMs": 1234,
  "finishedAt": 1765000000,
  "outputTail": "…last 8000 chars of stdout+stderr…"
}
```

`agents plugin call auto-check last-result` returns the most
recent result from this process. Under the daemon the same run
happens automatically on idle; watch
`agents plugin logs auto-check`.

## Troubleshooting

- `settings.command must be a non-empty argv array` /
  `settings.allowedRoots must list…`: both are required; seed
  them before first start or set them via plugin settings.
- Check never triggers: hooks only fire under the daemon and
  need the `workspace.read` grant; the agent's cwd must be
  under `allowedRoots`; the status must be in
  `triggerStatuses`. A cwd outside the allowlist raises an
  error in the hook, visible in the daemon log.
- `timedOut: true`: raise `timeoutSeconds` (max 25) or make
  the command faster. Long suites do not fit the 30s hook
  budget — run a fast subset here and the full suite in CI.
- Check runs more than once per turn: the agent's activity
  stamp changed between state writes. That is the dedupe key
  doing its job; tighten `triggerStatuses` if needed.

## Security

The command comes from operator settings only — never from the
agent, the hook payload, or tool arguments — and runs as argv
with no shell. `allowedRoots` bounds where it runs; the
`run-check` tool additionally requires the caller's
`workspace.write`. The check itself runs as the daemon user
with the plugin's environment (daemon secrets stripped), so
treat the configured command as code you run yourself.
