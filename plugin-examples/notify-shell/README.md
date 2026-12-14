# Notify (shell)

The any-language proof in POSIX sh: an `agent.attention` hook
and a `notify` tool, both sending `host.notification.send`
frames, with no jq and no JSON parser. Fields are extracted
with `sed` and sanitized before being written back into JSON.

Read the header comment in `plugin.sh` before copying this:
host-call correlation here is **sequential** — after sending
`host.notification.send` the script reads the next line as the
reply, so a host request arriving during that wait is consumed
and lost. The Python examples avoid this with a reader thread
and a pending-id map. Shell is fine for one outstanding host
call and short handlers; outgrow it and copy
[../reference-python](../reference-python/).

Protocol: [docs/plugins.md](../../docs/plugins.md).

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "notify-shell": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/notify-shell",
      "enabled": true,
      "permissions": ["workspace.read", "daemon.manage"]
    }
  }
}
```

`workspace.read` is required for hook delivery;
`daemon.manage` for `host.notification.send`. Restart the
daemon after editing config.

## Settings

None. This plugin ignores settings (parsing them in sh is
exactly the kind of thing to not do).

## Try it

Under the daemon, an agent raising attention
(`Finished`/`Error`/`Permission`) fans a `plugin.notification`
frame out to admitted `daemon.read` sessions, and
`agents plugin logs notify-shell` shows
`agent.attention agentId=… reason=…`. The empty-reason
acknowledge event is skipped.

The tool, through the daemon RPC `plugin.tool.call.request`:

```json
{ "pluginId": "notify-shell", "tool": "notify",
  "arguments": { "title": "hello", "body": "from shell" } }
```

Expected result: `{"sent": true, "status": "sent"}` (or
`deduplicated` / `rate_limited` — the host deduplicates a
repeated key for 60s and caps 30 sends/minute/plugin).

Via the local CLI the same call returns
`{"sent": false, "error": "host services unavailable"}`: the
CLI plugin manager has no daemon host. Expected, not a bug.

## Limits

- Hook payload is `{agentId, reason}` only — no title, status,
  or diff, and no enrichment (that needs `host.agent.list`
  plus a real JSON parser).
- Extracted values with escaped quotes or non-ASCII text are
  mangled by the sanitizer (kept: letters, digits, space, and
  `_.:/@+-`, max 120 chars). Titles are best-effort.
- One outstanding host call at a time; see above.

## Troubleshooting

- No notifications: hooks only fire under the daemon and need
  the `workspace.read` grant; sending needs `daemon.manage`.
  A missing grant surfaces in the log as
  `host.notification.send failed: permission denied…`.
- `sent: false, status: deduplicated`: same dedupe key inside
  60s. Wait, or change the agent/key.
- Plugin fails to start: `sh` must be on `PATH`; check
  `agents plugin ls` stderr and the daemon log.

## Security

Values written into JSON are sanitized to a safe character set,
and nothing is ever evaluated by the shell (`eval` is not
used; extracted strings are data). The plugin still runs as
the daemon user with no sandbox — a shell plugin is trusted
code like any other.
