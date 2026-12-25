# Notify (shell)

The any-language proof in POSIX sh: an `agent.attention` hook
and a `notify` tool, both sending `host.notification.send`
frames, with no jq and no JSON parser. Fields are extracted
with a small `awk` scanner and sanitized before being written
back into JSON.

Read the header comment in `plugin.sh` before copying this:
host-call correlation here is **sequential** — after sending
`host.notification.send` the script reads the next line as the
reply, so a host request arriving during that wait is consumed
and lost (it is reported as an unexpected reply, never
mistaken for a sent notification). The Python examples avoid
this with a reader thread and a pending-id map. Shell is fine
for one outstanding host call and short handlers; outgrow it
and copy [../reference-python](../reference-python/).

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
`daemon.manage` for `host.notification.send`. With the daemon
running, run `agents plugin reload notify-shell` after editing
config; reload needs the daemon.

## Settings

None. This plugin ignores settings (parsing them in sh is
exactly the kind of thing to not do).

## Try it

Under the daemon, an agent raising attention
(`Finished`/`Error`/`Permission`) fans a `plugin.notification`
frame out to admitted `daemon.read` sessions, and
`agents plugin logs notify-shell` shows
`agent.attention agentId=… reason=… status=…`. The
empty-reason acknowledge event is skipped, as is any other
hook or reason.

The hook payload is enriched: `{agentId, reason}` plus, when
a snapshot exists, `{status, title, cwd, workspaceId,
provider, archived}`. This plugin uses `status` and `title`
in the notification body (`agent … reason … status … title
…`) and ignores the rest; no `host.agent.list` call-back is
needed for them. There is still no diff (no from/to
transition).

The tool, through the daemon RPC `plugin.tool.call.request`:

```json
{ "pluginId": "notify-shell", "tool": "notify",
  "arguments": { "title": "hello", "body": "from shell" } }
```

Expected result: `{"sent": true, "status": "sent"}` (or
`deduplicated` / `rate_limited` — the host deduplicates a
repeated key for 60s and caps 30 sends/minute/plugin).

Via the CLI with the daemon holding the home the call routes
through the daemon and works; only a no-daemon local CLI
manager returns `{"sent": false, "error": "host services
unavailable"}`. Expected, not a bug.

## Limits

- Extracted values are sanitized (kept: letters, digits,
  space, and `_.:/@+-`, max 120 chars), so non-ASCII text and
  punctuation are mangled or dropped. Titles are best-effort.
  A title that sanitizes to empty is rejected as missing.
- The awk scanner fails closed past 64 nested containers: a
  field buried after deeper nesting reads as absent rather
  than being guessed at.
- One outstanding host call at a time; see above.
- Requires `sh` and a POSIX `awk` on `PATH`. No jq.

## Troubleshooting

- No notifications: hooks only fire under the daemon and need
  the `workspace.read` grant; sending needs `daemon.manage`.
  A missing grant surfaces in the log as
  `host.notification.send failed: permission denied…`.
- `sent: false, status: deduplicated`: same dedupe key inside
  60s. Wait, or change the agent/key.
- Plugin fails to start: `sh` and `awk` must be on `PATH`;
  check `agents plugin ls` stderr and the daemon log.

## Security

Tool arguments and the enriched hook `title` are
caller/agent-controlled, so nothing is matched by substring
anywhere in a line — a nested
`{"method":"shutdown","id":1,"title":"x"}` inside arguments
must not shut the plugin down, steal the response id, or
replace the real title:

- Dispatch and the request id come only from the anchored
  envelope prefix the host emits,
  `{"jsonrpc":"2.0","id":<digits>,"method":"…","params":…`
  (shutdown is the id-less variant). A line that does not
  start exactly like that is ignored, with no response.
- Params fields are read by exact path
  (`params.arguments.title`, `params.payload.reason`, …)
  through an awk recursive-descent scanner that tracks
  object nesting, arrays, strings, and escapes. Same-named
  keys nested deeper, inside arrays, or inside string values
  do not match; a non-string value at the path reads as
  absent.
- The host reply must carry the anchored prefix for the
  outstanding call id, and `status`/`message` are read by
  exact path (`result.status` / `error.message`). A reply
  for another id, or an interleaved host request, is an
  unexpected reply — never a sent notification.
- Only `agent.attention` with reason
  `Finished`/`Error`/`Permission` notifies.
- Values written into JSON or logs are sanitized to a safe
  character set, raw input lines are never logged, and
  nothing is ever evaluated by the shell (`eval` is not used;
  extracted strings are data).

The plugin still runs as the daemon user with no sandbox — a
shell plugin is trusted code like any other.
