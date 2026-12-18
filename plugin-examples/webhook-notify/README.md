# Webhook notify

POSTs agent lifecycle hooks to an HTTP endpoint as JSON. The
hook payload itself is enriched (`agent.state`/
`agent.attention` carry `{agentId, status, title, cwd,
workspaceId, provider, archived}`, attention adds `reason`;
`agent.removed` carries only `{agentId}`), but the posted
body stays minimal — event, agent id, reason, timestamp —
unless `includeAgent` is on, which enriches through
`host.agent.list` and adds the agent's
status/title/cwd/provider/model. A `send-test` tool posts a
test payload on demand.

Posted body:

```json
{
  "event": "agent.attention",
  "agentId": "…",
  "reason": "Finished",
  "sentAt": 1765000000,
  "agent": {
    "id": "…", "status": "idle", "title": "…", "cwd": "/…",
    "provider": "codex", "model": "…", "workspaceId": "…",
    "requiresAttention": true, "attentionReason": "finished"
  }
}
```

`agent` is omitted for `agent.removed` (the agent is already
gone) and when `includeAgent` is false. There is no finish
payload and no diff in any hook.

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only.

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "webhook-notify": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/webhook-notify",
      "enabled": true,
      "permissions": ["workspace.read", "daemon.read"],
      "settings": {
        "webhookUrl": "https://hooks.example.com/services/REPLACE-ME",
        "events": ["agent.attention", "agent.removed"]
      }
    }
  }
}
```

With the daemon running, run `agents plugin reload <id>` after
editing config (or restart the daemon); reload needs the daemon,
so without one the edited config applies on the next daemon start. The settings seed
applies on first start only; afterwards change settings with
`agents plugin settings set webhook-notify '{…}'` (takes effect
on the next hook, no restart).

## Settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `webhookUrl` | string | — (required) | https URL to POST to (http needs `allowInsecureHttp: true`). Redirects are not followed, so auth headers never leak to a redirect target. |
| `events` | string[] | all three hooks | Only deliver these hook names. |
| `includeAgent` | bool | `false` | Enrich via `host.agent.list`. Needs the `workspace.read` grant. |
| `timeoutSeconds` | number | `5` | Per-POST timeout, clamped to 0.5–10s. |
| `headers` | object | `{}` | Extra request headers (string values). |
| `allowInsecureHttp` | bool | `false` | Allow a plain-http `webhookUrl` (local receivers only; the payload and headers travel in cleartext). |

Unknown settings keys fail closed (`-32602`, naming the key and the known set) instead of being ignored, so a typo cannot silently fall back to a default.

## Try it

```bash
agents plugin call webhook-notify send-test '{"message":"hello"}'
```

Expected output, compacted (endpoint reachable):

```json
{"ok": true, "delivered": true, "status": 200, "event": "test"}
```

A non-2xx endpoint returns `{"ok": false, "delivered": false,
"status": <code>, …}`; an unreachable one returns `ok: false`
with an `error` string. Delivery is one attempt, no retries —
hooks are notifications, not a delivery guarantee, and the host
drops hook events when its bounded queue (64) is full.

## Troubleshooting

- `settings.webhookUrl is not configured`: seed settings in
  config before first start, or set them with
  `agents plugin settings set`.
- Hooks never arrive: hooks only fire under the daemon, and
  delivery requires the `workspace.read` grant. Check the
  `events` filter.
- Payload has no `agent`: `includeAgent` is false, the grant
  lacks `workspace.read`, or the event is `agent.removed`.
  Enrichment failures are logged (`agents plugin logs
  webhook-notify`) and delivery continues without it.
- Endpoint rejects the body: adapt `deliver()` in `plugin.py`
  to your service's shape (Slack/Discord want a `text`/
  `content` field, for example).

## Security

The webhook URL and any auth header live in the plugin settings
file (mode 0600); the plugin logs only the URL's host, never
the full URL, because webhook URLs commonly carry a secret
path or query token. Payloads include agent titles and working
directories — point this only at endpoints you trust with that.
The plugin is trusted local code; permissions do not sandbox
its network access.
