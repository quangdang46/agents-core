# Provider template

A contributed agent provider (`template`) with settled status,
catalog, and session run. Copy it and replace `run_session()`
with a real API call.

Honest scope: a contributed provider is an **operator
surface**, not part of the agent lifecycle. It does not join
the built-in provider registry, `session run` creates no agent
record, nothing streams, and the result is one settled object
returned inside the host's 540s session-run timeout (status
and catalog keep the 30s prompt timeout). If you need a
provider agents can actually run on, that is a built-in
provider (docs/providers.md), not a plugin.

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only.

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "provider-template": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/provider-template",
      "enabled": true,
      "permissions": ["daemon.read"],
      "settings": {
        "label": "Acme",
        "models": [
          { "id": "acme-1", "label": "Acme 1" },
          { "id": "acme-1-mini", "label": "Acme 1 Mini" }
        ],
        "replyPrefix": "acme reply: "
      }
    }
  }
}
```

With the daemon running, run `agents plugin reload <id>` after
editing config (or restart the daemon); reload needs the daemon,
so without one the edited config applies on the next daemon start. The settings seed
applies on first start only; afterwards use
`agents plugin settings set provider-template '{…}'`.

## Settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `label` | string | `"Template provider"` | Status label. |
| `models` | object[] | two template models | Catalog models; each needs a string `id`. Ids are provider-owned and passed through unchanged. |
| `modes` | object[] | `[{id: "default"}]` | Catalog modes. |
| `replyPrefix` | string | `"template reply: "` | Prefix for the template session reply. |

Unknown settings keys fail closed (`-32602`, naming the key and the known set) instead of being ignored, so a typo cannot silently fall back to a default.

## Try it

```bash
agents plugin provider status provider-template template
# {"status": "ready", "label": "Acme", "models": ["acme-1", "acme-1-mini"],
#  "checkedAt": 1765000000, "pluginId": "provider-template", "providerId": "template"}

agents plugin provider catalog provider-template template
# {"models": [{"id": "acme-1", "label": "Acme 1"}, …], "modes": [{"id": "default"}],
#  "pluginId": "provider-template", "providerId": "template"}

agents plugin provider session-run provider-template template \
  '{"prompt":"hello","model":"acme-1"}'
# {"status": "completed", "text": "acme reply: hello", "model": "acme-1",
#  "mode": "default", "cwd": null, "pluginId": "provider-template",
#  "providerId": "template", "sessionId": "…"}
```

The host mints `sessionId` and stamps
`pluginId`/`providerId`/`sessionId`. The request shape is
`{prompt, cwd?, model?, mode?}`; `prompt` is required. An
unknown `model` is an explicit error, not a silent fallback.

## Making it real

Replace `run_session()` in `plugin.py`: call your API with
`urllib`, map the response to `{status, text}`, and return
errors as JSON-RPC errors with a useful message. Keep the call
inside the 540s host session-run timeout (status/catalog:
30s). Read any API key from a file path
named in settings — manifest `env` rejects secret-bearing keys
and the daemon strips its own secrets from the plugin
environment, so there is no supported way to inject a secret
through config. A key file you own (0600) is the pattern.

## Troubleshooting

- `unknown provider`: the second argument is the contributed
  provider id (`template`), not the plugin id.
- Status/catalog/session is an explicit error: the matching
  `hasStatus`/`hasCatalog`/`hasSession` capability was not
  advertised in `initialize`.
- Catalog rejects malformed models/modes: every entry needs
  a string `id`, and a wrong-typed or empty list is an
  explicit `-32602` error, never a silent default.

## Security

Session run is `daemon.manage` plus the provider's permissions
on the daemon RPC. Whatever `run_session()` does with `prompt`
and `cwd` runs as the daemon user — validate `cwd` before
reading files from it, and never interpolate the prompt into a
shell command.
