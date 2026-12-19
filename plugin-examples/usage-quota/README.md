# Usage quota

A contributed usage source (`quota`) with manual bookkeeping:
the operator records usage, the plugin reports used vs limit.
It shows the usage-source shape — `usageSources` in the
`initialize` result, `plugin.usage.check` returning one settled
report object, the host stamping `pluginId`/`sourceId` — plus
persisted counters in the plugin's own settings.

This does not read any provider's billing. To report real
numbers, replace `report()` with a call to your provider's
usage API and keep the returned shape.

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only.

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "usage-quota": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/usage-quota",
      "enabled": true,
      "permissions": ["daemon.read", "daemon.manage"],
      "settings": {
        "label": "Team quota",
        "used": 0,
        "limit": 1000,
        "unit": "requests",
        "resetsAt": "2027-01-01T00:00:00Z"
      }
    }
  }
}
```

With the daemon running, run `agents plugin reload <id>` after
editing config (or restart the daemon); reload needs the daemon,
so without one the edited config applies on the next daemon start. The settings seed
applies on first start only; afterwards the counters live in
`$AGENTS_CORE_HOME/plugin-settings/usage-quota.json` and change
through the tools below or `agents plugin settings set`.

## Settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `label` | string | `"Manual quota"` | Report label. |
| `used` | number | `0` | Recorded usage. |
| `limit` | number | `0` | Quota limit; `0` means no limit configured (`usedPercent`/`remaining` are `null`). |
| `unit` | string | `"units"` | Unit label. |
| `resetsAt` | string | `null` | Passed through unchanged. |

Unknown settings keys fail closed (`-32602`, naming the key and the known set) instead of being ignored, so a typo cannot silently fall back to a default.

## Try it

```bash
agents plugin usage check usage-quota quota
```

Expected output, compacted (the CLI pretty-prints; the host stamps `pluginId`/`sourceId`):

```json
{
  "label": "Team quota", "used": 0, "limit": 1000,
  "unit": "requests", "remaining": 1000, "usedPercent": 0.0,
  "resetsAt": "2027-01-01T00:00:00Z", "exhausted": false,
  "pluginId": "usage-quota", "sourceId": "quota"
}
```

```bash
agents plugin call usage-quota record-usage '{"amount": 25}'
agents plugin usage reports        # all sources, all plugins
agents plugin call usage-quota reset-usage '{}'
```

`record-usage`/`reset-usage` persist through
`host.settings.set`, so the new value survives restarts and is
visible to the daemon's `usage.list_reports.request`.

## Limits

- One usage check answers inside the host's 30s timeout;
  listing reports across all sources has one 60s total
  deadline, after which an unfinished source yields an
  error entry instead of holding the list open.
- Manual numbers only; nothing measures real consumption.
- Read-modify-write is locked within the plugin process, so
  concurrent `record-usage` calls through the daemon do not
  lose increments; a second process (local CLI manager)
  writing the same settings can still race (last write
  wins). Fine for a quota display, not for billing.
- Tools are operator-only; agents cannot record usage.

## Troubleshooting

- Report shows `usedPercent: null`: `limit` is unset or `0`.
- Seed values not applied: settings were already stored.
  Inspect with `agents plugin settings get usage-quota`.
- `record-usage` fails with `-32003`: the grant lacks
  `daemon.manage` (needed for `host.settings.set`).

## Security

Counters are operator data in a 0600 settings file. Grant
`daemon.manage` only if you want this plugin to persist state;
without it the source still reports, but recording fails.
