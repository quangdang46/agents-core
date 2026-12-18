# Tunnel SSH

A contributed tunnel provider (`ssh`) that really forwards TCP.
Two modes, chosen by settings:

- **`local`** (default): the plugin binds a loopback listener and
  forwards each connection to the target with a socket thread.
  No external service, works out of the box — open returns a
  `http://127.0.0.1:<port>` URL and bytes flow to the target
  until close. Use it to rebind a service onto a stable local
  port, or as the skeleton for your own provider.
- **`ssh`**: the plugin spawns `ssh -N -L listen:target sshHost`
  (argv list, never a shell), so the target is reached as seen
  from the SSH host — e.g. a service bound to that host's
  loopback. Requires `settings.sshHost`; without it, open fails
  with a clear error and spawns nothing.

It shows the tunnel-provider shape — `tunnelProviders` in the
`initialize` result, `plugin.tunnel.status/open/close` returning
settled objects, the host minting `exposureId` and stamping
`pluginId`/`providerId`/`exposureId` — plus target validation,
exposure bookkeeping, and child-process cleanup on close and on
plugin shutdown.

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only (plus the system `ssh` in ssh mode).

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "tunnel-ssh": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/tunnel-ssh",
      "enabled": true,
      "permissions": ["daemon.read", "daemon.manage"],
      "settings": { "mode": "local" }
    }
  }
}
```

For ssh mode, seed `"settings": { "mode": "ssh", "sshHost":
"user@host" }` instead (`sshHost` may be an `~/.ssh/config`
alias). With the daemon running, run `agents plugin reload <id>`
after editing config (or restart the daemon); reload needs the daemon,
so without one the edited config applies on the next daemon
start; the settings
seed applies on first start only, afterwards change settings
with `agents plugin settings set tunnel-ssh '{...}'` — the
plugin re-reads them on every status/open.

## Settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `mode` | string | `"local"` | `"local"` or `"ssh"`. |
| `listenHost` | string | `"127.0.0.1"` | Bind address for the forwarded port. Loopback unless you mean to publish on the LAN. |
| `listenPort` | number | `0` (any free port) | Fixed forwarded port. In ssh mode a free port is probed when unset. |
| `allowedTargetHosts` | string[] | `["127.0.0.1", "localhost"]` | Target-host allowlist. In ssh mode the host is resolved from the SSH host's side, so loopback means that host's loopback. |
| `sshHost` | string | unset | ssh mode only: hostname, `user@host`, or config alias. Flags/spaces/metacharacters are refused. |
| `sshPort` | number | unset (22) | ssh mode only: SSH server port (`-p`). |

Unknown settings keys fail closed (`-32602`, naming the key and the known set) instead of being ignored, so a typo cannot silently fall back to a default.

## Try it

Tunnel commands are daemon-backed, so the daemon must be running
with the config above. Start any local service first, e.g.
`python3 -m http.server 3000`, then:

```bash
agents plugin tunnel status tunnel-ssh ssh
agents plugin tunnel open tunnel-ssh ssh --id web --host 127.0.0.1 --port 3000 --label "Web dev" --slug web
```

Expected output, compacted (the CLI prints this value directly,
no wrapper envelope; the host stamps
`pluginId`/`providerId`/`exposureId`, the port varies):

```json
{
  "status": "ready", "mode": "local",
  "url": "http://127.0.0.1:54321",
  "listenHost": "127.0.0.1", "listenPort": 54321,
  "target": {"id": "web", "host": "127.0.0.1", "port": 3000,
             "label": "Web dev", "slug": "web"},
  "pluginId": "tunnel-ssh", "providerId": "ssh",
  "exposureId": "exp-1"
}
```

The forward is real: `curl http://127.0.0.1:54321/` returns the
target service's response. Close it with the minted id:

```bash
agents plugin tunnel close tunnel-ssh ssh exp-1
```

After close the forwarded port refuses connections, and
`status` lists no exposures. `--port` outside 1..=65535 is
refused by the CLI parser; a blank `--label`/`--slug` is refused
by the manager; a slug must match `[a-z0-9][a-z0-9-]*` and be
unique among open exposures (this plugin's rule).

## Limits

- TCP only, one target per exposure. No TLS termination, no
  hostname routing — `slug` is bookkeeping, not a vhost.
- IPv6 literal targets are refused (`host` is a hostname or
  IPv4 address); use a hostname that resolves.
- ssh mode is key/agent auth only (`BatchMode=yes`), with your
  normal host-key checking. It probes the forwarded port once
  before reporting ready, so the target sees one empty
  connection per open.
- Exposures live in the plugin process: a plugin restart or
  daemon shutdown closes every forward (and terminates ssh
  children). Nothing is persisted.

## Troubleshooting

- `ssh mode requires settings.sshHost`: mode is `ssh` but no
  host is configured. Set it, or switch back to `local`.
- `target.host ... is not in settings.allowedTargetHosts`: add
  the host to the allowlist deliberately; the default is
  loopback-only.
- `ssh exited ...`: the tail of ssh's stderr is in the message
  (auth failure, unknown host key, forward refused). Reproduce
  with the same `ssh -N -L ...` command by hand.
- `cannot listen on ...`: `listenPort` is taken; unset it to
  take any free port.

## Security

Opening an exposure publishes a target, so the provider requires
the `daemon.manage` grant (on top of the daemon RPC gate).
Defaults stay local: loopback listener, loopback-only targets.
Widening `listenHost` or `allowedTargetHosts` is publishing —
do it on purpose. `sshHost` is validated and passed as one argv
entry; settings are operator data, but a hostile value still
cannot become a flag or a shell command.
