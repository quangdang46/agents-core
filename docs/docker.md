# Docker

The image is the headless Rust core only: `agents`, `agents-daemon`,
and `agents-mcp` on a slim runtime, running as a non-root user. There
is no UI in the image; UI consumers connect to the daemon over
WebSocket or to the MCP server over stdio.

Create `agents-core.env` first with a `AGENTS_CORE_PASSWORD` entry
(see below), then:

```bash
docker build -t agents-core .
docker run -d --name agents-core \
  -p 127.0.0.1:6767:6767 \
  -v agents-core-data:/data \
  --env-file agents-core.env \
  agents-core
```

Put the password in `agents-core.env` as a `AGENTS_CORE_PASSWORD` entry
(keep it out of shell history and process listings). The port
publish above binds host loopback only: direct WebSocket is
plaintext, so reaching the daemon from another machine needs a
tunnel or TLS-terminating proxy, not a wider publish.

State lives in the `/data` volume (`AGENTS_CORE_HOME=/data`), including
`agents-core.db`, agent records, `daemon-auth.json`, `config.json`,
`local-credential`, `projects/`, and `schedules/`. Back up the volume,
not the container.

Auth is required. The daemon binds `0.0.0.0:6767` in the image and
refuses a non-loopback bind without `AGENTS_CORE_PASSWORD` or a paired
credential already in the volume — a container started without a
password exits instead of serving unauthenticated. Pair a client
once it is running:

```bash
docker exec agents-core agents daemon pair --permissions viewer
```

Warning: a bare `agents daemon pair` (no `--permissions`) grants the
full **owner** preset — every permission, including `access.manage`
and `daemon.manage` — to whoever redeems the code. That is the local
CLI default (filesystem access to the daemon home is owner-equivalent
trust), and it differs from the RPC `daemon.auth.pairing.create`
default of viewer. Pass `--permissions viewer` or
`--permissions operator` (or an explicit list) unless the paired
client really needs full control. The code is single-use and expires
after 600 seconds by default (`--ttl-secs`, max 3600). See
[permissions.md](permissions.md#pairing-grants-and-defaults).
Never pass `--unsafe-disable-auth` in a container; it is loopback-only
and the daemon rejects it on a non-loopback bind.

Provider CLIs are not in the image. Providers handle their own auth
through their own CLI login, so mount or install the provider CLIs
your deployment uses, or run the daemon on the host where they are
already authenticated. `python3` is not in the image either (the
runtime layer is Debian slim plus `ca-certificates` and `git`), so
the Python plugin examples under `plugin-examples/` — and any
Python plugin — cannot run in the stock image: build a derived
image that installs `python3` (and copies the plugin in), or use a
plugin whose interpreter the image has, such as the POSIX sh
`notify-shell` example.

## Lifecycle

Stop and restart keep the volume, so state (agents, schedules,
paired credentials, config) survives; only the container goes
away. `docker stop` sends SIGTERM, which the daemon handles as a
clean shutdown.

```bash
docker stop agents-core        # clean shutdown (SIGTERM)
docker start agents-core       # same container, same volume
docker restart agents-core     # stop + start
docker rm agents-core          # remove the container, keep the volume
```

Add `--restart unless-stopped` to the `docker run` above if the
daemon should come back after a host reboot; it is not set by
default. Removing the volume (`docker volume rm
agents-core-data`) is the destructive operation: it deletes the
whole core home, including paired credentials and the persisted
password hash.

Logs go to the container's stderr:

```bash
docker logs --tail 100 agents-core
docker logs -f agents-core
```

The image carries a `HEALTHCHECK` that probes whether port 6767
accepts a TCP connection (every 30s, 3 retries). It proves the
daemon process is listening, not that auth or any RPC works:

```bash
docker inspect --format '{{.State.Health.Status}}' agents-core
```

## Upgrade

There is no published image or release channel yet, so an upgrade
is a rebuild from a newer checkout, then a new container on the
same volume and env file:

```bash
git pull
docker build -t agents-core .
docker stop agents-core
docker rm agents-core
docker run -d --name agents-core \
  -p 127.0.0.1:6767:6767 \
  -v agents-core-data:/data \
  --env-file agents-core.env \
  agents-core
```

Tag the previous image before rebuilding (`docker tag agents-core
agents-core:prev`) if you want a rollback target; rolling back is
the same stop/rm/run sequence with the old tag. State-format
changes, when they happen, are called out in the repo docs for
that change — do not assume an older binary can read a newer
home.

## Backup and restore

Back up the `/data` volume, not the container. Stop the daemon
first so the SQLite timeline store and agent records are
consistent in the archive. The archive contains credentials
(`daemon-auth.json`, the persisted password hash,
`local-credential`) and prompts, so store it like a secret:

```bash
docker stop agents-core
docker run --rm \
  -v agents-core-data:/data:ro \
  -v "$PWD":/backup \
  alpine tar czf /backup/agents-core-data.tar.gz -C /data .
docker start agents-core
```

Restore into an empty volume (the tar image above is any image
with `tar`; it is pulled from its registry, unlike agents-core
itself, which is built locally):

```bash
docker volume create agents-core-data
docker run --rm \
  -v agents-core-data:/data \
  -v "$PWD":/backup:ro \
  alpine tar xzf /backup/agents-core-data.tar.gz -C /data
# then docker run the daemon as in the quick start above
```

The restored `local-credential` is per-run: the daemon rewrites
it on startup, so clients should read the current file rather
than one captured in a backup. Paired credentials and the
password hash do carry over.
