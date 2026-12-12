# Docker

The image is the headless Rust core only: `agents`, `agents-daemon`,
and `agents-mcp` on a slim runtime, running as a non-root user. There
is no UI in the image; UI consumers connect to the daemon over
WebSocket or to the MCP server over stdio.

```bash
docker build -t agents-core .
docker run -d --name agents-core \
  -p 6767:6767 \
  -v agents-core-data:/data \
  -e PASEO_PASSWORD='change-me' \
  agents-core
```

State lives in the `/data` volume (`AGENTS_CORE_HOME=/data`):
`paseo.db`, agent records, and `daemon-auth.json`. Back up the volume,
not the container.

Auth is required. The daemon binds `0.0.0.0:6767` in the image and
refuses a non-loopback bind without `PASEO_PASSWORD` or a paired
credential already in the volume — a container started without a
password exits instead of serving unauthenticated. Pair a client with
`docker exec agents-core agents daemon pair` once it is running.
Never pass `--unsafe-disable-auth` in a container; it is loopback-only
and the daemon rejects it on a non-loopback bind.

Provider CLIs are not in the image. Providers handle their own auth
through their own CLI login, so mount or install the provider CLIs
your deployment uses, or run the daemon on the host where they are
already authenticated.
