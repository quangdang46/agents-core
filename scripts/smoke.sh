#!/bin/sh
# Reproducible smoke: daemon (scratch home/port) + mock agent +
# echo plugin + MCP tools/list + both runnable examples (embedded
# Rust, daemon-client Python). No network, no real providers.
set -eu
cd "$(dirname "$0")/.."
HOME_DIR="$(mktemp -d)"
PORT="${AGENTS_SMOKE_PORT:-16767}"
trap 'kill ${DAEMON_PID:-} 2>/dev/null || true; rm -rf "$HOME_DIR"' EXIT
"${CARGO:-cargo}" build -q -p agents-cli -p agents-mcp -p agents-daemon
BIN=target/debug/agents
mkdir -p "$HOME_DIR/plugins"
cat > "$HOME_DIR/config.json" <<EOF
{"pluginsEnabled":true,"plugins":{"echo-python":{"source":"directory","path":"$PWD/plugin-examples/echo-python","enabled":true}}}
EOF
AGENTS_CORE_HOME="$HOME_DIR" "$BIN" daemon start --port "$PORT" &
DAEMON_PID=$!
# Poll readiness instead of a fixed sleep: slow CI made the
# fixed 2s flaky, fast machines wasted it. `status` alone is
# not readiness — it falls back to a local read and exits 0
# with no daemon at all, so the poll raced the daemon's
# local-credential write and the client step flaked. Wait
# for the credential file only a running daemon writes.
i=0
until [ -s "$HOME_DIR/local-credential" ] && \
    AGENTS_CORE_HOME="$HOME_DIR" AGENTS_DAEMON_URL="ws://127.0.0.1:$PORT" \
    "$BIN" --json status >/dev/null 2>&1; do
  i=$((i + 1))
  if [ "$i" -ge 100 ]; then
    echo "daemon did not become ready" >&2
    exit 1
  fi
  sleep 0.2
done
AGENTS_CORE_HOME="$HOME_DIR" "$BIN" --json status
# Daemon-client home-resolution parity with the core
# (examples/test_daemon_client.py mirrors resolve_home_from_env).
"${PYTHON:-python3}" -m unittest discover -s examples -p 'test_*.py'
# Daemon-client example (Python stdlib): hello with the local
# credential + agent.list.request against the smoke daemon.
"${PYTHON:-python3}" examples/daemon-client.py "ws://127.0.0.1:$PORT" --home "$HOME_DIR" | grep -q '"agents"'
# Embedded example: in-process core + mock agent, exact reply.
"${CARGO:-cargo}" run -q -p agents-core --example embedded | grep -qx 'Mock reply to: Say hello'
AGENTS_CORE_HOME="$HOME_DIR" "$BIN" plugin validate plugin-examples/echo-python
AGENTS_CORE_HOME="$HOME_DIR" "$BIN" --json plugin ls
AGENTS_CORE_HOME="$HOME_DIR" AGENTS_DAEMON_URL="ws://127.0.0.1:$PORT" "$BIN" run "smoke" --provider mock --cwd "$PWD"
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"smoke","version":"0"}}}' \
  '{"jsonrpc":"2.0","method":"notifications/initialized"}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  | AGENTS_CORE_HOME="$HOME_DIR" target/debug/agents-mcp --home "$HOME_DIR" | grep -q send_agent_message
echo "smoke ok"
