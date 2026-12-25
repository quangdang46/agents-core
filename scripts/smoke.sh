#!/bin/sh
# Reproducible smoke: daemon (scratch home/port) + mock agent +
# echo plugin + MCP tools/list + both runnable examples (embedded
# Rust, daemon-client Python). No network, no real providers.
set -eu
cd "$(dirname "$0")/.."
HOME_DIR="$(mktemp -d)"
PORT="${AGENTS_SMOKE_PORT:-16767}"
# Stop the daemon and wait for it to exit before removing
# the scratch home: the daemon's final WAL checkpoint runs
# during shutdown, and deleting the home first makes it
# fail with "unable to open database file", which looks
# like a product failure in smoke output. SIGTERM first,
# SIGKILL only if the daemon ignores it for ~10s.
cleanup() {
  if [ -n "${SUB_PID:-}" ]; then
    kill "$SUB_PID" 2>/dev/null || true
  fi
  if [ -n "${DAEMON_PID:-}" ]; then
    kill "$DAEMON_PID" 2>/dev/null || true
    i=0
    while kill -0 "$DAEMON_PID" 2>/dev/null; do
      i=$((i + 1))
      if [ "$i" -ge 50 ]; then
        kill -9 "$DAEMON_PID" 2>/dev/null || true
        break
      fi
      sleep 0.2
    done
    wait "$DAEMON_PID" 2>/dev/null || true
  fi
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT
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
# Daemon-client --create --prompt: create + subscribe + prompt
# against the smoke daemon, streamed until turn_completed.
"${PYTHON:-python3}" examples/daemon-client.py "ws://127.0.0.1:$PORT" --home "$HOME_DIR" \
  --create --provider mock --cwd "$PWD" --prompt "smoke create" --timeout 30 > "$HOME_DIR/create.jsonl"
grep -q '"accepted": true' "$HOME_DIR/create.jsonl"
grep -q 'Mock reply to' "$HOME_DIR/create.jsonl"
grep -q ': smoke create' "$HOME_DIR/create.jsonl"
grep -q '"type": "turn_completed"' "$HOME_DIR/create.jsonl"
# Embedded example: in-process core + mock agent, exact reply.
"${CARGO:-cargo}" run -q -p agents-core --example embedded > "$HOME_DIR/embedded.out"
grep -qx 'Mock reply to: Say hello' "$HOME_DIR/embedded.out"
grep -qx 'stream events: 4' "$HOME_DIR/embedded.out"
AGENTS_CORE_HOME="$HOME_DIR" "$BIN" plugin validate plugin-examples/echo-python
AGENTS_CORE_HOME="$HOME_DIR" "$BIN" --json plugin ls
AGENTS_CORE_HOME="$HOME_DIR" AGENTS_DAEMON_URL="ws://127.0.0.1:$PORT" "$BIN" --json run "smoke" --provider mock --cwd "$PWD" > "$HOME_DIR/run.json"
grep -q 'Mock reply to: smoke' "$HOME_DIR/run.json"
AGENT_ID="$("${PYTHON:-python3}" -c 'import json,sys; print(json.load(open(sys.argv[1]))["agentId"])' "$HOME_DIR/run.json")"
# Daemon-client --subscribe: ack first, then fan-out events.
# Poll for the ack line before triggering the next turn so
# the subscription is live when the event fires (no race),
# then require at least one streamed event for the agent.
"${PYTHON:-python3}" examples/daemon-client.py "ws://127.0.0.1:$PORT" --home "$HOME_DIR" \
  --subscribe "$AGENT_ID" --max-events 1 --timeout 30 > "$HOME_DIR/events.jsonl" &
SUB_PID=$!
i=0
until grep -q '"subscribed": true' "$HOME_DIR/events.jsonl" 2>/dev/null; do
  i=$((i + 1))
  if [ "$i" -ge 100 ]; then
    echo "subscribe ack did not arrive" >&2
    kill "$SUB_PID" 2>/dev/null || true
    exit 1
  fi
  sleep 0.2
done
AGENTS_CORE_HOME="$HOME_DIR" AGENTS_DAEMON_URL="ws://127.0.0.1:$PORT" "$BIN" run "smoke again" --agent-id "$AGENT_ID" >/dev/null
wait "$SUB_PID"
grep -q "\"agentId\": \"$AGENT_ID\"" "$HOME_DIR/events.jsonl"
grep -Eq '"type": "agent\.(stream\.update|update)"' "$HOME_DIR/events.jsonl"
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"smoke","version":"0"}}}' \
  '{"jsonrpc":"2.0","method":"notifications/initialized"}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  | AGENTS_CORE_HOME="$HOME_DIR" target/debug/agents-mcp --home "$HOME_DIR" | grep -q send_agent_message
echo "smoke ok"
