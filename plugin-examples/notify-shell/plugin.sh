#!/bin/sh
# Notify (shell): the any-language proof in POSIX sh, no jq.
#
# Protocol: docs/plugins.md. One JSON-RPC message per line.
# Shell has no JSON parser, so this example extracts the few
# fields it needs with sed and sanitizes them before putting
# them back into JSON it writes. That is workable for fixed
# shapes and brittle for anything richer -- when you outgrow
# it, copy ../reference-python instead.
#
# Correlation limit: host calls here are sequential. After
# sending host.notification.send the script reads the next line
# and treats it as the reply. If the host sends another request
# (a hook, a tool call) while this waits, that line is consumed
# as the "reply" and lost. The Python reference avoids this
# with a reader thread and a pending-id map; shell cannot
# easily. Keep shell plugins to one outstanding host call and
# short handlers.
#
# Logs go to stderr; stdout is protocol only.

log() {
  printf '[notify-shell] %s\n' "$1" >&2
}

# First "id":<number> in the line (the host puts its request id
# before params).
extract_id() {
  printf '%s' "$1" | sed -n 's/.*"id":[[:space:]]*\([0-9][0-9]*\).*/\1/p' | head -n 1
}

# extract_string <line> <key>: crude "key":"value" extraction.
# Values with escaped quotes will not survive; callers sanitize.
extract_string() {
  printf '%s' "$1" | sed -n "s/.*\"$2\"[[:space:]]*:[[:space:]]*\"\\([^\"]*\\)\".*/\\1/p" | head -n 1
}

# Keep only characters that are safe inside a JSON string we
# build by hand.
sanitize() {
  printf '%s' "$1" | tr -cd 'A-Za-z0-9 _.:/@+-' | cut -c1-120
}

respond() {
  # respond <id> <result-json>
  printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$1" "$2"
}

respond_error() {
  # respond_error <id> <code> <message>
  printf '{"jsonrpc":"2.0","id":%s,"error":{"code":%s,"message":"%s"}}\n' \
    "$1" "$2" "$(sanitize "$3")"
}

# notify <title> <body> <dedupe-key>
# Sets NOTIFY_RESULT to a JSON object describing the outcome.
notify() {
  title=$(sanitize "$1")
  body=$(sanitize "$2")
  dedupe=$(sanitize "$3")
  printf '{"jsonrpc":"2.0","id":900001,"method":"host.notification.send","params":{"title":"%s","body":"%s","level":"warning","dedupeKey":"%s"}}\n' \
    "$title" "$body" "$dedupe"
  # Sequential correlation: see the header comment.
  if ! IFS= read -r reply; then
    NOTIFY_RESULT='{"sent":false,"error":"stdin closed"}'
    return
  fi
  case "$reply" in
    *'"status":"sent"'*|*'"status": "sent"'*)
      NOTIFY_RESULT='{"sent":true,"status":"sent"}' ;;
    *'deduplicated'*)
      NOTIFY_RESULT='{"sent":false,"status":"deduplicated"}' ;;
    *'rate_limited'*)
      NOTIFY_RESULT='{"sent":false,"status":"rate_limited"}' ;;
    *'"error"'*)
      message=$(sanitize "$(extract_string "$reply" message)")
      log "host.notification.send failed: $message"
      NOTIFY_RESULT="{\"sent\":false,\"error\":\"$message\"}" ;;
    *)
      log "unexpected host reply: $reply"
      NOTIFY_RESULT='{"sent":false,"error":"unexpected host reply"}' ;;
  esac
}

while IFS= read -r line; do
  case "$line" in
    *'"method":"shutdown"'*|*'"method": "shutdown"'*)
      log "shutdown"
      exit 0
      ;;
    *'"method":"initialize"'*|*'"method": "initialize"'*)
      id=$(extract_id "$line")
      respond "$id" '{"protocolVersion":1,"capabilities":["tools","hooks"],"tools":[{"name":"notify","description":"Send a plugin.notification frame.","inputSchema":{"type":"object","properties":{"title":{"type":"string"},"body":{"type":"string"}},"required":["title"]},"requiredPermissions":["daemon.manage"]}],"hooks":["agent.attention"]}'
      ;;
    *'"method":"plugin.ping"'*|*'"method": "plugin.ping"'*)
      id=$(extract_id "$line")
      respond "$id" '{"pong":true}'
      ;;
    *'"method":"plugin.hook.invoke"'*|*'"method": "plugin.hook.invoke"'*)
      id=$(extract_id "$line")
      agent_id=$(sanitize "$(extract_string "$line" agentId)")
      reason=$(sanitize "$(extract_string "$line" reason)")
      # Hook payload is {agentId, reason} only. No title, no
      # status, no diff; enriching needs host.agent.list and a
      # real JSON parser (see the Python examples).
      log "agent.attention agentId=$agent_id reason=$reason"
      if [ -n "$reason" ]; then
        notify "Agent needs attention" "agent $agent_id reason $reason" \
          "notify-shell:$agent_id"
        respond "$id" "{\"ok\":true,\"agentId\":\"$agent_id\",\"notification\":$NOTIFY_RESULT}"
      else
        # Empty reason is the acknowledge/clear event.
        respond "$id" "{\"ok\":true,\"agentId\":\"$agent_id\",\"skipped\":true}"
      fi
      ;;
    *'"method":"plugin.tool.call"'*|*'"method": "plugin.tool.call"'*)
      id=$(extract_id "$line")
      tool=$(extract_string "$line" name)
      if [ "$tool" = "notify" ]; then
        title=$(extract_string "$line" title)
        body=$(extract_string "$line" body)
        if [ -z "$title" ]; then
          respond_error "$id" -32602 "notify requires title"
        else
          notify "$title" "$body" "notify-shell:tool"
          respond "$id" "$NOTIFY_RESULT"
        fi
      else
        respond_error "$id" -32601 "unknown tool $tool"
      fi
      ;;
    *'"method"'*)
      id=$(extract_id "$line")
      if [ -n "$id" ]; then
        respond_error "$id" -32601 "unknown method"
      fi
      ;;
    *)
      # A reply we were not waiting for, or noise. Ignore.
      log "ignoring line: $line"
      ;;
  esac
done
