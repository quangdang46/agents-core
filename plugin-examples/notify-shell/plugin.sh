#!/bin/sh
# Notify (shell): the any-language proof in POSIX sh, no jq.
#
# Protocol: docs/plugins.md. One JSON-RPC message per line.
# Shell has no JSON parser, so this example extracts the few
# fields it needs with a small awk scanner and sanitizes them
# before putting them back into JSON it writes. That is
# workable for fixed shapes and brittle for anything richer --
# when you outgrow it, copy ../reference-python instead.
#
# Spoofing: field values inside params are caller/agent
# controlled (tool arguments, the enriched hook title, ...),
# so nothing is ever matched by substring anywhere in the
# line. A nested {"method":"shutdown","id":1,"title":"x"}
# inside arguments must not shut the plugin down, steal the
# response id, or replace the real title.
#   - Dispatch and the request id come only from the anchored
#     envelope prefix the host emits:
#     {"jsonrpc":"2.0","id":<digits>,"method":"<method>",...
#     (shutdown is the id-less variant of the same prefix).
#     A line that does not start exactly like that is ignored.
#   - Params fields are read by extract_path, an awk
#     recursive-descent scanner that tracks object nesting,
#     arrays, strings, and escapes, and returns only the
#     string at one exact path (params.arguments.title,
#     params.payload.reason, ...). Same-named keys nested
#     deeper, inside arrays, or inside string values do not
#     match. Nesting past 64 containers fails closed (the
#     field reads as absent) instead of guessing.
#   - The host reply must start with the anchored prefix for
#     our outstanding call id and carry result/error there;
#     status/message are then read by exact path
#     (result.status / error.message), never by substring.
#
# Correlation limit: host calls here are sequential. After
# sending host.notification.send the script reads the next line
# and treats it as the reply. If the host sends another request
# (a hook, a tool call) while this waits, that line is consumed
# as the "reply" and lost -- but it is reported as an
# unexpected reply, never mistaken for a sent notification.
# The Python reference avoids this with a reader thread and a
# pending-id map; shell cannot easily. Keep shell plugins to
# one outstanding host call and short handlers.
#
# Logs go to stderr; stdout is protocol only. Raw input lines
# are never logged (they carry caller-controlled text).

log() {
  printf '[notify-shell] %s\n' "$1" >&2
}

# extract_path <line> <path>: print the string value at the
# exact dotted path (e.g. params.payload.agentId), or nothing
# when the path is absent or not a string. A path ending in
# ".*" instead prints the space-joined keys of the object at
# the parent path (params.arguments.*), so the tool handler
# can reject unknown argument keys. Duplicate keys:
# last wins, matching the host's JSON parser. String escapes
# are decoded for the ASCII range; anything else becomes a
# space and the sanitizer drops it later anyway.
extract_path() {
  printf '%s' "$1" | awk -v target="$2" '
    function skip_ws(    c) {
      while (pos <= n) {
        c = substr(s, pos, 1)
        if (c == " " || c == "\t" || c == "\r" || c == "\n") pos++
        else break
      }
    }
    function hexval(h,    v, i, d) {
      v = 0
      for (i = 1; i <= 4; i++) {
        d = index("0123456789abcdef", tolower(substr(h, i, 1))) - 1
        if (d < 0) return -1
        v = v * 16 + d
      }
      return v
    }
    function parse_string(    out, c, e, code) {
      pos++
      out = ""
      while (pos <= n) {
        c = substr(s, pos, 1)
        pos++
        if (c == "\"") return out
        if (c == "\\") {
          if (pos > n) break
          e = substr(s, pos, 1)
          pos++
          if (e == "\"") out = out "\""
          else if (e == "\\") out = out "\\"
          else if (e == "/") out = out "/"
          else if (e == "u") {
            code = hexval(substr(s, pos, 4))
            pos += 4
            if (code >= 32 && code < 127) out = out sprintf("%c", code)
            else out = out " "
          } else out = out " "
        } else out = out c
      }
      return out
    }
    function parse_value(path, depth,    c, v) {
      if (depth > 64) { pos = n + 1; return }
      skip_ws()
      if (pos > n) return
      c = substr(s, pos, 1)
      if (c == "\"") {
        v = parse_string()
        if (path == target) { found = 1; result = v }
        return
      }
      if (path == target) { found = 0; result = "" }
      if (c == "{") parse_object(path, depth + 1)
      else if (c == "[") parse_array(path, depth + 1)
      else {
        while (pos <= n) {
          c = substr(s, pos, 1)
          if (c == "," || c == "}" || c == "]" || c == " " || \
              c == "\t" || c == "\r" || c == "\n") break
          pos++
        }
      }
    }
    function parse_object(path, depth,    key, child, c) {
      pos++
      skip_ws()
      if (substr(s, pos, 1) == "}") { pos++; return }
      while (pos <= n) {
        skip_ws()
        if (substr(s, pos, 1) != "\"") { pos = n + 1; return }
        key = parse_string()
        if (collect && path == parent) collected = collected key " "
        skip_ws()
        if (substr(s, pos, 1) != ":") { pos = n + 1; return }
        pos++
        child = (path == "" ? key : path "." key)
        parse_value(child, depth)
        skip_ws()
        c = substr(s, pos, 1)
        if (c == ",") { pos++; continue }
        if (c == "}") { pos++; return }
        pos = n + 1
        return
      }
    }
    function parse_array(path, depth,    c) {
      pos++
      skip_ws()
      if (substr(s, pos, 1) == "]") { pos++; return }
      while (pos <= n) {
        parse_value(path "[]", depth)
        skip_ws()
        c = substr(s, pos, 1)
        if (c == ",") { pos++; continue }
        if (c == "]") { pos++; return }
        pos = n + 1
        return
      }
    }
    { s = $0 }
    END {
      n = length(s)
      pos = 1
      found = 0
      result = ""
      collect = substr(target, length(target) - 1) == ".*"
      parent = substr(target, 1, length(target) - 2)
      collected = ""
      parse_value("", 0)
      if (collect) printf "%s", collected
      else if (found) printf "%s", result
    }
  '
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
    '{"jsonrpc":"2.0","id":900001,"result":'*)
      status=$(extract_path "$reply" result.status)
      case "$status" in
        sent)
          NOTIFY_RESULT='{"sent":true,"status":"sent"}' ;;
        deduplicated|rate_limited)
          NOTIFY_RESULT="{\"sent\":false,\"status\":\"$status\"}" ;;
        *)
          log "unexpected host reply status"
          NOTIFY_RESULT='{"sent":false,"error":"unexpected host reply"}' ;;
      esac
      ;;
    '{"jsonrpc":"2.0","id":900001,"error":'*)
      message=$(sanitize "$(extract_path "$reply" error.message)")
      if [ -z "$message" ]; then
        message="host error"
      fi
      log "host.notification.send failed: $message"
      NOTIFY_RESULT="{\"sent\":false,\"error\":\"$message\"}"
      ;;
    *)
      # Not our reply: an interleaved host request, a reply to
      # some other id, or noise. Never guess from its contents.
      log "unexpected host reply"
      NOTIFY_RESULT='{"sent":false,"error":"unexpected host reply"}'
      ;;
  esac
}

while IFS= read -r line; do
  # Anchored dispatch: only the exact host envelope prefix at
  # the start of the line names a method or an id. Anything
  # inside params is data, however method-shaped it looks.
  case "$line" in
    '{"jsonrpc":"2.0","method":"shutdown"'*)
      log "shutdown"
      exit 0
      ;;
    '{"jsonrpc":"2.0","id":'*)
      rest=${line#'{"jsonrpc":"2.0","id":'}
      id=${rest%%,*}
      rest=${rest#"$id"}
      case "$id" in
        ''|*[!0-9]*)
          log "ignoring malformed envelope"
          continue
          ;;
      esac
      case "$rest" in
        ',"method":"'*)
          rest=${rest#',"method":"'}
          method=${rest%%\"*}
          rest=${rest#"$method"}
          ;;
        *)
          log "ignoring malformed envelope"
          continue
          ;;
      esac
      case "$method" in
        ''|*[!A-Za-z0-9._-]*)
          log "ignoring malformed envelope"
          continue
          ;;
      esac
      case "$rest" in
        '","params":'*) ;;
        *)
          log "ignoring malformed envelope"
          continue
          ;;
      esac
      ;;
    *)
      # A reply we were not waiting for, or noise. Ignore.
      log "ignoring non-envelope line"
      continue
      ;;
  esac

  case "$method" in
    initialize)
      respond "$id" '{"protocolVersion":1,"capabilities":["tools","hooks"],"tools":[{"name":"notify","description":"Send a plugin.notification frame.","inputSchema":{"type":"object","properties":{"title":{"type":"string"},"body":{"type":"string"}},"required":["title"],"additionalProperties":false},"requiredPermissions":["daemon.manage"]}],"hooks":["agent.attention"]}'
      ;;
    plugin.hook.invoke)
      hook=$(extract_path "$line" params.name)
      agent_id=$(sanitize "$(extract_path "$line" params.payload.agentId)")
      reason=$(sanitize "$(extract_path "$line" params.payload.reason)")
      # Enriched payload (docs/plugins.md): agentId and reason
      # plus, when a snapshot exists, status/title/cwd/
      # workspaceId/provider/archived. Title and status are
      # agent-controlled text: sanitize before use, and read
      # them only from params.payload, never from a nested
      # same-named key.
      agent_title=$(sanitize "$(extract_path "$line" params.payload.title)")
      agent_status=$(sanitize "$(extract_path "$line" params.payload.status)")
      case "$hook:$reason" in
        agent.attention:Finished|agent.attention:Error|agent.attention:Permission)
          if [ -z "$agent_id" ]; then
            respond "$id" '{"ok":true,"skipped":true}'
          else
            log "agent.attention agentId=$agent_id reason=$reason status=$agent_status"
            body="agent $agent_id reason $reason"
            if [ -n "$agent_status" ]; then
              body="$body status $agent_status"
            fi
            if [ -n "$agent_title" ]; then
              body="$body title $agent_title"
            fi
            notify "Agent needs attention" "$body" \
              "notify-shell:$agent_id"
            respond "$id" "{\"ok\":true,\"agentId\":\"$agent_id\",\"notification\":$NOTIFY_RESULT}"
          fi
          ;;
        *)
          # Empty reason is the acknowledge/clear event; any
          # other hook or reason is not ours to notify about.
          respond "$id" "{\"ok\":true,\"agentId\":\"$agent_id\",\"skipped\":true}"
          ;;
      esac
      ;;
    plugin.tool.call)
      tool=$(extract_path "$line" params.name)
      if [ "$tool" = "notify" ]; then
        # Unknown argument keys fail closed, like the Python
        # examples: a typo must not be silently ignored. Keys
        # are word-split, so a key containing a space reads as
        # unknown tokens and is rejected either way.
        unknown=""
        for key in $(extract_path "$line" 'params.arguments.*'); do
          case "$key" in
            title|body) ;;
            *) unknown="$unknown $key" ;;
          esac
        done
        title=$(sanitize "$(extract_path "$line" params.arguments.title)")
        body=$(sanitize "$(extract_path "$line" params.arguments.body)")
        if [ -n "$unknown" ]; then
          respond_error "$id" -32602 "unknown argument(s) for notify:$unknown (known: body, title)"
        elif [ -z "$title" ]; then
          respond_error "$id" -32602 "notify requires title"
        else
          notify "$title" "$body" "notify-shell:tool"
          respond "$id" "$NOTIFY_RESULT"
        fi
      else
        respond_error "$id" -32601 "unknown tool $tool"
      fi
      ;;
    *)
      respond_error "$id" -32601 "unknown method"
      ;;
  esac
done
