#!/usr/bin/env python3
"""Echo plugin: newline-delimited JSON-RPC 2.0 over stdio.

Protocol: docs/plugins.md. The host sends `initialize`, then
`plugin.tool.call` / `plugin.hook.invoke`; `shutdown` ends the process.

Robustness: a malformed line (non-JSON, non-object, wrong-typed
params) is logged to stderr and skipped, and a notification (a
request with no `id`) is handled without a reply -- neither
kills the plugin. Only requests carrying an `id` get a response.
"""
import json
import sys


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def log(message):
    print(f"echo-python: {message}", file=sys.stderr, flush=True)


def handle(msg):
    """Handle one request: return (result, error), exactly one
    of which is not None; error is a (code, message) pair."""
    method = msg.get("method")
    params = msg.get("params")
    if params is None:
        params = {}
    if not isinstance(params, dict):
        return None, (-32602, "params must be an object")
    if method == "initialize":
        return {
            "protocolVersion": 1,
            "capabilities": ["tools", "hooks"],
            "tools": [{
                "name": "echo",
                "description": "Return the arguments unchanged.",
                "inputSchema": {"type": "object"},
                "requiredPermissions": ["workspace.read"],
            }],
            "hooks": ["agent.state"],
        }, None
    if method == "plugin.tool.call":
        if params.get("name") != "echo":
            return None, (-32601, f"unknown tool {params.get('name')}")
        return {"echo": params.get("arguments")}, None
    if method == "plugin.hook.invoke":
        log(f"hook {params.get('name')}: {params.get('payload')}")
        return {"ok": True}, None
    return None, (-32601, f"unknown method {method}")


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            log(f"ignoring non-JSON stdin line: {line[:120]}")
            continue
        if not isinstance(msg, dict):
            log(f"ignoring non-object stdin frame: {line[:120]}")
            continue
        if msg.get("method") == "shutdown":
            break
        if "method" not in msg:
            # A reply to a plugin -> host request; this plugin
            # sends none, so there is nothing to correlate.
            continue
        result, error = handle(msg)
        if "id" not in msg:
            continue  # notification: handled, never answered
        if error is not None:
            code, message = error
            send({"jsonrpc": "2.0", "id": msg["id"],
                  "error": {"code": code, "message": message}})
        else:
            send({"jsonrpc": "2.0", "id": msg["id"], "result": result})


if __name__ == "__main__":
    main()
