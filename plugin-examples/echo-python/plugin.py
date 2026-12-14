#!/usr/bin/env python3
"""Echo plugin: newline-delimited JSON-RPC 2.0 over stdio.

Protocol: docs/plugins.md. The host sends `initialize`, then
`plugin.tool.call` / `plugin.hook.invoke`; `shutdown` ends the process.
"""
import json
import sys


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        method = msg.get("method")
        if method == "shutdown":
            break
        if method == "initialize":
            send({
                "jsonrpc": "2.0",
                "id": msg["id"],
                "result": {
                    "protocolVersion": 1,
                    "capabilities": ["tools", "hooks"],
                    "tools": [{
                        "name": "echo",
                        "description": "Return the arguments unchanged.",
                        "inputSchema": {"type": "object"},
                        "requiredPermissions": ["workspace.read"],
                    }],
                    "hooks": ["agent.state"],
                },
            })
        elif method == "plugin.tool.call":
            if msg["params"].get("name") != "echo":
                send({"jsonrpc": "2.0", "id": msg["id"], "error": {
                    "code": -32601,
                    "message": f"unknown tool {msg['params'].get('name')}"}})
            else:
                send({
                    "jsonrpc": "2.0",
                    "id": msg["id"],
                    "result": {"echo": msg["params"].get("arguments")},
                })
        elif method == "plugin.hook.invoke":
            print(f"hook {msg['params']['name']}: {msg['params']['payload']}",
                  file=sys.stderr)
            send({"jsonrpc": "2.0", "id": msg["id"], "result": {"ok": True}})
        elif method == "plugin.ping":
            send({"jsonrpc": "2.0", "id": msg["id"], "result": {"pong": True}})
        elif "id" in msg:
            send({
                "jsonrpc": "2.0",
                "id": msg["id"],
                "error": {"code": -32601, "message": f"unknown method {method}"},
            })


if __name__ == "__main__":
    main()
