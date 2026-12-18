#!/usr/bin/env python3
"""Reference plugin: the full stdio JSON-RPC pattern in one file.

Protocol: docs/plugins.md. Python standard library only.

Why a reader thread? The host sends requests (initialize, tool
calls, hooks) and also answers the requests this plugin sends back
(host.agent.list, host.settings.get, ...). Both directions share
one stdout/stdin pair, so a single-threaded "read a line, handle
it, maybe read the next line as my host reply" loop breaks the
moment the host sends a hook while a tool call is waiting on a
host reply: the next line is the hook, not the reply.

The shape that works:

- One reader thread owns stdin. A line with a `method` is a host
  request and is dispatched to a worker thread. A line with only
  an `id` is the reply to a plugin -> host request; it completes
  the pending entry registered under that id.
- `host_call()` registers a pending (event, holder) pair, writes
  the request, and waits. Any worker (tool, hook) may call it.
- All stdout writes go through one lock so lines never interleave.
- Logs go to stderr. Stdout is protocol only.

Copy this file as the starting point for a real plugin and delete
the tools/hooks you do not need. The other examples in
plugin-examples/ use the same skeleton in shorter form.
"""
import json
import sys
import threading
import traceback


class PluginError(Exception):
    """An error to return to the host as a JSON-RPC error."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


# Tool argument keys are checked per tool, the same fail-closed
# rule as settings keys: an unknown key is a typo the tool would
# otherwise silently ignore. The host also enforces the declared
# inputSchema (additionalProperties: false); this keeps the
# plugin honest when called without that check.
def check_arguments(tool, arguments, allowed):
    if not isinstance(arguments, dict):
        raise PluginError(-32602, f"{tool} arguments must be an object")
    unknown = sorted(set(arguments) - allowed)
    if unknown:
        raise PluginError(
            -32602,
            f"unknown argument(s) for {tool}: " + ", ".join(unknown)
            + " (known: " + (", ".join(sorted(allowed)) or "none") + ")")
    return arguments


class Plugin:
    def __init__(self):
        self._write_lock = threading.Lock()
        self._pending = {}
        self._pending_lock = threading.Lock()
        self._next_id = 100000
        self._id_lock = threading.Lock()
        self._shutdown = threading.Event()
        self._settings_lock = threading.Lock()
        # Filled in from the initialize params.
        self.settings = {}
        self.permissions = []
        self.plugin_id = None

    # -- transport -------------------------------------------------

    def send(self, obj):
        line = json.dumps(obj) + "\n"
        with self._write_lock:
            sys.stdout.write(line)
            sys.stdout.flush()

    def log(self, message):
        print(f"[{self.plugin_id or 'plugin'}] {message}",
              file=sys.stderr, flush=True)

    def host_call(self, method, params=None, timeout=10.0):
        """Call a host.* method and wait for its reply.

        Raises PluginError with the host's error code (for example
        -32003 when the permission was not granted, -32601 when
        host services are unavailable, as under the local CLI
        plugin manager).
        """
        with self._id_lock:
            self._next_id += 1
            request_id = self._next_id
        event = threading.Event()
        holder = {}
        with self._pending_lock:
            self._pending[request_id] = (event, holder)
        self.send({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params or {},
        })
        if not event.wait(timeout):
            with self._pending_lock:
                self._pending.pop(request_id, None)
            raise PluginError(-32000, f"host call {method} timed out")
        if "error" in holder:
            error = holder["error"] or {}
            raise PluginError(error.get("code", -32000),
                              error.get("message", "host error"))
        return holder.get("result")

    def run(self):
        reader = threading.Thread(target=self._read_loop, daemon=True)
        reader.start()
        self._shutdown.wait()

    def _read_loop(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                self.log(f"ignoring non-JSON stdin line: {line[:120]}")
                continue
            if not isinstance(msg, dict):
                continue
            if "method" in msg:
                if msg["method"] == "shutdown":
                    self._shutdown.set()
                    return
                # One worker per request: a slow hook must not block
                # a tool call, and both may host_call() meanwhile.
                worker = threading.Thread(
                    target=self._dispatch, args=(msg,), daemon=True)
                worker.start()
            elif "id" in msg:
                with self._pending_lock:
                    pending = self._pending.pop(msg["id"], None)
                if pending is not None:
                    event, holder = pending
                    if "error" in msg:
                        holder["error"] = msg["error"]
                    else:
                        holder["result"] = msg.get("result")
                    event.set()
        # stdin closed: the host is gone.
        self._shutdown.set()

    def _dispatch(self, msg):
        method = msg.get("method")
        params = msg.get("params") or {}
        try:
            result = self.handle(method, params)
        except PluginError as e:
            if "id" in msg:
                self.send({
                    "jsonrpc": "2.0",
                    "id": msg["id"],
                    "error": {"code": e.code, "message": e.message},
                })
            return
        except Exception:
            self.log(traceback.format_exc())
            if "id" in msg:
                self.send({
                    "jsonrpc": "2.0",
                    "id": msg["id"],
                    "error": {"code": -32000, "message": "plugin error"},
                })
            return
        if "id" in msg:
            self.send({"jsonrpc": "2.0", "id": msg["id"], "result": result})

    # -- helpers ---------------------------------------------------

    def refresh_settings(self):
        """Re-read own settings (operator edits apply without restart).

        Needs the daemon.read grant. Without it, keep the snapshot
        from initialize.
        """
        try:
            result = self.host_call("host.settings.get", {})
        except PluginError as e:
            self.log(f"settings refresh failed: {e.message}")
            return self.settings
        if isinstance(result, dict) and isinstance(
                result.get("settings"), dict):
            self.settings = result["settings"]
        return self.settings

    def find_agent(self, agent_id, include_archived=False):
        """Enrich a hook payload: hooks carry {agentId, status, title, cwd, ...}.

        host.agent.list (workspace.read) returns the same agent
        shape as the daemon's agent.list. Returns None when the
        agent is gone (agent.removed) or not visible.
        """
        result = self.host_call(
            "host.agent.list", {"includeArchived": include_archived})
        for agent in (result or {}).get("agents", []):
            if agent.get("id") == agent_id:
                return agent
        return None

    # -- protocol --------------------------------------------------

    def handle(self, method, params):
        if method == "initialize":
            self.plugin_id = params.get("pluginId")
            self.permissions = params.get("permissions") or []
            self.settings = params.get("settings") or {}
            self.log(f"initialized, granted={self.permissions}")
            return {
                "protocolVersion": 1,
                "capabilities": ["tools", "hooks"],
                "tools": [
                    {
                        "name": "echo",
                        "description": "Return the arguments unchanged.",
                        "inputSchema": {"type": "object"},
                        "requiredPermissions": [],
                    },
                    {
                        "name": "daemon-info",
                        "description": "host.daemon.info via a host call.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["daemon.read"],
                    },
                    {
                        "name": "list-agents",
                        "description": "Agents from host.agent.list.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "includeArchived": {"type": "boolean"},
                            },
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["workspace.read"],
                    },
                    {
                        "name": "notify",
                        "description": "Send a plugin.notification frame.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "title": {"type": "string"},
                                "body": {"type": "string"},
                                "level": {
                                    "type": "string",
                                    "enum": ["info", "warning", "error"],
                                },
                            },
                            "required": ["title"],
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["daemon.manage"],
                    },
                    {
                        "name": "settings-get",
                        "description": "Read this plugin's settings.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["daemon.read"],
                    },
                    {
                        "name": "settings-set",
                        "description": "Merge keys into this plugin's "
                                       "settings and persist them.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "values": {"type": "object"},
                            },
                            "required": ["values"],
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["daemon.manage"],
                    },
                ],
                "hooks": ["agent.state", "agent.removed",
                          "agent.attention"],
            }
        if method == "plugin.tool.call":
            return self.call_tool(params.get("name"),
                                  params.get("arguments") or {})
        if method == "plugin.hook.invoke":
            return self.invoke_hook(params.get("name"),
                                    params.get("payload") or {})
        raise PluginError(-32601, f"unknown method {method}")

    def call_tool(self, name, arguments):
        # echo is the deliberate exemption: its arguments are
        # the payload, returned unchanged. Every other tool
        # rejects unknown argument keys.
        if name == "echo":
            return {"echo": arguments}
        if name == "daemon-info":
            check_arguments(name, arguments, set())
            return self.host_call("host.daemon.info", {})
        if name == "list-agents":
            check_arguments(name, arguments, {"includeArchived"})
            include_archived = arguments.get("includeArchived", False)
            if not isinstance(include_archived, bool):
                raise PluginError(
                    -32602, "'includeArchived' must be a boolean")
            result = self.host_call("host.agent.list", {
                "includeArchived": include_archived,
            })
            agents = (result or {}).get("agents", [])
            return {"count": len(agents), "agents": agents}
        if name == "notify":
            check_arguments(name, arguments, {"title", "body", "level"})
            title = str(arguments.get("title") or "").strip()
            if not title:
                raise PluginError(-32602, "notify requires 'title'")
            return self.host_call("host.notification.send", {
                "title": title,
                "body": str(arguments.get("body") or ""),
                "level": arguments.get("level") or "info",
            })
        if name == "settings-get":
            check_arguments(name, arguments, set())
            return {"settings": self.refresh_settings()}
        if name == "settings-set":
            check_arguments(name, arguments, {"values"})
            values = arguments.get("values")
            if not isinstance(values, dict):
                raise PluginError(-32602,
                                  "settings-set requires object 'values'")
            # host.settings.set replaces the whole object, so merge
            # against a fresh read first. The read-merge-write
            # runs under a lock: concurrent settings-set calls
            # would otherwise lose each other's keys.
            with self._settings_lock:
                merged = dict(self.refresh_settings())
                merged.update(values)
                result = self.host_call("host.settings.set",
                                        {"settings": merged})
                self.settings = merged
            return result
        raise PluginError(-32601, f"unknown tool {name}")

    def invoke_hook(self, name, payload):
        # Payloads: agent.state {agentId, status, title, cwd, ...},
        # agent.removed {agentId},
        # agent.attention {agentId, reason, status, title, ...}.
        # Enrich through host.agent.list when you need more. For
        # agent.removed the agent is already gone, so enrichment
        # normally finds nothing.
        agent_id = payload.get("agentId")
        agent = None
        if agent_id and name != "agent.removed":
            try:
                agent = self.find_agent(agent_id)
            except PluginError as e:
                self.log(f"hook {name}: enrich failed: {e.message}")
        summary = {
            "hook": name,
            "agentId": agent_id,
            "reason": payload.get("reason"),
            # Enriched hook payload already carries these; host
            # enrichment only fills gaps.
            "status": (agent or {}).get("status") or payload.get("status"),
            "title": (agent or {}).get("title") or payload.get("title"),
            "cwd": (agent or {}).get("cwd") or payload.get("cwd"),
        }
        self.log(f"hook {json.dumps(summary)}")
        settings = self.refresh_settings()
        # "false" (string) is truthy: wrong type fails closed
        # instead of notifying.
        if "notifyOnAttention" in settings and not isinstance(
                settings["notifyOnAttention"], bool):
            raise PluginError(
                -32602, "settings.notifyOnAttention must be a boolean")
        if name == "agent.attention" and settings.get("notifyOnAttention"):
            try:
                self.host_call("host.notification.send", {
                    "title": f"Agent needs attention: "
                             f"{summary['title'] or agent_id}",
                    "body": f"reason={payload.get('reason') or 'unknown'} "
                            f"status={summary['status']}",
                    "level": "warning",
                    "dedupeKey": f"attention:{agent_id}",
                })
            except PluginError as e:
                self.log(f"hook {name}: notify failed: {e.message}")
        return {"ok": True, **summary}


if __name__ == "__main__":
    Plugin().run()
