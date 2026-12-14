#!/usr/bin/env python3
"""Auto-check: run an operator-configured check when an agent idles.

Protocol: docs/plugins.md. Python standard library only.

There is no "agent finished" hook and no diff payload. The signal
available is agent.state {agentId, status, cwd, ...}; enrich via
host.agent.list and runs the configured command when the agent's
status enters a trigger status (default: idle). Idle is not proof
a turn finished cleanly -- it is the closest honest signal.
"""
import json
import os
import subprocess
import sys
import threading
import time
import traceback


class PluginError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


class Plugin:
    """Reader thread + pending host-call correlation.

    See ../reference-python/plugin.py for the annotated version.
    """

    def __init__(self):
        self._write_lock = threading.Lock()
        self._pending = {}
        self._pending_lock = threading.Lock()
        self._next_id = 100000
        self._id_lock = threading.Lock()
        self._shutdown = threading.Event()
        self.settings = {}
        self.permissions = []
        self.plugin_id = None

    def send(self, obj):
        with self._write_lock:
            sys.stdout.write(json.dumps(obj) + "\n")
            sys.stdout.flush()

    def log(self, message):
        print(f"[{self.plugin_id or 'plugin'}] {message}",
              file=sys.stderr, flush=True)

    def host_call(self, method, params=None, timeout=10.0):
        with self._id_lock:
            self._next_id += 1
            request_id = self._next_id
        event = threading.Event()
        holder = {}
        with self._pending_lock:
            self._pending[request_id] = (event, holder)
        self.send({"jsonrpc": "2.0", "id": request_id,
                   "method": method, "params": params or {}})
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
        threading.Thread(target=self._read_loop, daemon=True).start()
        self._shutdown.wait()

    def _read_loop(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            if "method" in msg:
                if msg["method"] == "shutdown":
                    self._shutdown.set()
                    return
                threading.Thread(target=self._dispatch, args=(msg,),
                                 daemon=True).start()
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
        self._shutdown.set()

    def _dispatch(self, msg):
        try:
            result = self.handle(msg.get("method"),
                                 msg.get("params") or {})
        except PluginError as e:
            if "id" in msg:
                self.send({"jsonrpc": "2.0", "id": msg["id"], "error": {
                    "code": e.code, "message": e.message}})
            return
        except Exception:
            self.log(traceback.format_exc())
            if "id" in msg:
                self.send({"jsonrpc": "2.0", "id": msg["id"], "error": {
                    "code": -32000, "message": "plugin error"}})
            return
        if "id" in msg:
            self.send({"jsonrpc": "2.0", "id": msg["id"],
                       "result": result})

    def refresh_settings(self):
        try:
            result = self.host_call("host.settings.get", {})
        except PluginError as e:
            self.log(f"settings refresh failed: {e.message}")
            return self.settings
        if isinstance(result, dict) and isinstance(
                result.get("settings"), dict):
            self.settings = result["settings"]
        return self.settings

    def find_agent(self, agent_id):
        result = self.host_call("host.agent.list", {})
        for agent in (result or {}).get("agents", []):
            if agent.get("id") == agent_id:
                return agent
        return None


MAX_OUTPUT_CHARS = 8000


class AutoCheck(Plugin):
    def __init__(self):
        super().__init__()
        self._seen = {}          # agentId -> dedupe key last checked
        self._seen_lock = threading.Lock()
        self._last_result = None

    def handle(self, method, params):
        if method == "initialize":
            self.plugin_id = params.get("pluginId")
            self.permissions = params.get("permissions") or []
            self.settings = params.get("settings") or {}
            return {
                "protocolVersion": 1,
                "capabilities": ["tools", "hooks"],
                "tools": [
                    {
                        "name": "run-check",
                        "description": "Run the configured check now "
                                       "in a directory (allowlist "
                                       "still applies).",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"cwd": {"type": "string"}},
                            "required": ["cwd"],
                        },
                        "requiredPermissions": ["workspace.write"],
                    },
                    {
                        "name": "last-result",
                        "description": "Result of the most recent check.",
                        "inputSchema": {"type": "object"},
                        "requiredPermissions": ["workspace.read"],
                    },
                ],
                "hooks": ["agent.state"],
            }
        if method == "plugin.ping":
            return {"pong": True}
        if method == "plugin.tool.call":
            name = params.get("name")
            arguments = params.get("arguments") or {}
            if name == "run-check":
                cwd = arguments.get("cwd")
                if not isinstance(cwd, str) or not cwd.strip():
                    raise PluginError(-32602, "run-check requires 'cwd'")
                return self.run_check(cwd, agent_id=None)
            if name == "last-result":
                return {"lastResult": self._last_result}
            raise PluginError(-32601, f"unknown tool {name}")
        if method == "plugin.hook.invoke":
            return self.invoke_hook(params.get("name"),
                                    params.get("payload") or {})
        raise PluginError(-32601, f"unknown method {method}")

    def invoke_hook(self, name, payload):
        if name != "agent.state":
            return {"ok": True, "skipped": True}
        settings = self.refresh_settings()
        agent_id = payload.get("agentId")
        if not agent_id:
            return {"ok": True, "skipped": True}
        try:
            agent = self.find_agent(agent_id)
        except PluginError as e:
            self.log(f"enrich failed: {e.message}")
            return {"ok": False, "skipped": True,
                    "error": e.message}
        if agent is None:
            return {"ok": True, "skipped": True, "agentId": agent_id}
        triggers = settings.get("triggerStatuses") or ["idle"]
        if agent.get("status") not in triggers:
            return {"ok": True, "skipped": True,
                    "status": agent.get("status")}
        # agent.state fires on every state write, not once per
        # turn. Dedupe on the agent's activity stamp so one idle
        # period runs the check once.
        key = (agent.get("status"), agent.get("lastActivityAt"),
               agent.get("updatedAt"))
        with self._seen_lock:
            if self._seen.get(agent_id) == key:
                return {"ok": True, "skipped": True,
                        "reason": "already checked this state"}
            self._seen[agent_id] = key
        result = self.run_check(agent.get("cwd") or "",
                                agent_id=agent_id)
        if settings.get("notifyOnFailure", True) \
                and not result.get("passed"):
            try:
                self.host_call("host.notification.send", {
                    "title": "Auto-check failed: "
                             f"{agent.get('title') or agent_id}",
                    "body": f"exit={result.get('exitCode')} "
                            f"cwd={result.get('cwd')}",
                    "level": "warning",
                    "dedupeKey": f"auto-check:{agent_id}:"
                                 f"{result.get('finishedAt')}",
                })
            except PluginError as e:
                self.log(f"notify failed: {e.message}")
        return {"ok": True, "agentId": agent_id, "check": result}

    def run_check(self, cwd, agent_id):
        settings = self.refresh_settings()
        command = settings.get("command")
        if not isinstance(command, list) or not command \
                or not all(isinstance(part, str) and part
                           for part in command):
            raise PluginError(
                -32602,
                "settings.command must be a non-empty argv array, "
                "e.g. [\"cargo\", \"test\"]")
        roots = settings.get("allowedRoots")
        if not isinstance(roots, list) or not roots:
            raise PluginError(
                -32602,
                "settings.allowedRoots must list the directories "
                "the check may run in")
        real_cwd = os.path.realpath(cwd)
        allowed = any(
            real_cwd == os.path.realpath(root)
            or real_cwd.startswith(os.path.realpath(root) + os.sep)
            for root in roots if isinstance(root, str) and root)
        if not allowed or not os.path.isdir(real_cwd):
            raise PluginError(
                -32602, f"cwd {cwd!r} is not under allowedRoots")
        timeout = settings.get("timeoutSeconds", 20)
        if not isinstance(timeout, (int, float)) \
                or isinstance(timeout, bool):
            timeout = 20
        # Host hook/tool requests time out after 30s.
        timeout = max(1.0, min(float(timeout), 25.0))
        started = time.time()
        try:
            # argv directly, never a shell. The command comes from
            # operator settings only -- never from the agent, the
            # hook payload, or tool arguments.
            proc = subprocess.run(
                command, cwd=real_cwd, capture_output=True,
                text=True, timeout=timeout)
            exit_code = proc.returncode
            output = (proc.stdout or "") + (proc.stderr or "")
            timed_out = False
        except subprocess.TimeoutExpired as e:
            exit_code = None
            output = ((e.stdout or b"").decode("utf-8", "replace")
                      if isinstance(e.stdout, bytes) else (e.stdout or ""))
            timed_out = True
        except OSError as e:
            raise PluginError(-32000, f"cannot run check: {e}")
        result = {
            "agentId": agent_id,
            "cwd": real_cwd,
            "command": command,
            "exitCode": exit_code,
            "passed": exit_code == 0,
            "timedOut": timed_out,
            "durationMs": int((time.time() - started) * 1000),
            "finishedAt": int(time.time()),
            "outputTail": output[-MAX_OUTPUT_CHARS:],
        }
        self._last_result = result
        self.log(f"check cwd={real_cwd} exit={exit_code} "
                 f"passed={result['passed']}")
        return result


if __name__ == "__main__":
    AutoCheck().run()
