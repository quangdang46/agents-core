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


# Settings keys this example reads. An unknown key is almost
# always a typo (allowedRoot for allowedRoots) that would
# otherwise silently fall back to the default -- or, for an
# allowlist, to no restriction at all -- so it fails closed
# on use, like a wrong-typed value. Fix it with
# `agents plugin settings set auto-check '{...}'`; the next
# call re-reads settings, no restart needed.
KNOWN_SETTINGS = frozenset({"allowedRoots", "command", "notifyOnFailure", "timeoutSeconds", "triggerStatuses"})


def check_settings(settings):
    if not isinstance(settings, dict):
        raise PluginError(-32602, "settings must be an object")
    unknown = sorted(set(settings) - KNOWN_SETTINGS)
    if unknown:
        raise PluginError(
            -32602,
            "unknown settings key(s): " + ", ".join(unknown)
            + " (known: " + ", ".join(sorted(KNOWN_SETTINGS)) + ")")
    return settings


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
            if not isinstance(msg, dict):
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
            return check_settings(self.settings)
        if isinstance(result, dict) and isinstance(
                result.get("settings"), dict):
            self.settings = result["settings"]
        return check_settings(self.settings)

    def find_agent(self, agent_id):
        result = self.host_call("host.agent.list", {})
        for agent in (result or {}).get("agents", []):
            if agent.get("id") == agent_id:
                return agent
        return None


MAX_OUTPUT_CHARS = 8000

def _clean_env():
    # GIT_* in the inherited environment (GIT_DIR, GIT_WORK_TREE,
    # GIT_INDEX_FILE, ...) would redirect every git invocation
    # away from the checked cwd. Strip them; never prompt.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("GIT_")}
    env["GIT_TERMINAL_PROMPT"] = "0"
    return env


def run_bounded(argv, cwd, timeout, cap, keep="tail"):
    """Run argv capturing at most `cap` bytes per stream.

    subprocess.run(capture_output=True) buffers unbounded output
    in memory before any cap applies -- a check/git command
    printing gigabytes OOMs the plugin. Reader threads drain
    both pipes keeping only the head or tail; on timeout the
    whole process group is killed. Returns
    (returncode, stdout, stderr, timed_out).
    """
    proc = subprocess.Popen(
        argv, cwd=cwd, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, env=_clean_env(),
        start_new_session=True)
    buffers = {"out": bytearray(), "err": bytearray()}

    def drain(stream, buf):
        try:
            while True:
                chunk = stream.read(65536)
                if not chunk:
                    return
                if keep == "tail":
                    buf += chunk
                    if len(buf) > cap:
                        del buf[:len(buf) - cap]
                elif len(buf) < cap:
                    buf += chunk[:cap - len(buf)]
        except (OSError, ValueError):
            return

    threads = [
        threading.Thread(target=drain, args=(proc.stdout, buffers["out"]),
                         daemon=True),
        threading.Thread(target=drain, args=(proc.stderr, buffers["err"]),
                         daemon=True),
    ]
    for thread in threads:
        thread.start()
    timed_out = False
    try:
        returncode = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(proc.pid, 9)
        except (ProcessLookupError, PermissionError, OSError):
            proc.kill()
        returncode = proc.wait()
    for thread in threads:
        thread.join(timeout=2)
    return (returncode,
            buffers["out"].decode("utf-8", "replace"),
            buffers["err"].decode("utf-8", "replace"),
            timed_out)



class AutoCheck(Plugin):
    def __init__(self):
        super().__init__()
        self._seen = {}          # agentId -> dedupe key last checked
        self._inflight = set()   # agentIds with a check running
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
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["workspace.write"],
                    },
                    {
                        "name": "last-result",
                        "description": "Result of the most recent check.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["workspace.read"],
                    },
                ],
                "hooks": ["agent.state"],
            }
        if method == "plugin.tool.call":
            name = params.get("name")
            arguments = params.get("arguments") or {}
            if name == "run-check":
                check_arguments(name, arguments, {"cwd"})
                cwd = arguments.get("cwd")
                if not isinstance(cwd, str) or not cwd.strip():
                    raise PluginError(-32602, "run-check requires 'cwd'")
                return self.run_check(cwd, agent_id=None)
            if name == "last-result":
                check_arguments(name, arguments, set())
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
        # Wrong-typed settings fail closed, before any check
        # runs: triggerStatuses as a string used to substring-
        # match statuses, notifyOnFailure "false" used to notify.
        if "triggerStatuses" in settings:
            triggers = settings["triggerStatuses"]
            if not isinstance(triggers, list) or not all(
                    isinstance(status, str) for status in triggers):
                raise PluginError(
                    -32602, "settings.triggerStatuses must be a "
                    "list of strings")
        if "notifyOnFailure" in settings and not isinstance(
                settings["notifyOnFailure"], bool):
            raise PluginError(
                -32602, "settings.notifyOnFailure must be a boolean")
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
        triggers = settings.get("triggerStatuses", ["idle"])
        if agent.get("status") not in triggers:
            return {"ok": True, "skipped": True,
                    "status": agent.get("status")}
        # agent.state fires on every state write, not once per
        # turn. Dedupe on the agent's activity stamp so one idle
        # period runs the check once.
        key = (agent.get("status"), agent.get("lastActivityAt"),
               agent.get("updatedAt"))
        with self._seen_lock:
            if self._seen.get(agent_id) == key \
                    or agent_id in self._inflight:
                return {"ok": True, "skipped": True,
                        "reason": "already checked this state"}
            self._inflight.add(agent_id)
        try:
            result = self.run_check(agent.get("cwd") or "",
                                    agent_id=agent_id)
        finally:
            with self._seen_lock:
                self._inflight.discard(agent_id)
        # Record dedupe only after a completed check: recording
        # before the run meant a raised check (bad settings,
        # spawn failure) was never retried for this state.
        # Bounded: evict oldest beyond 512 agents.
        with self._seen_lock:
            self._seen[agent_id] = key
            while len(self._seen) > 512:
                self._seen.pop(next(iter(self._seen)))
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
        if not isinstance(roots, list) or not roots or not all(
                isinstance(root, str) and root.strip()
                for root in roots):
            raise PluginError(
                -32602,
                "settings.allowedRoots must be a non-empty list "
                "of the directories the check may run in")
        real_cwd = os.path.realpath(cwd)
        allowed = any(
            real_cwd == os.path.realpath(root)
            or real_cwd.startswith(os.path.realpath(root) + os.sep)
            for root in roots)
        if not allowed or not os.path.isdir(real_cwd):
            raise PluginError(
                -32602, f"cwd {cwd!r} is not under allowedRoots")
        timeout = settings.get("timeoutSeconds", 20)
        if not isinstance(timeout, (int, float)) \
                or isinstance(timeout, bool):
            raise PluginError(
                -32602, "settings.timeoutSeconds must be a number")
        # Host hook/tool requests time out after 30s.
        timeout = max(1.0, min(float(timeout), 25.0))
        started = time.time()
        try:
            # argv directly, never a shell. The command comes from
            # operator settings only -- never from the agent, the
            # hook payload, or tool arguments. Capture is bounded
            # during the run (tail kept), not after it.
            exit_code, out, err, timed_out = run_bounded(
                command, real_cwd, timeout, MAX_OUTPUT_CHARS,
                keep="tail")
            output = out + err
            if timed_out:
                exit_code = None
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
