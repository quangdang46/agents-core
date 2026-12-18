#!/usr/bin/env python3
"""Git tools: read-only git queries as operator tools.

Protocol: docs/plugins.md. Python standard library only.
Plugin tools are an operator surface (daemon RPC
plugin.tool.call.request, or `agents plugin call`); agents do not
call them. Every command here is a fixed read-only git argv --
arguments only fill validated slots, never a shell string.
"""
import json
import os
import re
import subprocess
import sys
import threading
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
# `agents plugin settings set git-tools '{...}'`; the next
# call re-reads settings, no restart needed.
KNOWN_SETTINGS = frozenset({"allowedRoots", "maxOutputChars"})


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


REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")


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


class GitTools(Plugin):
    def handle(self, method, params):
        if method == "initialize":
            self.plugin_id = params.get("pluginId")
            self.permissions = params.get("permissions") or []
            self.settings = params.get("settings") or {}
            cwd_schema = {
                "type": "object",
                "properties": {"cwd": {"type": "string"}},
                "required": ["cwd"],
                "additionalProperties": False,
            }
            return {
                "protocolVersion": 1,
                "capabilities": ["tools"],
                "tools": [
                    {
                        "name": "status",
                        "description": "Branch + porcelain status.",
                        "inputSchema": cwd_schema,
                        "requiredPermissions": ["workspace.read"],
                    },
                    {
                        "name": "log",
                        "description": "Recent commits (oneline).",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "cwd": {"type": "string"},
                                "limit": {"type": "integer"},
                                "ref": {"type": "string"},
                            },
                            "required": ["cwd"],
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["workspace.read"],
                    },
                    {
                        "name": "diff-stat",
                        "description": "git diff --stat, optionally "
                                       "against a ref.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "cwd": {"type": "string"},
                                "ref": {"type": "string"},
                            },
                            "required": ["cwd"],
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["workspace.read"],
                    },
                    {
                        "name": "branch",
                        "description": "Current branch and HEAD.",
                        "inputSchema": cwd_schema,
                        "requiredPermissions": ["workspace.read"],
                    },
                ],
                "hooks": [],
            }
        if method == "plugin.tool.call":
            return self.call_tool(params.get("name"),
                                  params.get("arguments") or {})
        raise PluginError(-32601, f"unknown method {method}")

    def call_tool(self, name, arguments):
        allowed = {
            "status": {"cwd"},
            "branch": {"cwd"},
            "log": {"cwd", "limit", "ref"},
            "diff-stat": {"cwd", "ref"},
        }.get(name)
        if allowed is None:
            raise PluginError(-32601, f"unknown tool {name}")
        check_arguments(name, arguments, allowed)
        cwd = self.checked_cwd(arguments.get("cwd"))
        if name == "status":
            branch = self.git(cwd, ["branch", "--show-current"])
            porcelain = self.git(
                cwd, ["status", "--porcelain=v1", "--branch"])
            lines = porcelain.splitlines()
            return {
                "cwd": cwd,
                "branch": branch.strip() or None,
                "clean": len(lines) <= 1,
                "entries": lines[1:],
                "header": lines[0] if lines else None,
            }
        if name == "branch":
            return {
                "cwd": cwd,
                "branch": self.git(
                    cwd, ["branch", "--show-current"]).strip() or None,
                "head": self.git(
                    cwd, ["rev-parse", "--short", "HEAD"]).strip(),
            }
        if name == "log":
            limit = arguments.get("limit", 10)
            if not isinstance(limit, int) or isinstance(limit, bool):
                raise PluginError(-32602, "limit must be an integer")
            limit = max(1, min(limit, 100))
            argv = ["log", f"--max-count={limit}",
                    "--format=%h %ad %s", "--date=short"]
            ref = arguments.get("ref")
            if ref is not None:
                argv.append(self.checked_ref(ref))
            out = self.git(cwd, argv)
            return {"cwd": cwd, "commits": out.splitlines()}
        if name == "diff-stat":
            ref = arguments.get("ref")
            if ref is not None:
                out = self.git(cwd, ["diff", "--stat", self.checked_ref(ref)])
            else:
                # No ref: unstaged + staged all count, otherwise
                # staged-only work reads as clean.
                out = self.git(cwd, ["diff", "--stat"])
                staged = self.git(cwd, ["diff", "--cached", "--stat"])
                if staged.strip():
                    out += staged
            # Untracked files count against every ref (and no
            # ref): `git diff <ref>` never lists them, so a
            # tree whose only change is a new file used to read
            # clean:true against HEAD.
            untracked = self.git(
                cwd, ["ls-files", "--others", "--exclude-standard"])
            stat = out.rstrip("\n")
            if untracked.strip():
                stat += ("\n" if stat else "") + "untracked:\n" + untracked.rstrip("\n")
            return {"cwd": cwd, "stat": stat, "clean": not stat.strip()}
        raise PluginError(-32601, f"unknown tool {name}")

    def checked_cwd(self, cwd):
        if not isinstance(cwd, str) or not cwd.strip():
            raise PluginError(-32602, "tool requires 'cwd'")
        real = os.path.realpath(cwd)
        if not os.path.isdir(real):
            raise PluginError(-32602, f"cwd {cwd!r} is not a directory")
        settings = self.refresh_settings()
        if "allowedRoots" in settings:
            # Present but wrong-typed must fail closed: a string
            # or [] here used to mean "any cwd allowed".
            roots = settings["allowedRoots"]
            if not isinstance(roots, list) or not roots or not all(
                    isinstance(root, str) and root.strip()
                    for root in roots):
                raise PluginError(
                    -32602, "settings.allowedRoots must be a "
                    "non-empty list of non-empty strings")
            allowed = any(
                real == os.path.realpath(root)
                or real.startswith(os.path.realpath(root) + os.sep)
                for root in roots)
            if not allowed:
                raise PluginError(
                    -32602, f"cwd {cwd!r} is not under allowedRoots")
        return real

    @staticmethod
    def checked_ref(ref):
        # A ref is one argv slot, but a leading dash would turn it
        # into a git flag; ".." would turn it into a range. Keep
        # the accepted shape narrow.
        if not isinstance(ref, str) or not REF_RE.match(ref) \
                or ".." in ref or ref.endswith("/") \
                or ref.endswith(".lock"):
            raise PluginError(-32602, f"invalid ref {ref!r}")
        return ref

    def git(self, cwd, argv):
        settings = self.settings
        cap = settings.get("maxOutputChars", 20000)
        if not isinstance(cap, int) or isinstance(cap, bool):
            raise PluginError(
                -32602, "settings.maxOutputChars must be an integer")
        cap = max(1000, min(cap, 200000))
        try:
            returncode, stdout, stderr, timed_out = run_bounded(
                ["git", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null",
                 "-c", "core.pager=cat", "-c", "protocol.ext.allow=never",
                 "-C", cwd, *argv],
                cwd, 15, cap, keep="head")
        except OSError as e:
            raise PluginError(-32000, f"cannot run git: {e}")
        if timed_out:
            raise PluginError(-32000, "git timed out")
        if returncode != 0:
            detail = (stderr or stdout or "").strip()
            raise PluginError(
                -32000, f"git {' '.join(argv)} failed: {detail[:500]}")
        return stdout[:cap]


if __name__ == "__main__":
    GitTools().run()
