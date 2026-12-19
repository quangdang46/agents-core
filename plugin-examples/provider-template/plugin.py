#!/usr/bin/env python3
"""Provider template: a contributed agent provider, settled only.

Protocol: docs/plugins.md. Python standard library only.

A contributed provider is an operator surface: status, catalog,
and one settled session run. It does not join the built-in
provider registry or the agent lifecycle -- no agent record is
created, nothing streams, and the session result is a single
object returned within the host's 540s session-run timeout
(status/catalog keep the 30s prompt timeout).

Replace run_session() with a real API call to make this yours.
"""
import json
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
# `agents plugin settings set provider-template '{...}'`; the next
# call re-reads settings, no restart needed.
KNOWN_SETTINGS = frozenset({"label", "models", "modes", "replyPrefix"})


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


DEFAULT_MODELS = [
    {"id": "template-1", "label": "Template 1"},
    {"id": "template-1-mini", "label": "Template 1 Mini"},
]
DEFAULT_MODES = [{"id": "default", "label": "Default"}]


class ProviderTemplate(Plugin):
    def handle(self, method, params):
        if method == "initialize":
            self.plugin_id = params.get("pluginId")
            self.permissions = params.get("permissions") or []
            self.settings = params.get("settings") or {}
            return {
                "protocolVersion": 1,
                "capabilities": ["provider"],
                "tools": [],
                "hooks": [],
                "providers": [{
                    "id": "template",
                    "label": "Template provider",
                    "description": "Settled status/catalog/session "
                                   "template; replace run_session().",
                    "hasStatus": True,
                    "hasCatalog": True,
                    "hasSession": True,
                    "requiredPermissions": ["daemon.read"],
                }],
            }
        if method in ("plugin.provider.status",
                      "plugin.provider.catalog",
                      "plugin.provider.session.run"):
            if params.get("providerId") != "template":
                raise PluginError(
                    -32601,
                    f"unknown provider {params.get('providerId')}")
            if method == "plugin.provider.status":
                return self.status()
            if method == "plugin.provider.catalog":
                return self.catalog()
            return self.run_session(params.get("request") or {})
        raise PluginError(-32601, f"unknown method {method}")

    @staticmethod
    def _entries(settings, key, default):
        # Present but wrong-typed fails closed instead of
        # silently serving the template defaults.
        if key not in settings:
            return default
        entries = settings[key]
        if not isinstance(entries, list) or not entries or not all(
                isinstance(e, dict)
                and isinstance(e.get("id"), str) and e["id"].strip()
                and ("label" not in e
                     or isinstance(e["label"], str))
                for e in entries):
            raise PluginError(
                -32602, f"settings.{key} must be a non-empty list "
                "of objects with a non-empty string 'id'")
        return entries

    def models(self):
        settings = self.refresh_settings()
        return self._entries(settings, "models", DEFAULT_MODELS)

    def status(self):
        settings = self.refresh_settings()
        label = settings.get("label", "Template provider")
        if not isinstance(label, str) or not label.strip():
            raise PluginError(
                -32602, "settings.label must be a non-empty string")
        return {
            "status": "ready",
            "label": label,
            "models": [m["id"] for m in self.models()],
            "checkedAt": int(time.time()),
        }

    def catalog(self):
        settings = self.refresh_settings()
        modes = self._entries(settings, "modes", DEFAULT_MODES)
        # models/modes are provider-owned ids passed through
        # unchanged by the host.
        return {"models": self.models(), "modes": modes}

    def run_session(self, request):
        prompt = request.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            raise PluginError(-32602,
                              "session request requires 'prompt'")
        model = request.get("model") or self.models()[0]["id"]
        if model not in [m["id"] for m in self.models()]:
            raise PluginError(-32602, f"unknown model {model!r}")
        settings = self.refresh_settings()
        modes = self._entries(settings, "modes", DEFAULT_MODES)
        mode = request.get("mode") or modes[0]["id"]
        if mode not in [m["id"] for m in modes]:
            raise PluginError(-32602, f"unknown mode {mode!r}")
        cwd = request.get("cwd")
        if cwd is not None and not isinstance(cwd, str):
            raise PluginError(-32602, "session request 'cwd' must be a string")
        prefix = settings.get("replyPrefix", "template reply: ")
        if not isinstance(prefix, str):
            raise PluginError(
                -32602, "settings.replyPrefix must be a string")
        # TODO(real provider): call your API here. Keep it inside
        # the host's 540s session-run timeout, return one settled
        # object, and read any API key from a file path named in
        # settings -- manifest env rejects secret-bearing keys and
        # the daemon strips its own secrets from the environment.
        return {
            "status": "completed",
            "text": prefix + prompt,
            "model": model,
            "mode": mode,
            "cwd": cwd,
        }


if __name__ == "__main__":
    ProviderTemplate().run()
