#!/usr/bin/env python3
"""Usage quota: a contributed usage source with manual bookkeeping.

Protocol: docs/plugins.md. Python standard library only.
The usage source returns one settled report object; the host
stamps pluginId/sourceId on it. Numbers live in this plugin's own
settings, updated through host.settings.set -- this tracks what
the operator records, it does not read any provider's billing.
"""
import json
import math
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
# `agents plugin settings set usage-quota '{...}'`; the next
# call re-reads settings, no restart needed.
KNOWN_SETTINGS = frozenset({"label", "limit", "resetsAt", "unit", "used"})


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
        self._settings_lock = threading.Lock()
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

    def save_settings(self, settings):
        # host.settings.set replaces the whole object and needs
        # the daemon.manage grant.
        self.host_call("host.settings.set", {"settings": settings})
        self.settings = settings
        return settings


def setting_number(settings, key):
    """Absent reads as 0; present must be a non-negative number.

    A wrong-typed used/limit used to read as 0, silently
    disabling the quota instead of surfacing the bad config.
    """
    if key not in settings:
        return 0
    value = settings[key]
    if isinstance(value, bool) \
            or not isinstance(value, (int, float)) \
            or not math.isfinite(value) or value < 0:
        raise PluginError(
            -32602, f"settings.{key} must be a non-negative number")
    return value


def setting_string(settings, key, default):
    if key not in settings:
        return default
    value = settings[key]
    if not isinstance(value, str) or not value.strip():
        raise PluginError(
            -32602, f"settings.{key} must be a non-empty string")
    return value


class UsageQuota(Plugin):
    def handle(self, method, params):
        if method == "initialize":
            self.plugin_id = params.get("pluginId")
            self.permissions = params.get("permissions") or []
            self.settings = params.get("settings") or {}
            return {
                "protocolVersion": 1,
                "capabilities": ["tools", "usage"],
                "tools": [
                    {
                        "name": "quota-status",
                        "description": "Current quota report.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["daemon.read"],
                    },
                    {
                        "name": "record-usage",
                        "description": "Add amount to used and persist.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "amount": {"type": "number"},
                            },
                            "required": ["amount"],
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["daemon.manage"],
                    },
                    {
                        "name": "reset-usage",
                        "description": "Set used back to a value "
                                       "(default 0) and persist.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"used": {"type": "number"}},
                            "additionalProperties": False,
                        },
                        "requiredPermissions": ["daemon.manage"],
                    },
                ],
                "usageSources": [{
                    "id": "quota",
                    "name": "Manual quota",
                    "description": "Operator-recorded usage vs limit.",
                    "requiredPermissions": ["daemon.read"],
                }],
                "hooks": [],
            }
        if method == "plugin.usage.check":
            if params.get("sourceId") != "quota":
                raise PluginError(
                    -32601,
                    f"unknown usage source {params.get('sourceId')}")
            return self.report()
        if method == "plugin.tool.call":
            return self.call_tool(params.get("name"),
                                  params.get("arguments") or {})
        raise PluginError(-32601, f"unknown method {method}")

    def report(self):
        settings = self.refresh_settings()
        used = setting_number(settings, "used")
        limit = setting_number(settings, "limit")
        resets_at = settings.get("resetsAt")
        if resets_at is not None and not isinstance(resets_at, str):
            raise PluginError(
                -32602, "settings.resetsAt must be a string or null")
        percent = round(100.0 * used / limit, 2) if limit > 0 else None
        return {
            "label": setting_string(settings, "label", "Manual quota"),
            "used": used,
            "limit": limit,
            "unit": setting_string(settings, "unit", "units"),
            "remaining": (limit - used) if limit > 0 else None,
            "usedPercent": percent,
            "resetsAt": resets_at,
            "exhausted": bool(limit > 0 and used >= limit),
        }

    def call_tool(self, name, arguments):
        if name == "quota-status":
            check_arguments(name, arguments, set())
            return self.report()
        if name == "record-usage":
            check_arguments(name, arguments, {"amount"})
            amount = arguments.get("amount")
            if isinstance(amount, bool) \
                    or not isinstance(amount, (int, float)) \
                    or not math.isfinite(amount) or amount < 0:
                raise PluginError(-32602,
                                  "record-usage requires a "
                                  "non-negative numeric 'amount'")
            # Read-modify-write under a lock: concurrent
            # record-usage calls must not lose increments.
            with self._settings_lock:
                settings = dict(self.refresh_settings())
                settings["used"] = setting_number(settings, "used") + amount
                self.save_settings(settings)
            return self.report()
        if name == "reset-usage":
            check_arguments(name, arguments, {"used"})
            used = arguments.get("used", 0)
            if isinstance(used, bool) \
                    or not isinstance(used, (int, float)) \
                    or not math.isfinite(used) or used < 0:
                raise PluginError(
                    -32602, "'used' must be a non-negative number")
            with self._settings_lock:
                settings = dict(self.refresh_settings())
                settings["used"] = used
                self.save_settings(settings)
            return self.report()
        raise PluginError(-32601, f"unknown tool {name}")


if __name__ == "__main__":
    UsageQuota().run()
