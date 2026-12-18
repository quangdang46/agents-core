#!/usr/bin/env python3
"""Webhook notify: POST agent lifecycle hooks to an HTTP endpoint.

Protocol: docs/plugins.md. Python standard library only.
Hooks carry {agentId, status, title, cwd, ...} (plus reason), so
the payload is enriched through host.agent.list before posting.
"""
import json
import re
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request



class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None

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
# `agents plugin settings set webhook-notify '{...}'`; the next
# call re-reads settings, no restart needed.
KNOWN_SETTINGS = frozenset({"allowInsecureHttp", "events", "headers", "includeAgent", "timeoutSeconds", "webhookUrl"})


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


class WebhookNotify(Plugin):
    def handle(self, method, params):
        if method == "initialize":
            self.plugin_id = params.get("pluginId")
            self.permissions = params.get("permissions") or []
            self.settings = params.get("settings") or {}
            return {
                "protocolVersion": 1,
                "capabilities": ["tools", "hooks"],
                "tools": [{
                    "name": "send-test",
                    "description": "POST a test payload to the "
                                   "configured webhook.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"message": {"type": "string"}},
                        "additionalProperties": False,
                    },
                    "requiredPermissions": ["daemon.read"],
                }],
                "hooks": ["agent.state", "agent.removed",
                          "agent.attention"],
            }
        if method == "plugin.tool.call":
            if params.get("name") != "send-test":
                raise PluginError(-32601,
                                  f"unknown tool {params.get('name')}")
            arguments = params.get("arguments") or {}
            check_arguments("send-test", arguments, {"message"})
            return self.deliver({
                "event": "test",
                "message": str(arguments.get("message") or "hello"),
            })
        if method == "plugin.hook.invoke":
            return self.invoke_hook(params.get("name"),
                                    params.get("payload") or {})
        raise PluginError(-32601, f"unknown method {method}")

    def invoke_hook(self, name, payload):
        settings = self.refresh_settings()
        # Wrong-typed settings fail closed: events as a string
        # used to deliver everything, includeAgent "false" used
        # to enrich. Validate before the skip check so a bad
        # config surfaces even on a filtered event.
        if "includeAgent" in settings and not isinstance(
                settings["includeAgent"], bool):
            raise PluginError(
                -32602, "settings.includeAgent must be a boolean")
        if "events" in settings:
            events = settings["events"]
            if not isinstance(events, list) or not all(
                    isinstance(event, str) for event in events):
                raise PluginError(
                    -32602, "settings.events must be a list of strings")
            if name not in events:
                return {"ok": True, "skipped": True, "event": name}
        agent_id = payload.get("agentId")
        body = {
            "event": name,
            "agentId": agent_id,
            "sentAt": int(time.time()),
        }
        if payload.get("reason"):
            body["reason"] = payload["reason"]
        # agent.removed: the agent is already gone, enrichment
        # would find nothing. There is no finish payload and no
        # diff in any hook; the payload's own status/title/cwd
        # are not posted -- the agent object below (opt-in)
        # comes from host.agent.list and adds the model.
        if settings.get("includeAgent", False) and agent_id \
                and name != "agent.removed":
            try:
                agent = self.find_agent(agent_id)
            except PluginError as e:
                self.log(f"enrich failed: {e.message}")
                agent = None
            if agent is not None:
                body["agent"] = {
                    key: agent.get(key)
                    for key in ("id", "status", "title", "cwd",
                                "provider", "model", "workspaceId",
                                "requiresAttention", "attentionReason")
                }
        return self.deliver(body)

    def deliver(self, body):
        settings = self.refresh_settings()
        url = settings.get("webhookUrl")
        if not isinstance(url, str) or not url.strip():
            raise PluginError(
                -32602, "settings.webhookUrl is not configured")
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise PluginError(-32602,
                              "settings.webhookUrl must be http(s)")
        if "allowInsecureHttp" in settings and not isinstance(
                settings["allowInsecureHttp"], bool):
            raise PluginError(
                -32602, "settings.allowInsecureHttp must be a boolean")
        if parsed.scheme == "http" \
                and settings.get("allowInsecureHttp") is not True:
            raise PluginError(
                -32602, "settings.webhookUrl is http; use https or "
                        "set allowInsecureHttp: true for a local sink")
        timeout = settings.get("timeoutSeconds", 5)
        if not isinstance(timeout, (int, float)) \
                or isinstance(timeout, bool):
            raise PluginError(
                -32602, "settings.timeoutSeconds must be a number")
        # Hook requests time out host-side after 30s; stay well
        # under that so a hung endpoint fails this delivery only.
        timeout = max(0.5, min(float(timeout), 10.0))
        headers = {"Content-Type": "application/json",
                   "User-Agent": "agents-core-webhook-notify"}
        extra = settings.get("headers")
        if extra is not None:
            # Validate, never silently skip or pass through:
            # CRLF/control bytes are header injection, and
            # hop-by-hop/framing headers would corrupt the
            # request urllib builds.
            if not isinstance(extra, dict) or len(extra) > 32:
                raise PluginError(
                    -32602, "settings.headers must be an object of "
                    "at most 32 entries")
            for key, value in extra.items():
                if not isinstance(key, str) \
                        or not re.fullmatch(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+", key) \
                        or key.lower() in ("host", "content-length",
                                           "transfer-encoding",
                                           "connection", "content-type") \
                        or not isinstance(value, str) \
                        or len(value) > 4096 \
                        or any(ord(c) < 32 or ord(c) == 127
                               for c in value):
                    raise PluginError(
                        -32602, f"settings.headers entry {key!r} is "
                        "not a valid header")
                headers[key] = value
        request = urllib.request.Request(
            url,
            data=json.dumps(body).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        # Never log the URL: webhook URLs commonly carry a secret
        # path or query token. Log the host only.
        try:
            # No redirects: urllib would resend settings.headers
            # (often Authorization) to the redirect target, even
            # on an https -> http downgrade.
            opener = urllib.request.build_opener(_NoRedirect)
            with opener.open(request, timeout=timeout) as response:
                status = response.status
                response.read(4096)
        except urllib.error.HTTPError as e:
            self.log(f"webhook {parsed.hostname} returned {e.code} "
                     f"for {body.get('event')}")
            return {"ok": False, "delivered": False,
                    "status": e.code, "event": body.get("event")}
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            self.log(f"webhook {parsed.hostname} failed for "
                     f"{body.get('event')}: {e}")
            return {"ok": False, "delivered": False,
                    "error": str(e), "event": body.get("event")}
        self.log(f"webhook {parsed.hostname} {status} "
                 f"for {body.get('event')}")
        return {"ok": True, "delivered": True, "status": status,
                "event": body.get("event")}


if __name__ == "__main__":
    WebhookNotify().run()
