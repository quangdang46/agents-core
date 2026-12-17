#!/usr/bin/env python3
"""Tunnel provider: publish a TCP target through a local forward,
or through `ssh -N -L` when the operator configures an SSH host.

Protocol: docs/plugins.md. Python standard library only.

Modes (settings.mode):
  "local" (default) -- bind a loopback listener in this process
      and forward each connection to target.host:target.port with
      a socket thread. Works out of the box, no external service:
      open returns http://127.0.0.1:<bound-port> and bytes really
      flow to the target until close.
  "ssh" -- spawn `ssh -N -L listen:target sshHost` (argv list,
      never a shell) so the target is reached as seen from the
      SSH host. Requires settings.sshHost; without it open fails
      with a clear error and spawns nothing. Key/agent auth only
      (BatchMode=yes): a password prompt would hang the plugin.

Safety defaults: the listener binds 127.0.0.1, and targets are
loopback-only unless settings.allowedTargetHosts replaces that
allowlist. Opening an exposure requires the daemon.manage grant
(the provider declaration says so), matching the daemon RPC gate.
"""
import json
import re
import select
import shutil
import socket
import subprocess
import sys
import threading
import time
import traceback
from collections import deque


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
# `agents plugin settings set tunnel-ssh '{...}'`; the next
# call re-reads settings, no restart needed.
KNOWN_SETTINGS = frozenset({"allowedTargetHosts", "listenHost", "listenPort", "mode", "sshHost", "sshPort"})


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

    def save_settings(self, settings):
        # host.settings.set replaces the whole object and needs
        # the daemon.manage grant.
        self.host_call("host.settings.set", {"settings": settings})
        self.settings = settings
        return settings



LOOPBACK_HOSTS = {"127.0.0.1", "localhost"}
HOST_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
SSH_HOST_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@-]*$")
SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")


def valid_port(value):
    return (isinstance(value, int) and not isinstance(value, bool)
            and 1 <= value <= 65535)


class Exposure:
    """One open forward: a local listener thread or an ssh child."""

    def __init__(self, exposure_id, target, mode, listen_host,
                 listen_port):
        self.id = exposure_id
        self.target = target
        self.mode = mode
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.url = f"http://{listen_host}:{listen_port}"
        self.stop = threading.Event()
        self.listener = None
        self.ssh = None
        self.ssh_stderr = deque(maxlen=20)
        self.clients = set()
        self.clients_lock = threading.Lock()

    def public(self):
        return {
            "exposureId": self.id,
            "status": "ready",
            "mode": self.mode,
            "url": self.url,
            "listenHost": self.listen_host,
            "listenPort": self.listen_port,
            "target": self.target,
        }

    def close(self):
        self.stop.set()
        if self.listener is not None:
            listener, self.listener = self.listener, None
            # close() alone does not wake a thread blocked in
            # accept() and the port keeps completing handshakes
            # from the backlog; shutdown + a self-connect wake it
            # so the port really refuses after close.
            try:
                listener.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                listener.close()
            except OSError:
                pass
            try:
                with socket.create_connection(
                        (self.listen_host, self.listen_port), timeout=1):
                    pass
            except OSError:
                pass
        with self.clients_lock:
            clients = list(self.clients)
            self.clients.clear()
        for client in clients:
            try:
                client.close()
            except OSError:
                pass
        if self.ssh is not None:
            proc, self.ssh = self.ssh, None
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=2)


class TunnelSsh(Plugin):
    def __init__(self):
        super().__init__()
        self.exposures = {}
        self.pending = set()  # ids/slugs reserved while spawning
        self.exposures_lock = threading.Lock()
        self.closed = False  # set by close_all; opens refuse after

    def run(self):
        try:
            super().run()
        finally:
            # Never orphan an ssh child or a listener past the
            # plugin's own shutdown/EOF.
            self.close_all()

    def close_all(self):
        with self.exposures_lock:
            self.closed = True
            exposures = list(self.exposures.values())
            self.exposures.clear()
        for exposure in exposures:
            exposure.close()

    # -- settings -------------------------------------------------

    def config(self):
        # Present but wrong-typed fails closed: falsy values
        # (mode "", listenPort "8080"/false, allowedTargetHosts
        # null) used to fall back to the local/loopback defaults
        # instead of surfacing the bad config.
        settings = self.refresh_settings()
        mode = settings.get("mode", "local")
        if mode not in ("local", "ssh"):
            raise PluginError(
                -32602,
                f"settings.mode must be 'local' or 'ssh', got {mode!r}")
        listen_host = settings.get("listenHost", "127.0.0.1")
        if not isinstance(listen_host, str) \
                or not HOST_RE.match(listen_host):
            raise PluginError(-32602, "settings.listenHost is invalid")
        listen_port = settings.get("listenPort", 0)
        if isinstance(listen_port, bool) \
                or not isinstance(listen_port, int) \
                or not 0 <= listen_port <= 65535:
            raise PluginError(
                -32602, "settings.listenPort must be in 0..=65535")
        if "allowedTargetHosts" not in settings:
            allowed = sorted(LOOPBACK_HOSTS)
        else:
            allowed = settings["allowedTargetHosts"]
            if not isinstance(allowed, list) or not all(
                    isinstance(h, str) and HOST_RE.match(h)
                    for h in allowed):
                raise PluginError(
                    -32602, "settings.allowedTargetHosts must be a "
                    "list of hostnames")
        ssh_host = settings.get("sshHost")
        if ssh_host is not None and (not isinstance(ssh_host, str)
                                     or not SSH_HOST_RE.match(ssh_host)):
            raise PluginError(
                -32602, "settings.sshHost must be a hostname, "
                "user@host, or ssh config alias")
        ssh_port = settings.get("sshPort")
        if ssh_port is not None and not valid_port(ssh_port):
            raise PluginError(
                -32602, "settings.sshPort must be in 1..=65535")
        return {
            "mode": mode,
            "listenHost": listen_host,
            "listenPort": listen_port,
            "allowedTargetHosts": allowed,
            "sshHost": ssh_host,
            "sshPort": ssh_port,
        }

    # -- protocol -------------------------------------------------

    def handle(self, method, params):
        if method == "initialize":
            self.plugin_id = params.get("pluginId")
            self.permissions = params.get("permissions") or []
            self.settings = params.get("settings") or {}
            return {
                "protocolVersion": 1,
                "capabilities": ["tunnel"],
                "tools": [],
                "hooks": [],
                "tunnelProviders": [{
                    "id": "ssh",
                    "label": "SSH / local TCP forward",
                    "description": "Local TCP forward, or ssh -N -L "
                                   "when settings.sshHost is set.",
                    # Opening publishes a target; require the
                    # same grant the daemon RPC gate requires.
                    "requiredPermissions": ["daemon.manage"],
                }],
            }
        if method not in ("plugin.tunnel.status",
                          "plugin.tunnel.open",
                          "plugin.tunnel.close"):
            raise PluginError(-32601, f"unknown method {method}")
        if params.get("providerId") != "ssh":
            raise PluginError(
                -32601,
                f"unknown tunnel provider {params.get('providerId')}")
        if method == "plugin.tunnel.status":
            return self.status()
        if method == "plugin.tunnel.open":
            return self.open(params.get("exposureId"),
                             params.get("target") or {})
        if method == "plugin.tunnel.close":
            return self.close(params.get("exposureId"))

    def status(self):
        config = self.config()
        with self.exposures_lock:
            exposures = [e.public() for e in self.exposures.values()]
        configured = config["mode"] == "local" or bool(config["sshHost"])
        result = {
            "status": "ready" if configured else "unconfigured",
            "mode": config["mode"],
            "listenHost": config["listenHost"],
            "allowedTargetHosts": config["allowedTargetHosts"],
            "exposures": exposures,
        }
        if not configured:
            result["error"] = ("ssh mode requires settings.sshHost; "
                               "set it or use mode 'local'")
        return result

    # -- open/close -----------------------------------------------

    def validate_target(self, config, target):
        if not isinstance(target, dict):
            raise PluginError(-32602, "tunnel target must be an object")
        target_id = target.get("id")
        host = target.get("host")
        port = target.get("port")
        if not isinstance(target_id, str) or not target_id.strip():
            raise PluginError(-32602, "target.id must be non-empty")
        if not isinstance(host, str) or not HOST_RE.match(host):
            raise PluginError(
                -32602,
                "target.host must be a hostname or IPv4 address "
                "(no scheme, port, or IPv6 literal)")
        if not valid_port(port):
            raise PluginError(-32602, "target.port must be in 1..=65535")
        if host not in config["allowedTargetHosts"]:
            raise PluginError(
                -32602,
                f"target.host {host!r} is not in "
                f"settings.allowedTargetHosts "
                f"{config['allowedTargetHosts']}")
        clean = {"id": target_id, "host": host, "port": port}
        label = target.get("label")
        if label is not None:
            if not isinstance(label, str) or not label.strip():
                raise PluginError(
                    -32602, "target.label must be a non-empty string")
            clean["label"] = label
        slug = target.get("slug")
        if slug is not None:
            if not isinstance(slug, str) or not SLUG_RE.match(slug):
                raise PluginError(
                    -32602,
                    "target.slug must match [a-z0-9][a-z0-9-]*")
            clean["slug"] = slug
        return clean

    def open(self, exposure_id, target):
        if not isinstance(exposure_id, str) or not exposure_id.strip():
            raise PluginError(-32602, "exposureId must be non-empty")
        config = self.config()
        target = self.validate_target(config, target)
        # Reserve id+slug before spawning: check-then-insert
        # across the spawn let two concurrent opens both pass
        # and the second overwrite (leaking) the first.
        slug = target.get("slug")
        with self.exposures_lock:
            if self.closed:
                raise PluginError(-32000, "tunnel plugin is shutting down")
            if len(self.exposures) + len(self.pending) >= 64:
                raise PluginError(-32000, "too many open exposures (64)")
            if exposure_id in self.exposures or exposure_id in self.pending:
                raise PluginError(
                    -32602, f"exposure {exposure_id} is already open")
            if slug and (slug in self.pending or any(
                    e.target.get("slug") == slug
                    for e in self.exposures.values())):
                raise PluginError(
                    -32602, f"slug {slug!r} is already exposed")
            self.pending.add(exposure_id)
            if slug:
                self.pending.add(slug)
        try:
            if config["mode"] == "ssh":
                exposure = self.open_ssh(config, exposure_id, target)
            else:
                exposure = self.open_local(config, exposure_id, target)
        finally:
            with self.exposures_lock:
                self.pending.discard(exposure_id)
                if slug:
                    self.pending.discard(slug)
        with self.exposures_lock:
            if self.closed:
                # close_all ran while this open was spawning:
                # inserting now would leak the listener/ssh past
                # shutdown. Close it instead of registering.
                exposure.close()
                raise PluginError(-32000, "tunnel plugin is shutting down")
            self.exposures[exposure_id] = exposure
        self.log(f"opened {exposure_id}: {exposure.url} -> "
                 f"{target['host']}:{target['port']} ({exposure.mode})")
        return exposure.public()

    def open_local(self, config, exposure_id, target):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind((config["listenHost"], config["listenPort"]))
            listener.listen(64)
        except OSError as e:
            listener.close()
            raise PluginError(
                -32000,
                f"cannot listen on {config['listenHost']}:"
                f"{config['listenPort']}: {e}")
        listener.settimeout(0.5)
        exposure = Exposure(exposure_id, target, "local",
                            config["listenHost"],
                            listener.getsockname()[1])
        exposure.listener = listener
        threading.Thread(target=self._accept_loop, args=(exposure,),
                         daemon=True).start()
        return exposure

    def _accept_loop(self, exposure):
        while not exposure.stop.is_set():
            try:
                client, _addr = exposure.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return  # listener closed by close()
            with exposure.clients_lock:
                if len(exposure.clients) >= 128:
                    client.close()
                    continue
                exposure.clients.add(client)
            threading.Thread(target=self._forward,
                             args=(exposure, client),
                             daemon=True).start()

    def _forward(self, exposure, client):
        upstream = None
        try:
            upstream = socket.create_connection(
                (exposure.target["host"], exposure.target["port"]),
                timeout=5)
            with exposure.clients_lock:
                exposure.clients.add(upstream)
            peers = {client: upstream, upstream: client}
            while not exposure.stop.is_set():
                readable, _, _ = select.select(
                    list(peers), [], [], 0.5)
                if not readable:
                    continue
                for sock in readable:
                    data = sock.recv(65536)
                    if not data:
                        return
                    peers[sock].sendall(data)
        except OSError as e:
            self.log(f"forward {exposure.id}: {e}")
        finally:
            for sock in (client, upstream):
                if sock is None:
                    continue
                with exposure.clients_lock:
                    exposure.clients.discard(sock)
                try:
                    sock.close()
                except OSError:
                    pass

    def open_ssh(self, config, exposure_id, target):
        ssh_host = config["sshHost"]
        if not ssh_host:
            raise PluginError(
                -32602,
                "ssh mode requires settings.sshHost (e.g. "
                "'user@host' or an ssh config alias); set it or "
                "use mode 'local'. Nothing was spawned.")
        if not isinstance(ssh_host, str) \
                or not SSH_HOST_RE.match(ssh_host):
            raise PluginError(
                -32602,
                "settings.sshHost must be a hostname, user@host, or "
                "ssh config alias (no flags, spaces, or shell "
                "metacharacters)")
        ssh_port = config["sshPort"]
        if ssh_port is not None and not valid_port(ssh_port):
            raise PluginError(
                -32602, "settings.sshPort must be in 1..=65535")
        ssh = shutil.which("ssh")
        if ssh is None:
            raise PluginError(-32000, "ssh binary not found on PATH")
        listen_port = config["listenPort"] or self._free_port(
            config["listenHost"])
        forward = (f"{config['listenHost']}:{listen_port}:"
                   f"{target['host']}:{target['port']}")
        argv = [ssh, "-N", "-T",
                "-o", "BatchMode=yes",
                "-o", "ExitOnForwardFailure=yes",
                "-o", "ServerAliveInterval=30"]
        if ssh_port:
            argv += ["-p", str(ssh_port)]
        argv += ["-L", forward, ssh_host]
        exposure = Exposure(exposure_id, target, "ssh",
                            config["listenHost"], listen_port)
        try:
            exposure.ssh = subprocess.Popen(
                argv, stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                text=True, start_new_session=True)
        except OSError as e:
            raise PluginError(-32000, f"cannot spawn ssh: {e}")
        threading.Thread(target=self._drain_ssh_stderr,
                         args=(exposure,), daemon=True).start()
        # Settled result: only report ready once the forwarded
        # port accepts (probe connection reaches the target), or
        # fail with ssh's own stderr tail.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if exposure.ssh.poll() is not None:
                tail = "; ".join(exposure.ssh_stderr) or "no output"
                raise PluginError(
                    -32000,
                    f"ssh exited {exposure.ssh.returncode}: {tail}")
            try:
                with socket.create_connection(
                        (config["listenHost"], listen_port), timeout=1):
                    # The probed port came from a bind-close
                    # race (_free_port): another process may
                    # have grabbed it and answered the probe.
                    # Only trust readiness while our ssh is
                    # still alive after the probe; ExitOnForward
                    # Failure makes a losing ssh exit.
                    time.sleep(0.2)
                    if exposure.ssh.poll() is not None:
                        tail = "; ".join(exposure.ssh_stderr) or "no output"
                        raise PluginError(
                            -32000,
                            f"ssh exited {exposure.ssh.returncode}: {tail}")
                    return exposure
            except OSError:
                time.sleep(0.1)
        exposure.close()
        raise PluginError(
            -32000,
            f"ssh forward {forward} via {ssh_host} did not become "
            f"ready in 10s")

    @staticmethod
    def _free_port(host):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind((host, 0))
            return probe.getsockname()[1]

    @staticmethod
    def _drain_ssh_stderr(exposure):
        try:
            for line in exposure.ssh.stderr:
                line = line.strip()
                if line:
                    exposure.ssh_stderr.append(line)
        except (OSError, ValueError):
            pass

    def close(self, exposure_id):
        with self.exposures_lock:
            exposure = self.exposures.pop(exposure_id, None)
        if exposure is None:
            raise PluginError(
                -32602, f"unknown exposure {exposure_id!r}")
        exposure.close()
        self.log(f"closed {exposure_id}")
        result = exposure.public()
        result["status"] = "closed"
        return result


if __name__ == "__main__":
    TunnelSsh().run()
